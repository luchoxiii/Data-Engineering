"""Modelo NLP híbrido (TF-IDF palabras + subpalabras char_wb) + Regresión Logística Calibrada, SHA-256 (CWE-502) y triage."""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import joblib
from sklearn.calibration import CalibratedClassifierCV
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, precision_recall_fscore_support
from sklearn.model_selection import train_test_split
from sklearn.pipeline import FeatureUnion, Pipeline

from .config import NLPTriageConfig
from .dataset import CleanTicket, UNSEEN_GENERALIZATION_BENCHMARK
from .security import contains_unmasked_pii, file_sha256, safe_subpath

SPANISH_STOPWORDS: list[str] = [
    "el", "la", "los", "las", "de", "del", "en", "con", "por", "para", "que", "un", "una", "unos",
    "unas", "al", "se", "su", "sus", "me", "mi", "mis", "es", "son", "fue", "pero", "como", "mas",
    "ya", "sin", "sobre", "este", "esta", "esto", "ese", "esa", "muy", "tambien", "desde", "hasta",
    "porque", "cuando", "donde", "hola", "buen", "dia", "gracias", "ticket", "caso", "ademas",
]

MASK_PLACEHOLDER_RE = re.compile(r"\[MASKED_[A-Z_]+\]")
STANDALONE_NUM_RE = re.compile(r"\b\d+\b")
MULTI_SPACE_RE = re.compile(r"\s+")

# Reglas de urgencia aplicadas sobre texto normalizado sin acentos (soporta caída/producción/intrusión/dañada/crítica)
CRITICAL_URGENCY_RE = re.compile(
    r"\b(phishing|fraude|intrusion|hacke\w*|robo|caida|caidas|produccion|error 500|error 502|error 504|urgente|revocar|no autorizado)\b"
)
HIGH_URGENCY_RE = re.compile(
    r"\b(bloquead\w*|bloqueo|duplicad\w*|indebid\w*|rechazad\w*|danad\w*|rota|rotas|timeout|critic\w*|cuelga|cierra sola|acceso denegado)\b"
)


def strip_accents(text: str) -> str:
    """Elimina tildes/diacríticos (á->a, ñ->n) en minúsculas para normalización estable en español."""
    decomposed = unicodedata.normalize("NFKD", text.lower())
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def normalize_spanish_nlp_text(text: str) -> str:
    """Preprocesa texto ya enmascarado: remueve placeholders [MASKED_*], números aislados y tildes antes de TF-IDF."""
    no_masks = MASK_PLACEHOLDER_RE.sub(" ", text)
    no_accents = strip_accents(no_masks)
    # Preserva códigos técnicos relevantes (2fa, 500, 502, 504, 403) y elimina números de ticket/referencia aislados
    cleaned = re.sub(r"\b(?!500\b|502\b|504\b|403\b)\d+\b", " ", no_accents)
    return MULTI_SPACE_RE.sub(" ", cleaned).strip()


@dataclass(frozen=True)
class ModelEvaluationMetrics:
    train_samples: int
    test_samples: int
    accuracy_pct: float
    macro_f1_pct: float
    unseen_benchmark_accuracy_pct: float
    unseen_benchmark_auto_routed_pct: float
    auto_routed_test_pct: float
    auto_routed_accuracy_pct: float
    manual_review_test_pct: float
    per_class_f1: dict[str, float]
    vocabulary_size: int
    pii_leaked_in_vocab: int


@dataclass(frozen=True)
class TriagePrediction:
    ticket_id: str
    customer_email_sha256: str
    channel: str
    masked_text: str
    predicted_category: str
    confidence: float
    second_category: str
    class_margin: float
    priority: str
    routing_decision: str  # "auto_routed" | "manual_review"
    review_reason: str


def build_nlp_pipeline(random_seed: int = 42) -> Pipeline:
    """Pipeline sklearn sin leakage: FeatureUnion(TF-IDF palabras 1-2 + char_wb 3-5) + Regresión Logística calibrada."""
    word_vec = TfidfVectorizer(
        preprocessor=normalize_spanish_nlp_text,
        analyzer="word",
        ngram_range=(1, 2),
        sublinear_tf=True,
        min_df=2,
        max_features=4000,
        stop_words=SPANISH_STOPWORDS,
        token_pattern=r"(?u)\b[a-z][a-z0-9]{1,}\b|\b(?:500|502|504|403|2fa)\b",
    )
    char_vec = TfidfVectorizer(
        preprocessor=normalize_spanish_nlp_text,
        analyzer="char_wb",
        ngram_range=(3, 5),
        sublinear_tf=True,
        min_df=3,
        max_features=6000,
    )
    features = FeatureUnion(
        transformer_list=[
            ("word_tfidf", word_vec),
            ("char_tfidf", char_vec),
        ],
        transformer_weights={"word_tfidf": 1.0, "char_tfidf": 0.85},
    )
    base_lr = LogisticRegression(
        C=3.0,
        max_iter=1000,
        class_weight="balanced",
        random_state=random_seed,
    )
    calibrated = CalibratedClassifierCV(estimator=base_lr, cv=3, method="sigmoid")
    return Pipeline([("features", features), ("clf", calibrated)])


def _iter_vectorizers(model: Pipeline) -> list[TfidfVectorizer]:
    step = model.named_steps.get("features") or model.named_steps.get("tfidf")
    if isinstance(step, TfidfVectorizer):
        return [step]
    if isinstance(step, FeatureUnion):
        return [tr for _name, tr in step.transformer_list if isinstance(tr, TfidfVectorizer)]
    return []


def audit_vocabulary_zero_pii(model: Pipeline) -> int:
    """Audita todos los vocabularios TF-IDF (palabras y subpalabras) para garantizar cero PII y cero placeholders."""
    leaks = 0
    for vec in _iter_vectorizers(model):
        for term in vec.vocabulary_.keys():
            if "@" in term or "masked_" in term or contains_unmasked_pii(term):
                leaks += 1
    return leaks


def _total_vocabulary_size(model: Pipeline) -> int:
    return sum(len(vec.vocabulary_) for vec in _iter_vectorizers(model))


def train_and_evaluate_model(
    labeled_tickets: list[CleanTicket],
    config: NLPTriageConfig,
) -> tuple[Pipeline, ModelEvaluationMetrics]:
    """Entrena sobre split estratificado sin leakage, audita vocabulario cero-PII y evalúa holdout + frases no vistas."""
    if len(labeled_tickets) < 25:
        raise ValueError(f"Se requieren al menos 25 tickets etiquetados para entrenar (recibidos: {len(labeled_tickets)}).")

    texts = [t.masked_text for t in labeled_tickets]
    labels = [str(t.label) for t in labeled_tickets]

    x_train, x_test, y_train, y_test = train_test_split(
        texts,
        labels,
        test_size=config.test_split_ratio,
        stratify=labels,
        random_state=config.random_seed,
    )

    model = build_nlp_pipeline(random_seed=config.random_seed)
    model.fit(x_train, y_train)

    pii_in_vocab = audit_vocabulary_zero_pii(model)
    if pii_in_vocab > 0:
        raise RuntimeError(f"Fuga de PII detectada en vocabulario TF-IDF ({pii_in_vocab} términos). Entrenamiento abortado.")

    classes = list(model.classes_)
    proba_matrix = model.predict_proba(x_test)
    y_pred: list[str] = []
    auto_correct = 0
    auto_total = 0

    for probs, true_lbl in zip(proba_matrix, y_test):
        ranked_idx = sorted(range(len(classes)), key=lambda i: -float(probs[i]))
        top1_p = float(probs[ranked_idx[0]])
        top2_p = float(probs[ranked_idx[1]]) if len(ranked_idx) > 1 else 0.0
        pred_lbl = str(classes[ranked_idx[0]])
        y_pred.append(pred_lbl)
        if top1_p >= config.confidence_threshold and (top1_p - top2_p) >= config.min_class_margin:
            auto_total += 1
            if pred_lbl == true_lbl:
                auto_correct += 1

    # Evaluación independiente de generalización sobre 15 frases realistas en español NO presentes en el corpus
    unseen_texts = [txt for _lbl, txt in UNSEEN_GENERALIZATION_BENCHMARK]
    unseen_true = [lbl for lbl, _txt in UNSEEN_GENERALIZATION_BENCHMARK]
    unseen_probas = model.predict_proba(unseen_texts)
    unseen_hits = 0
    unseen_auto = 0
    for probs, expected in zip(unseen_probas, unseen_true):
        ranked_idx = sorted(range(len(classes)), key=lambda i: -float(probs[i]))
        top1_p = float(probs[ranked_idx[0]])
        top2_p = float(probs[ranked_idx[1]]) if len(ranked_idx) > 1 else 0.0
        pred_lbl = str(classes[ranked_idx[0]])
        if pred_lbl == expected:
            unseen_hits += 1
            if top1_p >= config.confidence_threshold and (top1_p - top2_p) >= config.min_class_margin:
                unseen_auto += 1

    acc = float(accuracy_score(y_test, y_pred))
    macro_f1 = float(f1_score(y_test, y_pred, average="macro", zero_division=0))
    _prec, _rec, f1_arr, _sup = precision_recall_fscore_support(
        y_test, y_pred, labels=classes, zero_division=0
    )
    per_class = {str(cls): round(float(val) * 100.0, 2) for cls, val in zip(classes, f1_arr)}
    auto_pct = (auto_total / max(len(y_test), 1)) * 100.0
    auto_acc = (auto_correct / auto_total * 100.0) if auto_total > 0 else 100.0

    metrics = ModelEvaluationMetrics(
        train_samples=len(x_train),
        test_samples=len(x_test),
        accuracy_pct=round(acc * 100.0, 2),
        macro_f1_pct=round(macro_f1 * 100.0, 2),
        unseen_benchmark_accuracy_pct=round((unseen_hits / len(unseen_true)) * 100.0, 2),
        unseen_benchmark_auto_routed_pct=round((unseen_auto / len(unseen_true)) * 100.0, 2),
        auto_routed_test_pct=round(auto_pct, 2),
        auto_routed_accuracy_pct=round(auto_acc, 2),
        manual_review_test_pct=round(100.0 - auto_pct, 2),
        per_class_f1=per_class,
        vocabulary_size=_total_vocabulary_size(model),
        pii_leaked_in_vocab=pii_in_vocab,
    )
    return model, metrics


def save_verified_model(
    model: Pipeline,
    model_dir: Path,
    metrics: ModelEvaluationMetrics,
    *,
    filename: str = "ticket_classifier.joblib",
) -> tuple[Path, Path]:
    """Persiste el modelo con joblib y escribe manifiesto SHA-256 para prevenir CWE-502 al recargar."""
    model_dir.mkdir(parents=True, exist_ok=True)
    model_path = safe_subpath(model_dir, filename)
    manifest_path = safe_subpath(model_dir, "model_manifest.json")

    joblib.dump(model, model_path, compress=3)
    digest = file_sha256(model_path)
    manifest = {
        "model_file": model_path.name,
        "sha256": digest,
        "saved_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "classes": [str(c) for c in model.classes_],
        "vocabulary_size": metrics.vocabulary_size,
        "macro_f1_pct": metrics.macro_f1_pct,
        "unseen_benchmark_accuracy_pct": metrics.unseen_benchmark_accuracy_pct,
        "pii_leaked_in_vocab": metrics.pii_leaked_in_vocab,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return model_path, manifest_path


def load_verified_model(model_dir: Path, *, filename: str = "ticket_classifier.joblib") -> Pipeline:
    """Verifica el SHA-256 contra model_manifest.json ANTES de ejecutar joblib.load (OWASP A08 / CWE-502)."""
    model_path = safe_subpath(model_dir, filename)
    manifest_path = safe_subpath(model_dir, "model_manifest.json")
    if not model_path.exists() or not manifest_path.exists():
        raise FileNotFoundError(
            f"Artefacto o manifiesto SHA-256 no encontrado en '{model_dir}'. Entrená primero con `nlp-ticket-triage`."
        )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    expected_sha = str(manifest.get("sha256", "")).strip().lower()
    actual_sha = file_sha256(model_path).lower()
    if not expected_sha or actual_sha != expected_sha:
        raise RuntimeError(
            f"Integridad SHA-256 comprometida en '{model_path.name}' (OWASP A08 / CWE-502): carga bloqueada."
        )
    loaded = joblib.load(model_path)
    if not isinstance(loaded, Pipeline):
        raise RuntimeError("El artefacto deserializado no es un sklearn.pipeline.Pipeline válido.")
    return loaded


def _assign_priority(category: str, masked_text: str, routing_decision: str) -> str:
    norm = strip_accents(masked_text)
    if CRITICAL_URGENCY_RE.search(norm):
        return "critical"
    if category == "acceso_seguridad" or HIGH_URGENCY_RE.search(norm):
        return "high"
    if routing_decision == "manual_review" or category in {"soporte_tecnico", "facturacion_pagos"}:
        return "medium"
    return "low"


def predict_and_triage(
    model: Pipeline,
    tickets: list[CleanTicket],
    *,
    confidence_threshold: float = 0.62,
    min_class_margin: float = 0.15,
) -> list[TriagePrediction]:
    """Clasifica tickets enmascarados y deriva a revisión manual si confianza o margen están por debajo del umbral."""
    if not tickets:
        return []

    classes = [str(c) for c in model.classes_]
    proba_matrix = model.predict_proba([t.masked_text for t in tickets])
    predictions: list[TriagePrediction] = []

    for ticket, probs in zip(tickets, proba_matrix):
        ranked_idx = sorted(range(len(classes)), key=lambda i: -float(probs[i]))
        top1_cls = classes[ranked_idx[0]]
        top1_p = round(float(probs[ranked_idx[0]]), 4)
        top2_cls = classes[ranked_idx[1]] if len(ranked_idx) > 1 else top1_cls
        top2_p = round(float(probs[ranked_idx[1]]), 4) if len(ranked_idx) > 1 else 0.0
        margin = round(top1_p - top2_p, 4)

        reasons: list[str] = []
        if top1_p < confidence_threshold:
            reasons.append(f"low_confidence({top1_p:.2f}<{confidence_threshold:.2f})")
        if margin < min_class_margin:
            reasons.append(f"low_margin({margin:.2f}<{min_class_margin:.2f})")

        if reasons:
            decision = "manual_review"
            reason_str = ";".join(reasons)
        else:
            decision = "auto_routed"
            reason_str = "confidence_and_margin_ok"

        priority = _assign_priority(top1_cls, ticket.masked_text, decision)
        predictions.append(
            TriagePrediction(
                ticket_id=ticket.ticket_id,
                customer_email_sha256=ticket.customer_email_sha256,
                channel=ticket.channel,
                masked_text=ticket.masked_text,
                predicted_category=top1_cls,
                confidence=top1_p,
                second_category=top2_cls,
                class_margin=margin,
                priority=priority,
                routing_decision=decision,
                review_reason=reason_str,
            )
        )
    return predictions
