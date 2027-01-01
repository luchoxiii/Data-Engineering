"""Modelo NLP híbrido (TF-IDF palabras + subpalabras char_wb) + Regresión Logística Calibrada, serialización JSON segura sin pickle (CWE-502) y triage."""

from __future__ import annotations

import hmac
import hashlib
import json
import math
import os
import re
import unicodedata
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
from scipy import sparse
from scipy.special import expit
from sklearn.calibration import CalibratedClassifierCV
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, precision_recall_fscore_support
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
    accuracy_pct: float | None
    macro_f1_pct: float | None
    unseen_benchmark_accuracy_pct: float
    unseen_benchmark_auto_routed_pct: float
    auto_routed_test_pct: float | None
    auto_routed_accuracy_pct: float | None
    manual_review_test_pct: float | None
    per_class_f1: dict[str, float]
    vocabulary_size: int
    pii_leaked_in_vocab: int
    unseen_benchmark_macro_f1_pct: float = 0.0
    holdout_leakage_overlap_count: int = 0
    evaluation_split_mode: str = "group_stratified"
    independent_evaluation: bool = True
    evaluation_status: str = "INDEPENDENT_GROUP_HOLDOUT"


def _ticket_group_key(ticket: CleanTicket) -> str:
    """Clave canónica global de grupo basada en asunto/texto normalizado."""
    return (
        normalize_spanish_nlp_text(ticket.masked_subject)
        or normalize_spanish_nlp_text(ticket.masked_text)
        or ticket.content_sha256
    )


def _build_global_atomic_groups(tickets: list[CleanTicket]) -> list[tuple[str, list[int], Counter[str]]]:
    """Agrupa globalmente todos los índices por asunto/texto normalizado sin separar por clase."""
    n = len(tickets)
    parent = list(range(n))

    def _find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    def _union(i: int, j: int) -> None:
        ri, rj = _find(i), _find(j)
        if ri != rj:
            if ri < rj:
                parent[rj] = ri
            else:
                parent[ri] = rj

    seen_keys: dict[str, int] = {}
    for idx, t in enumerate(tickets):
        subj_key = normalize_spanish_nlp_text(t.masked_subject)
        text_key = normalize_spanish_nlp_text(t.masked_text)
        keys = [k for k in (f"s:{subj_key}" if subj_key else "", f"t:{text_key}" if text_key else "") if k]
        if not keys:
            keys = [f"h:{t.content_sha256}"]
        for key in keys:
            prev = seen_keys.get(key)
            if prev is not None:
                _union(idx, prev)
            else:
                seen_keys[key] = idx

    components_map: dict[int, list[int]] = defaultdict(list)
    for idx in range(n):
        components_map[_find(idx)].append(idx)

    components: list[tuple[str, list[int], Counter[str]]] = []
    for member_indices in components_map.values():
        canon_key = min(_ticket_group_key(tickets[i]) for i in member_indices)
        cls_counts = Counter(str(tickets[i].label) for i in member_indices)
        components.append((canon_key, member_indices, cls_counts))

    components.sort(key=lambda item: (item[0], item[1][0]))
    return components


def _stratified_group_split_tickets(
    tickets: list[CleanTicket],
    test_ratio: float,
    seed: int,
) -> tuple[list[CleanTicket], list[CleanTicket], str]:
    """Asigna cada grupo global normalizado de forma atómica a train O test (nunca ambos), balanceando clases."""
    components = _build_global_atomic_groups(tickets)
    total_per_class = Counter(str(t.label) for t in tickets)
    all_classes = sorted(total_per_class.keys())

    if len(components) >= 2 and all_classes:
        rng = np.random.default_rng(seed)
        perm = rng.permutation(len(components))
        shuffled_components = [components[int(i)] for i in perm]

        target_test = {c: max(1.0, total_per_class[c] * test_ratio) for c in all_classes}
        train_counts: Counter[str] = Counter(total_per_class)
        test_counts: Counter[str] = Counter()
        in_test: set[int] = set()

        def _split_error(counts: Counter[str]) -> float:
            return sum(
                ((counts.get(c, 0) - target_test[c]) / max(target_test[c], 1.0)) ** 2
                for c in all_classes
            )

        current_err = _split_error(test_counts)
        while True:
            best_pos: int | None = None
            best_err = current_err
            for pos, (_canon, _idxs, g_counts) in enumerate(shuffled_components):
                if pos in in_test:
                    continue
                if any(train_counts[c] - cnt < 2 for c, cnt in g_counts.items()):
                    continue
                cand_err = _split_error(test_counts + g_counts)
                if cand_err < best_err - 1e-12:
                    best_err = cand_err
                    best_pos = pos
            if best_pos is None:
                break
            in_test.add(best_pos)
            g_counts = shuffled_components[best_pos][2]
            test_counts += g_counts
            train_counts -= g_counts
            current_err = best_err

        # Si el umbral de error no movió ningún grupo, elegir el grupo factible de menor desvío
        if not in_test:
            fallback_pos: int | None = None
            fallback_err = float("inf")
            for pos, (_canon, _idxs, g_counts) in enumerate(shuffled_components):
                if any(train_counts[c] - cnt < 2 for c, cnt in g_counts.items()):
                    continue
                cand_err = _split_error(test_counts + g_counts)
                if cand_err < fallback_err:
                    fallback_err = cand_err
                    fallback_pos = pos
            if fallback_pos is not None:
                in_test.add(fallback_pos)

        train_tickets: list[CleanTicket] = []
        test_tickets: list[CleanTicket] = []
        for pos, (_canon, idxs, _g_counts) in enumerate(shuffled_components):
            target_bucket = test_tickets if pos in in_test else train_tickets
            for idx in idxs:
                target_bucket.append(tickets[idx])

        train_class_counts = Counter(str(t.label) for t in train_tickets)
        if (
            train_tickets
            and test_tickets
            and len(train_class_counts) == len(all_classes)
            and min(train_class_counts.values()) >= 2
        ):
            train_groups = {_ticket_group_key(t) for t in train_tickets}
            test_groups = {_ticket_group_key(t) for t in test_tickets}
            if not train_groups.isdisjoint(test_groups):
                raise RuntimeError(
                    "Fuga de grupos detectada entre train y test en modo group_stratified."
                )
            return train_tickets, test_tickets, "group_stratified"

    # Grupos globales inseparables: nunca compartir textos normalizados entre train y test
    return list(tickets), [], "inseparable_groups"


def _stratified_group_split(
    tickets: list[CleanTicket],
    test_ratio: float,
    seed: int,
) -> tuple[list[str], list[str], list[str], list[str], str]:
    """Divide train/test manteniendo grupos globales normalizados estrictamente atómicos."""
    train_tickets, test_tickets, split_mode = _stratified_group_split_tickets(
        tickets,
        test_ratio=test_ratio,
        seed=seed,
    )
    x_train = [t.masked_text for t in train_tickets]
    x_test = [t.masked_text for t in test_tickets]
    y_train = [str(t.label) for t in train_tickets]
    y_test = [str(t.label) for t in test_tickets]
    return x_train, x_test, y_train, y_test, split_mode


class SafeJSONNLPClassifier:
    """Clasificador lineal calibrado reconstruido 100% desde JSON seguro (cero pickle / CWE-502 imposible)."""

    def __init__(self, payload: dict[str, Any]) -> None:
        if payload.get("format") != "nlp_triage_safe_json_v1":
            raise RuntimeError("Formato de artefacto JSON NLP inválido o no soportado (CWE-502).")
        classes = payload.get("classes")
        if not isinstance(classes, list) or len(classes) < 2 or not all(isinstance(c, str) for c in classes):
            raise RuntimeError("Lista de clases inválida en artefacto JSON NLP (CWE-502).")
        self.classes_ = np.array(classes, dtype=object)
        self._weights: dict[str, float] = {
            str(k): float(v) for k, v in dict(payload.get("transformer_weights", {})).items()
        }
        self._vectorizers: list[tuple[str, TfidfVectorizer]] = []
        for spec in payload.get("vectorizers", []):
            name = str(spec["name"])
            vocab_raw = spec["vocabulary"]
            if not isinstance(vocab_raw, dict) or not vocab_raw:
                raise RuntimeError(f"Vocabulario inválido en vectorizador '{name}' (CWE-502).")
            vocab = {str(k): int(v) for k, v in vocab_raw.items()}
            idf = np.asarray(spec["idf"], dtype=np.float64)
            if idf.ndim != 1 or len(idf) != len(vocab) or not np.all(np.isfinite(idf)):
                raise RuntimeError(f"Vector IDF inválido en vectorizador '{name}' (CWE-502).")
            vec = TfidfVectorizer(
                preprocessor=normalize_spanish_nlp_text,
                analyzer=str(spec["analyzer"]),
                ngram_range=(int(spec["ngram_range"][0]), int(spec["ngram_range"][1])),
                sublinear_tf=bool(spec.get("sublinear_tf", True)),
                norm=spec.get("norm", "l2"),
                stop_words=spec.get("stop_words"),
                token_pattern=spec.get("token_pattern", r"(?u)\b\w\w+\b"),
                vocabulary=vocab,
            )
            vec.idf_ = idf
            vec._tfidf.idf_ = idf
            vec._tfidf._idf_diag = sparse.diags(idf, offsets=0, shape=(len(idf), len(idf)), format="csr")
            self._vectorizers.append((name, vec))

        if not self._vectorizers:
            raise RuntimeError("Artefacto JSON NLP sin vectorizadores (CWE-502).")

        self._folds: list[tuple[np.ndarray, np.ndarray, list[tuple[float, float]]]] = []
        for fold in payload.get("calibrated_folds", []):
            coef = np.asarray(fold["coef"], dtype=np.float64)
            intercept = np.asarray(fold["intercept"], dtype=np.float64)
            if not (np.all(np.isfinite(coef)) and np.all(np.isfinite(intercept))):
                raise RuntimeError("Pesos no finitos detectados en artefacto JSON NLP (CWE-502).")
            cals = [(float(c["a"]), float(c["b"])) for c in fold["calibrators"]]
            if not all(math.isfinite(a) and math.isfinite(b) for a, b in cals):
                raise RuntimeError("Parámetros de calibración no finitos en artefacto JSON NLP (CWE-502).")
            self._folds.append((coef, intercept, cals))
        if not self._folds:
            raise RuntimeError("Artefacto JSON NLP sin estimadores calibrados (CWE-502).")

    @property
    def vocabulary_size(self) -> int:
        return sum(len(v.vocabulary_) for _, v in self._vectorizers)

    def _transform_features(self, texts: list[str]) -> sparse.csr_matrix:
        blocks = []
        for name, vec in self._vectorizers:
            mat = vec.transform(texts)
            w = self._weights.get(name, 1.0)
            if w != 1.0:
                mat = mat * w
            blocks.append(mat)
        return sparse.hstack(blocks, format="csr")

    def predict_proba(self, texts: list[str]) -> np.ndarray:
        x_mat = self._transform_features(list(texts))
        n_samples = x_mat.shape[0]
        n_classes = len(self.classes_)
        mean_proba = np.zeros((n_samples, n_classes), dtype=np.float64)

        for coef, intercept, cals in self._folds:
            scores = x_mat.dot(coef.T)
            if sparse.issparse(scores):
                scores = scores.toarray()
            scores = np.asarray(scores, dtype=np.float64) + intercept
            if n_classes == 2:
                df_1d = scores.ravel()
                a, b = cals[0]
                p1 = expit(-(a * df_1d + b))
                fold_proba = np.column_stack([1.0 - p1, p1])
            else:
                fold_proba = np.zeros((n_samples, n_classes), dtype=np.float64)
                for idx, (a, b) in enumerate(cals):
                    fold_proba[:, idx] = expit(-(a * scores[:, idx] + b))
                row_sums = fold_proba.sum(axis=1, keepdims=True)
                zero_rows = row_sums.ravel() <= 0.0
                if np.any(zero_rows):
                    fold_proba[zero_rows] = 1.0 / n_classes
                    row_sums[zero_rows] = 1.0
                fold_proba = fold_proba / row_sums
            mean_proba += fold_proba

        mean_proba /= len(self._folds)
        return mean_proba


def _serialize_pipeline_to_safe_dict(model: Pipeline) -> dict[str, Any]:
    """Extrae únicamente tensores numéricos y vocabularios a JSON puro (cero pickle)."""
    union = model.named_steps["features"]
    clf: CalibratedClassifierCV = model.named_steps["clf"]
    vec_specs: list[dict[str, Any]] = []
    for name, vec in union.transformer_list:
        vec_specs.append(
            {
                "name": str(name),
                "analyzer": str(vec.analyzer),
                "ngram_range": [int(vec.ngram_range[0]), int(vec.ngram_range[1])],
                "sublinear_tf": bool(vec.sublinear_tf),
                "norm": vec.norm,
                "stop_words": list(vec.stop_words) if vec.stop_words is not None else None,
                "token_pattern": vec.token_pattern,
                "vocabulary": {str(k): int(v) for k, v in vec.vocabulary_.items()},
                "idf": [float(x) for x in vec.idf_.tolist()],
            }
        )
    folds: list[dict[str, Any]] = []
    for cc in clf.calibrated_classifiers_:
        est = cc.estimator
        cals = [{"a": float(c.a_), "b": float(c.b_)} for c in cc.calibrators]
        folds.append(
            {
                "coef": [[float(x) for x in row] for row in est.coef_.tolist()],
                "intercept": [float(x) for x in est.intercept_.tolist()],
                "calibrators": cals,
            }
        )
    return {
        "format": "nlp_triage_safe_json_v1",
        "classes": [str(c) for c in model.classes_],
        "transformer_weights": {
            str(k): float(v) for k, v in (union.transformer_weights or {}).items()
        },
        "vectorizers": vec_specs,
        "calibrated_folds": folds,
    }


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


def build_nlp_pipeline(random_seed: int = 42, *, calibration_cv: int = 3) -> Pipeline:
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
    calibrated = CalibratedClassifierCV(estimator=base_lr, cv=max(2, calibration_cv), method="sigmoid")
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

    class_counts = Counter(labels)
    if len(class_counts) < 2:
        raise ValueError(f"Se requieren al menos 2 clases distintas para entrenar (encontradas: {len(class_counts)}).")
    if min(class_counts.values()) < 3:
        raise ValueError(
            f"Cada clase requiere al menos 3 tickets para split estratificado + calibración (mínimo actual: {min(class_counts.values())})."
        )

    train_tickets, test_tickets, split_mode = _stratified_group_split_tickets(
        labeled_tickets,
        test_ratio=config.test_split_ratio,
        seed=config.random_seed,
    )
    x_train = [t.masked_text for t in train_tickets]
    x_test = [t.masked_text for t in test_tickets]
    y_train = [str(t.label) for t in train_tickets]
    y_test = [str(t.label) for t in test_tickets]

    train_groups = {_ticket_group_key(t) for t in train_tickets}
    test_groups = {_ticket_group_key(t) for t in test_tickets}
    train_norm_set = {normalize_spanish_nlp_text(t) for t in x_train}
    test_norm_set = {normalize_spanish_nlp_text(t) for t in x_test}
    leakage_overlap = len(train_norm_set & test_norm_set)

    if split_mode == "group_stratified" and (
        not train_groups.isdisjoint(test_groups) or not train_norm_set.isdisjoint(test_norm_set)
    ):
        raise RuntimeError(
            "Fuga de datos detectada entre train y test antes del entrenamiento "
            f"(grupos_solapados={len(train_groups & test_groups)}, textos_solapados={leakage_overlap})."
        )

    independent_eval = split_mode == "group_stratified" and len(x_test) > 0 and leakage_overlap == 0
    evaluation_status = (
        "INDEPENDENT_GROUP_HOLDOUT"
        if independent_eval
        else "NO_INDEPENDENT_EVALUATION_INSEPARABLE_GROUPS"
    )

    acc_pct: float | None = None
    macro_f1_pct: float | None = None
    auto_pct_out: float | None = None
    auto_acc_out: float | None = None
    manual_pct_out: float | None = None
    per_class: dict[str, float] = {}

    if independent_eval:
        min_train_class = min(Counter(y_train).values())
        if min_train_class < 2:
            raise ValueError(
                f"Tras el split train/test una clase quedó con menos de 2 muestras en entrenamiento (mínimo: {min_train_class})."
            )
        eval_model = build_nlp_pipeline(random_seed=config.random_seed, calibration_cv=min(3, min_train_class))
        eval_model.fit(x_train, y_train)

        pii_in_vocab = audit_vocabulary_zero_pii(eval_model)
        if pii_in_vocab > 0:
            raise RuntimeError(
                f"Fuga de PII detectada en vocabulario TF-IDF ({pii_in_vocab} términos). Entrenamiento abortado."
            )

        classes = list(eval_model.classes_)
        proba_matrix = eval_model.predict_proba(x_test)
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

        acc = float(accuracy_score(y_test, y_pred))
        macro_f1 = float(f1_score(y_test, y_pred, average="macro", zero_division=0))
        _prec, _rec, f1_arr, _sup = precision_recall_fscore_support(
            y_test, y_pred, labels=classes, zero_division=0
        )
        per_class = {str(cls): round(float(val) * 100.0, 2) for cls, val in zip(classes, f1_arr)}
        auto_pct = (auto_total / max(len(y_test), 1)) * 100.0
        # Nunca reportar 100.0% de precisión engañosa cuando auto_total == 0
        auto_acc = (auto_correct / auto_total * 100.0) if auto_total > 0 else 0.0
        acc_pct = round(acc * 100.0, 2)
        macro_f1_pct = round(macro_f1 * 100.0, 2)
        auto_pct_out = round(auto_pct, 2)
        auto_acc_out = round(auto_acc, 2)
        manual_pct_out = round(100.0 - auto_pct, 2)
        benchmark_model = eval_model
        eval_train_n = len(x_train)
        eval_test_n = len(x_test)
    else:
        eval_train_n = len(texts)
        eval_test_n = 0
        benchmark_model = None

    # Reentrenar modelo productivo final sobre el 100% de tickets etiquetados (sin contaminar las métricas holdout ya medidas)
    min_full_class = min(class_counts.values())
    final_model = build_nlp_pipeline(random_seed=config.random_seed, calibration_cv=min(3, min_full_class))
    final_model.fit(texts, labels)
    final_pii_in_vocab = audit_vocabulary_zero_pii(final_model)
    if final_pii_in_vocab > 0:
        raise RuntimeError(
            f"Fuga de PII detectada en vocabulario TF-IDF final ({final_pii_in_vocab} términos). Entrenamiento abortado."
        )

    # Evaluación independiente de generalización sobre 15 frases realistas en español NO presentes en el corpus
    active_bench_model = benchmark_model if benchmark_model is not None else final_model
    bench_classes = list(active_bench_model.classes_)
    unseen_texts = [txt for _lbl, txt in UNSEEN_GENERALIZATION_BENCHMARK]
    unseen_true = [lbl for lbl, _txt in UNSEEN_GENERALIZATION_BENCHMARK]
    unseen_probas = active_bench_model.predict_proba(unseen_texts)
    unseen_preds: list[str] = []
    unseen_hits = 0
    unseen_auto = 0
    for probs, expected in zip(unseen_probas, unseen_true):
        ranked_idx = sorted(range(len(bench_classes)), key=lambda i: -float(probs[i]))
        top1_p = float(probs[ranked_idx[0]])
        top2_p = float(probs[ranked_idx[1]]) if len(ranked_idx) > 1 else 0.0
        pred_lbl = str(bench_classes[ranked_idx[0]])
        unseen_preds.append(pred_lbl)
        if pred_lbl == expected:
            unseen_hits += 1
            if top1_p >= config.confidence_threshold and (top1_p - top2_p) >= config.min_class_margin:
                unseen_auto += 1
    unseen_macro_f1 = float(f1_score(unseen_true, unseen_preds, average="macro", zero_division=0))

    metrics = ModelEvaluationMetrics(
        train_samples=eval_train_n,
        test_samples=eval_test_n,
        accuracy_pct=acc_pct,
        macro_f1_pct=macro_f1_pct,
        unseen_benchmark_accuracy_pct=round((unseen_hits / len(unseen_true)) * 100.0, 2),
        unseen_benchmark_auto_routed_pct=round((unseen_auto / len(unseen_true)) * 100.0, 2),
        auto_routed_test_pct=auto_pct_out,
        auto_routed_accuracy_pct=auto_acc_out,
        manual_review_test_pct=manual_pct_out,
        per_class_f1=per_class,
        vocabulary_size=_total_vocabulary_size(final_model),
        pii_leaked_in_vocab=final_pii_in_vocab,
        unseen_benchmark_macro_f1_pct=round(unseen_macro_f1 * 100.0, 2),
        holdout_leakage_overlap_count=leakage_overlap if independent_eval else 0,
        evaluation_split_mode=split_mode,
        independent_evaluation=independent_eval,
        evaluation_status=evaluation_status,
    )
    return final_model, metrics


def _compute_hmac_hex(file_path: Path, signing_key: str) -> str:
    mac = hmac.new(signing_key.encode("utf-8"), digestmod=hashlib.sha256)
    with file_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            mac.update(chunk)
    return mac.hexdigest()


def save_verified_model(
    model: Pipeline,
    model_dir: Path,
    metrics: ModelEvaluationMetrics,
    *,
    filename: str = "ticket_classifier.json",
    cloud_artifact_uri: str = "",
) -> tuple[Path, Path]:
    """Persiste atómicamente (tmp->os.replace) el modelo en JSON puro sin pickle + manifiesto SHA-256/HMAC (CWE-502)."""
    model_dir.mkdir(parents=True, exist_ok=True)
    model_path = safe_subpath(model_dir, filename)
    manifest_path = safe_subpath(model_dir, "model_manifest.json")
    tmp_model = safe_subpath(model_dir, f".{filename}.tmp")
    tmp_manifest = safe_subpath(model_dir, ".model_manifest.json.tmp")

    safe_payload = _serialize_pipeline_to_safe_dict(model)
    tmp_model.write_text(json.dumps(safe_payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp_model, model_path)
    digest = file_sha256(model_path)
    signing_key = os.getenv("NLP_MODEL_SIGNING_KEY", "").strip()
    manifest: dict[str, Any] = {
        "model_file": model_path.name,
        "serialization_format": "nlp_triage_safe_json_v1",
        "sha256": digest,
        "saved_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "classes": [str(c) for c in model.classes_],
        "vocabulary_size": metrics.vocabulary_size,
        "macro_f1_pct": metrics.macro_f1_pct,
        "independent_evaluation": metrics.independent_evaluation,
        "evaluation_status": metrics.evaluation_status,
        "unseen_benchmark_accuracy_pct": metrics.unseen_benchmark_accuracy_pct,
        "pii_leaked_in_vocab": metrics.pii_leaked_in_vocab,
        **({"cloud_artifact_uri": cloud_artifact_uri} if cloud_artifact_uri else {}),
    }
    if signing_key:
        manifest["hmac_sha256"] = _compute_hmac_hex(model_path, signing_key)
    tmp_manifest.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp_manifest, manifest_path)
    return model_path, manifest_path


def load_verified_model(
    model_dir: Path,
    *,
    filename: str = "ticket_classifier.json",
) -> SafeJSONNLPClassifier:
    """Verifica SHA-256 (+ HMAC si NLP_MODEL_SIGNING_KEY está definido) y carga JSON puro sin pickle (OWASP A08 / CWE-502)."""
    model_path = safe_subpath(model_dir, filename)
    manifest_path = safe_subpath(model_dir, "model_manifest.json")
    if not model_path.exists() or not manifest_path.exists():
        raise FileNotFoundError(
            f"Artefacto o manifiesto SHA-256 no encontrado en '{model_dir}'. Entrená primero con `nlp-ticket-triage`."
        )
    if model_path.suffix.lower() != ".json":
        raise RuntimeError(
            f"Extensión de artefacto insegura '{model_path.suffix}' bloqueada (CWE-502): solo se admite JSON sin pickle."
        )
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, RecursionError) as exc:
        raise RuntimeError(f"Manifiesto SHA-256 corrupto o inválido en '{manifest_path.name}': {type(exc).__name__}") from exc
    if not isinstance(manifest, dict) or manifest.get("model_file") != model_path.name:
        raise RuntimeError(f"Manifiesto SHA-256 inconsistente para '{model_path.name}' (OWASP A08 / CWE-502).")
    expected_sha = str(manifest.get("sha256", "")).strip().lower()
    actual_sha = file_sha256(model_path).lower()
    if not expected_sha or not hmac.compare_digest(actual_sha, expected_sha):
        raise RuntimeError(
            f"Integridad SHA-256 comprometida en '{model_path.name}' (OWASP A08 / CWE-502): carga bloqueada."
        )
    signing_key = os.getenv("NLP_MODEL_SIGNING_KEY", "").strip()
    if signing_key:
        expected_mac = str(manifest.get("hmac_sha256", "")).strip().lower()
        actual_mac = _compute_hmac_hex(model_path, signing_key).lower()
        if not expected_mac or not hmac.compare_digest(actual_mac, expected_mac):
            raise RuntimeError(
                f"Firma HMAC-SHA256 inválida o ausente en '{model_path.name}' (OWASP A08 / CWE-502): carga bloqueada."
            )
    try:
        payload = json.loads(model_path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
        raise RuntimeError(
            f"Artefacto JSON corrupto o binario/pickle no permitido en '{model_path.name}' (CWE-502): {type(exc).__name__}"
        ) from exc
    if not isinstance(payload, dict):
        raise RuntimeError("El artefacto JSON del modelo debe ser un objeto válido (CWE-502).")
    return SafeJSONNLPClassifier(payload)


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
    model: Pipeline | SafeJSONNLPClassifier,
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
