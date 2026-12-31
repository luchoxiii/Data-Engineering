"""Extractor estructurado de Knowledge Graph con validación estricta contra kg_extraction_v1.schema.json."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .corpus import SourceDocument
from .embeddings import normalize_text
from .security import detect_prompt_or_cypher_injection, hash_pii_email, redact_pii_text

VALID_ENTITY_TYPES = frozenset(
    {"Service", "DataStore", "CompliancePolicy", "Team", "Runbook", "Technology", "Incident"}
)
VALID_RELATION_TYPES = frozenset(
    {"DEPENDS_ON", "STORES_IN", "GOVERNED_BY", "OWNED_BY", "MITIGATED_BY", "AFFECTED", "RUNS_ON"}
)
VALID_CLASSIFICATIONS = frozenset({"public", "internal", "confidential"})
SAFE_ENTITY_ID_RE = re.compile(r"^[A-Z0-9_-]{3,48}$")
SAFE_CHUNK_ID_RE = re.compile(r"^DOC-[0-9]{3,6}#C[0-9]{2,4}$")
SAFE_DOC_ID_RE = re.compile(r"^DOC-[0-9]{3,6}$")

# Catálogo canónico de entidades conocidas (permite extracción determinística sin costo ni alucinaciones)
CANONICAL_ENTITIES: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    ("SVC_PAYMENTS", "Payments Stream Service", "Service", ("payments stream service", "servicio de pagos")),
    ("SVC_C360", "Customer 360 Lakehouse", "Service", ("customer 360 lakehouse", "customer 360")),
    ("SVC_RECOMMENDER", "Retail Graph Recommender", "Service", ("retail graph recommender", "recomendador retail")),
    ("DS_DELTA_LEDGER", "Delta Fraud Ledger", "DataStore", ("delta fraud ledger", "ledger delta")),
    ("DS_SNOWFLAKE", "Snowflake Analytics Warehouse", "DataStore", ("snowflake analytics warehouse", "snowflake")),
    ("DS_NEO4J", "Neo4j 5 Knowledge Store", "DataStore", ("neo4j 5 knowledge store", "neo4j knowledge store")),
    ("POL_PCI_DSS", "PCI-DSS Tokenization Policy", "CompliancePolicy", ("pci-dss tokenization policy", "pci-dss")),
    ("POL_GDPR", "GDPR Retention Policy", "CompliancePolicy", ("gdpr retention policy", "politica gdpr")),
    ("TEAM_FINSEC", "FinSec Governance Team", "Team", ("finsec governance team", "finsec")),
    ("TEAM_PRIVACY", "Privacy DPO Team", "Team", ("privacy dpo team", "equipo de privacidad")),
    ("TEAM_SRE", "Streaming SRE Team", "Team", ("streaming sre team", "equipo sre")),
    ("TEAM_DATA_ENG", "Data Platform Engineering", "Team", ("data platform engineering",)),
    ("TECH_FLINK", "Apache Flink Cluster", "Technology", ("apache flink cluster", "apache flink")),
    ("TECH_AIRFLOW", "Airflow DataOps Orchestrator", "Technology", ("airflow dataops orchestrator", "airflow")),
    ("INC_402", "INC-402 Watermark Lag", "Incident", ("inc-402 watermark lag", "inc-402")),
    ("INC_519", "INC-519 Schema Drift", "Incident", ("inc-519 schema drift", "inc-519")),
    ("RB_FLINK_BP", "Runbook RB-FLINK-BACKPRESSURE", "Runbook", ("runbook rb-flink-backpressure", "rb-flink-backpressure")),
    ("RB_DBT_ROLLBACK", "Runbook RB-DBT-CONTRACT-ROLLBACK", "Runbook", ("runbook rb-dbt-contract-rollback", "rb-dbt-contract-rollback")),
)

# Reglas de relaciones dirigidas verificadas por co-ocurrencia y marcadores verbales en el mismo chunk
RELATION_CUES: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    ("Service", "DataStore", "STORES_IN", ("almacena", "escribe", "persiste", "stores", "writes")),
    ("Service", "Technology", "RUNS_ON", ("ejecuta", "sobre", "runs on")),
    ("Service", "Technology", "DEPENDS_ON", ("depende", "depends")),
    ("DataStore", "CompliancePolicy", "GOVERNED_BY", ("regido", "gobernado", "governed")),
    ("CompliancePolicy", "Team", "OWNED_BY", ("pertenece", "propiedad", "owned", "responsabilidad")),
    ("Incident", "Service", "AFFECTED", ("afecto", "affected")),
    ("Incident", "Runbook", "MITIGATED_BY", ("resuelto", "mitigo", "aplicando", "siguiendo", "mitigated")),
    ("Runbook", "Team", "OWNED_BY", ("responsabilidad", "pertenece", "propiedad", "owned")),
    ("Runbook", "Technology", "DEPENDS_ON", ("sobre", "apache flink")),
)


@dataclass(frozen=True)
class DocumentChunk:
    chunk_id: str
    doc_id: str
    doc_title: str
    domain: str
    author_sha256: str
    updated_utc: str
    chunk_index: int
    text: str
    classification: str = "internal"
    content_sha256: str = ""


@dataclass(frozen=True)
class ExtractedEntity:
    entity_id: str
    name: str
    entity_type: str


@dataclass(frozen=True)
class ExtractedRelation:
    source_id: str
    relation_type: str
    target_id: str
    confidence: float
    source_chunk_id: str


@dataclass(frozen=True)
class QuarantineItem:
    doc_id: str
    error_reason: str
    redacted_snippet: str


@dataclass(frozen=True)
class ExtractionBatch:
    chunks: list[DocumentChunk]
    chunk_entities: dict[str, list[ExtractedEntity]]
    relations: list[ExtractedRelation]
    quarantine: list[QuarantineItem]
    duplicates_skipped: int = 0


def validate_extraction_payload(payload: dict[str, Any]) -> None:
    """Valida estrictamente la salida de extracción contra el contrato kg_extraction_v1.schema.json."""
    required_top = {"chunk_id", "doc_id", "entities", "relations"}
    if set(payload.keys()) != required_top:
        raise ValueError(f"Claves inválidas en extracción KG (additionalProperties=false): {sorted(payload.keys())}")
    if not SAFE_CHUNK_ID_RE.match(str(payload["chunk_id"])):
        raise ValueError(f"chunk_id inválido: '{payload['chunk_id']}'")
    if not SAFE_DOC_ID_RE.match(str(payload["doc_id"])):
        raise ValueError(f"doc_id inválido: '{payload['doc_id']}'")

    seen_ids: set[str] = set()
    for ent in payload["entities"]:
        if set(ent.keys()) != {"entity_id", "name", "entity_type"}:
            raise ValueError(f"Entidad con campos no permitidos: {sorted(ent.keys())}")
        eid = str(ent["entity_id"])
        if not SAFE_ENTITY_ID_RE.match(eid):
            raise ValueError(f"entity_id inválido: '{eid}'")
        if ent["entity_type"] not in VALID_ENTITY_TYPES:
            raise ValueError(f"entity_type fuera de esquema: '{ent['entity_type']}'")
        seen_ids.add(eid)

    for rel in payload["relations"]:
        if set(rel.keys()) != {"source_id", "relation_type", "target_id", "confidence"}:
            raise ValueError(f"Relación con campos no permitidos: {sorted(rel.keys())}")
        if rel["relation_type"] not in VALID_RELATION_TYPES:
            raise ValueError(f"relation_type fuera de esquema: '{rel['relation_type']}'")
        if rel["source_id"] not in seen_ids or rel["target_id"] not in seen_ids:
            raise ValueError("Relación referencia una entidad no declarada en el mismo chunk.")
        conf = float(rel["confidence"])
        if not (0.5 <= conf <= 1.0):
            raise ValueError(f"confidence fuera de rango [0.5, 1.0]: {conf}")


def _split_long_sentence(sentence: str, max_chars: int) -> list[str]:
    """Divide oraciones individuales > max_chars en límites de palabra sin truncar contenido."""
    words = sentence.split()
    out: list[str] = []
    buf = ""
    for w in words:
        if not buf:
            buf = w
        elif len(buf) + 1 + len(w) <= max_chars:
            buf = f"{buf} {w}"
        else:
            out.append(buf)
            buf = w
    if buf:
        out.append(buf)
    return out


def chunk_text(text: str, max_chars: int = 320) -> list[str]:
    """Divide texto limpio respetando límites de oración y cota estricta max_chars."""
    cleaned = " ".join(text.split())
    if not cleaned:
        return []
    if len(cleaned) <= max_chars:
        return [cleaned]
    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", cleaned) if s.strip()]
    chunks: list[str] = []
    buf = ""
    for sent in sentences:
        if len(sent) > max_chars:
            if buf:
                chunks.append(buf)
                buf = ""
            chunks.extend(_split_long_sentence(sent, max_chars))
            continue
        if not buf:
            buf = sent
        elif len(buf) + 1 + len(sent) <= max_chars:
            buf = f"{buf} {sent}"
        else:
            chunks.append(buf)
            buf = sent
    if buf:
        chunks.append(buf)
    return chunks


_ALIAS_PATTERNS: tuple[tuple[str, str, str, tuple[re.Pattern[str], ...]], ...] = tuple(
    (
        eid,
        name,
        etype,
        tuple(re.compile(rf"(?<![a-z0-9]){re.escape(alias)}(?![a-z0-9])") for alias in aliases),
    )
    for eid, name, etype, aliases in CANONICAL_ENTITIES
)


def match_entities_in_text(text: str) -> list[ExtractedEntity]:
    """Identifica entidades canónicas con límites de palabra (evita falsos positivos por subcadena)."""
    norm = normalize_text(text)
    found: list[ExtractedEntity] = []
    for eid, name, etype, patterns in _ALIAS_PATTERNS:
        if any(pat.search(norm) for pat in patterns):
            found.append(ExtractedEntity(entity_id=eid, name=name, entity_type=etype))
    return found


def extract_validated_kg(
    documents: list[SourceDocument],
    *,
    chunk_size_chars: int = 320,
) -> ExtractionBatch:
    """Ejecuta guardas OWASP LLM01/PII, deduplicación por doc_id, chunking y extracción KG validada."""
    chunks: list[DocumentChunk] = []
    chunk_entities: dict[str, list[ExtractedEntity]] = {}
    relations: list[ExtractedRelation] = []
    quarantine: list[QuarantineItem] = []
    seen_doc_ids: set[str] = set()
    seen_content_hashes: set[str] = set()
    duplicates_skipped = 0

    for doc in documents:
        if not SAFE_DOC_ID_RE.match(doc.doc_id):
            quarantine.append(QuarantineItem(doc.doc_id or "UNKNOWN", "doc_id inválido", redact_pii_text(doc.body)[:240]))
            continue
        if doc.doc_id in seen_doc_ids:
            duplicates_skipped += 1
            continue

        classification = str(getattr(doc, "classification", "internal")).strip().lower()
        if classification not in VALID_CLASSIFICATIONS:
            quarantine.append(
                QuarantineItem(doc.doc_id, f"classification fuera de política: '{classification}'", redact_pii_text(doc.body)[:240])
            )
            continue

        inj = detect_prompt_or_cypher_injection(f"{doc.title} {doc.body}")
        if inj:
            quarantine.append(
                QuarantineItem(doc.doc_id, f"OWASP LLM01/CWE-943 bloqueado ({inj})", redact_pii_text(doc.body)[:240])
            )
            continue

        if not doc.author_email or "@" not in doc.author_email:
            quarantine.append(
                QuarantineItem(doc.doc_id, "author_email faltante o inválido", redact_pii_text(doc.body)[:240])
            )
            continue

        try:
            dt = datetime.fromisoformat(doc.updated_utc.replace("Z", "+00:00"))
            dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
            norm_updated_utc = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        except (ValueError, AttributeError):
            quarantine.append(
                QuarantineItem(doc.doc_id, f"updated_utc ISO-8601 inválido: '{doc.updated_utc}'", redact_pii_text(doc.body)[:240])
            )
            continue

        redacted_title = redact_pii_text(doc.title).strip()
        redacted_body = redact_pii_text(doc.body).strip()
        if len(redacted_body) < 15:
            quarantine.append(QuarantineItem(doc.doc_id, "documento vacío o demasiado corto", redacted_body[:240]))
            continue

        # Deduplicación por hash de contenido normalizado sin tildes (bloquea copias re-subidas con distinto doc_id)
        content_sha = hashlib.sha256(" ".join(normalize_text(redacted_body).split()).encode("utf-8")).hexdigest()
        if content_sha in seen_content_hashes:
            duplicates_skipped += 1
            continue

        seen_doc_ids.add(doc.doc_id)
        seen_content_hashes.add(content_sha)
        author_sha = hash_pii_email(doc.author_email)
        raw_parts = chunk_text(redacted_body, max_chars=chunk_size_chars)
        for idx, part in enumerate(raw_parts, start=1):
            cid = f"{doc.doc_id}#C{idx:02d}"
            chunk = DocumentChunk(
                chunk_id=cid,
                doc_id=doc.doc_id,
                doc_title=redacted_title,
                domain=doc.domain,
                author_sha256=author_sha,
                updated_utc=norm_updated_utc,
                chunk_index=idx,
                text=part,
                classification=classification,
                content_sha256=content_sha,
            )
            # Solo anteponer el título al primer chunk para evitar fuga de entidades hacia chunks posteriores
            extraction_text = f"{redacted_title}. {part}" if idx == 1 else part
            ents = match_entities_in_text(extraction_text)
            norm_part = normalize_text(extraction_text)
            rel_dicts: list[dict[str, Any]] = []
            seen_rel_sig: set[tuple[str, str, str]] = set()
            for src in ents:
                for tgt in ents:
                    if src.entity_id == tgt.entity_id:
                        continue
                    for s_type, t_type, r_type, cues in RELATION_CUES:
                        if src.entity_type == s_type and tgt.entity_type == t_type:
                            if any(cue in norm_part for cue in cues):
                                sig = (src.entity_id, r_type, tgt.entity_id)
                                if sig not in seen_rel_sig:
                                    seen_rel_sig.add(sig)
                                    rel_dicts.append(
                                        {
                                            "source_id": src.entity_id,
                                            "relation_type": r_type,
                                            "target_id": tgt.entity_id,
                                            "confidence": 0.95,
                                        }
                                    )

            payload = {
                "chunk_id": cid,
                "doc_id": doc.doc_id,
                "entities": [
                    {"entity_id": e.entity_id, "name": e.name, "entity_type": e.entity_type} for e in ents
                ],
                "relations": rel_dicts,
            }
            validate_extraction_payload(payload)
            chunks.append(chunk)
            chunk_entities[cid] = ents
            for rd in rel_dicts:
                relations.append(
                    ExtractedRelation(
                        source_id=str(rd["source_id"]),
                        relation_type=str(rd["relation_type"]),
                        target_id=str(rd["target_id"]),
                        confidence=float(rd["confidence"]),
                        source_chunk_id=cid,
                    )
                )

    return ExtractionBatch(
        chunks=chunks,
        chunk_entities=chunk_entities,
        relations=relations,
        quarantine=quarantine,
        duplicates_skipped=duplicates_skipped,
    )
