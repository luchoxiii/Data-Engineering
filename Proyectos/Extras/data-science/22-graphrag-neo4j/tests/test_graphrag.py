"""Pruebas funcionales, multi-salto, citas, evaluación Vector-Only vs Hybrid GraphRAG y Neo4j 5 Vector Index."""

from __future__ import annotations

import json
import sqlite3
import sys
import types
from contextlib import closing
from pathlib import Path

import pytest

from graphrag_neo4j.config import GraphRAGConfig
from graphrag_neo4j.corpus import build_enterprise_corpus
from graphrag_neo4j.embeddings import LocalHashEmbedder, cosine_similarity
from graphrag_neo4j.extractor import extract_validated_kg, validate_extraction_payload
from graphrag_neo4j.graphrag_engine import InMemoryGraphRAGStore
from graphrag_neo4j.neo4j_adapter import split_cypher_statements
from graphrag_neo4j.pipeline import main, run_graphrag_pipeline
from graphrag_neo4j.synthesizer import synthesize_grounded_answer
from graphrag_neo4j.validator import validate_graphrag_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(tmp_path: Path, **overrides: object) -> GraphRAGConfig:
    base = dict(
        graphrag_mode="memory",
        embedding_mode="local_hash",
        llm_mode="grounded_extractive",
        neo4j_uri="bolt://127.0.0.1:7687",
        neo4j_database="neo4j",
        neo4j_user="neo4j",
        neo4j_password="",
        embedding_dim=128,
        embedding_model="all-MiniLM-L6-v2",
        llm_endpoint_url="",
        llm_model="gpt-4o-mini",
        llm_api_key="",
        top_k_chunks=4,
        max_graph_hops=3,
        min_similarity_threshold=0.18,
        chunk_size_chars=320,
        export_dir=tmp_path / "exports",
        quarantine_dir=tmp_path / "quarantine",
        audit_db_path=tmp_path / "audit.db",
        project_root=PROJECT_ROOT,
    )
    base.update(overrides)
    return GraphRAGConfig(**base)  # type: ignore[arg-type]


def test_e2e_multihop_graphrag_citations_and_eval_beats_vector_only(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    q = "¿Qué equipo es dueño de la política que gobierna el almacén donde escribe Payments Stream Service?"
    report, store, answer, eval_summary = run_graphrag_pipeline(cfg, query=q, role="admin")

    # 10 documentos limpios ingeridos y 2 maliciosos/corruptos en cuarentena
    assert report.graph_counts["documents"] == 10
    assert report.graph_counts["entities"] >= 15
    assert report.graph_counts["relations"] >= 12
    assert report.quarantined_docs == 2

    # Respuesta 3-hop debe encontrar FinSec Governance Team con citas exactas 100% fieles
    assert answer.status == "ANSWERED"
    assert "FinSec Governance Team" in answer.answer
    assert "DOC-003#C01" in answer.citations
    assert answer.faithfulness_pct == 100.0

    # Benchmark: Hybrid GraphRAG debe superar claramente a Vector-Only en multi-salto y lograr 100% abstención
    assert eval_summary is not None
    assert eval_summary.hybrid_graphrag_multihop_pct == 100.0
    assert eval_summary.hybrid_graphrag_multihop_pct > eval_summary.vector_only_multihop_pct
    assert eval_summary.hybrid_graphrag_recall_pct >= eval_summary.vector_only_recall_pct
    assert eval_summary.avg_faithfulness_pct == 100.0
    assert eval_summary.abstention_accuracy_pct == 100.0

    # Artefactos y auditoría SQLite WAL presentes
    for fname in ("evaluation_report.csv", "kg_triples.csv", "graphrag_summary.json"):
        assert (cfg.export_dir / fname).exists()
    assert (cfg.quarantine_dir / "graphrag_quarantine.csv").exists()
    with closing(sqlite3.connect(cfg.audit_db_path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM graphrag_runs").fetchone()[0] == 1


def test_idempotent_ingest_and_abstention_on_out_of_domain_query(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    docs = build_enterprise_corpus(include_malicious_samples=False)
    batch = extract_validated_kg(docs)
    embedder = LocalHashEmbedder(dim=128)

    store = InMemoryGraphRAGStore()
    store.ingest(batch, embedder)
    first_counts = store.summary_counts()
    store.ingest(batch, embedder)
    assert store.summary_counts() == first_counts

    # Similitud coseno determinística y normalizada
    v1 = embedder.embed("Payments Stream Service Delta Fraud Ledger")
    assert abs(cosine_similarity(v1, v1) - 1.0) < 1e-4

    # Consulta fuera de dominio -> abstención segura INSUFFICIENT_EVIDENCE (cero alucinaciones)
    ret = store.hybrid_retrieve(
        "¿Cuántos cráteres tiene la luna Europa de Júpiter?",
        embedder,
        min_similarity=0.25,
    )
    ans = synthesize_grounded_answer(ret, cfg)
    assert ans.status == "INSUFFICIENT_EVIDENCE"
    assert ans.citations == []
    assert ans.faithfulness_pct == 100.0


def test_strict_kg_extraction_schema_rejects_invalid_payloads() -> None:
    with pytest.raises(ValueError, match="additionalProperties"):
        validate_extraction_payload({"chunk_id": "DOC-001#C01", "doc_id": "DOC-001", "entities": [], "relations": [], "extra": 1})
    with pytest.raises(ValueError, match="entity_type"):
        validate_extraction_payload(
            {
                "chunk_id": "DOC-001#C01",
                "doc_id": "DOC-001",
                "entities": [{"entity_id": "BAD_1", "name": "Test", "entity_type": "UnknownType"}],
                "relations": [],
            }
        )
    with pytest.raises(ValueError, match="confidence"):
        validate_extraction_payload(
            {
                "chunk_id": "DOC-001#C01",
                "doc_id": "DOC-001",
                "entities": [
                    {"entity_id": "SVC_A", "name": "Svc A", "entity_type": "Service"},
                    {"entity_id": "DS_B", "name": "Store B", "entity_type": "DataStore"},
                ],
                "relations": [{"source_id": "SVC_A", "relation_type": "STORES_IN", "target_id": "DS_B", "confidence": 0.1}],
            }
        )


def test_neo4j5_vector_index_adapter_live_hybrid_retrieval(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    executed: list[tuple[str, dict]] = []

    class _FakeResult:
        def __init__(self, rows: list[dict]) -> None:
            self._rows = rows

        def consume(self) -> None:
            return None

        def __iter__(self):
            return iter(self._rows)

    tx_committed = {"n": 0}

    class _FakeTx:
        def __init__(self, sess) -> None:
            self._sess = sess

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

        def run(self, query: str, **params):
            return self._sess.run(query, **params)

        def commit(self) -> None:
            tx_committed["n"] += 1

    class _FakeSession:
        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

        def begin_transaction(self):
            return _FakeTx(self)

        def run(self, query: str, **params):
            executed.append((query, dict(params)))
            if "SHOW VECTOR INDEXES" in query:
                return _FakeResult([{"options": {"indexConfig": {"vector.dimensions": 384}}}])
            if "COUNT { (:Document) }" in query:
                return _FakeResult([{"documents": 10, "chunks": 10, "entities": 18, "mentions": 27, "relations": 17}])
            if "db.index.vector.queryNodes" in query:
                return _FakeResult(
                    [
                        {
                            "chunk_id": "DOC-001#C01",
                            "doc_id": "DOC-001",
                            "doc_title": "Payments Stream Service",
                            "text": "Payments Stream Service escribe en Delta Fraud Ledger.",
                            "vector_score": 0.89,
                            "mentioned_entities": ["SVC_PAYMENTS", "DS_DELTA_LEDGER"],
                        }
                    ]
                )
            if "RELATED_TO*1.." in query:
                return _FakeResult(
                    [
                        {
                            "source_id": "POL_PCI_DSS",
                            "source_name": "PCI-DSS Tokenization Policy",
                            "source_type": "CompliancePolicy",
                            "relation_type": "OWNED_BY",
                            "target_id": "TEAM_FINSEC",
                            "target_name": "FinSec Governance Team",
                            "target_type": "Team",
                            "confidence": 0.95,
                            "source_chunk_id": "DOC-003#C01",
                            "hop_distance": 3,
                            "evidence_doc_id": "DOC-003",
                            "evidence_doc_title": "Política PCI-DSS y Gobierno",
                            "evidence_text": "PCI-DSS Tokenization Policy pertenece a FinSec Governance Team.",
                        }
                    ]
                )
            return _FakeResult([])

    class _FakeDriver:
        def verify_connectivity(self) -> None:
            return None

        def session(self, database: str = "neo4j"):
            assert database == "neo4j"
            return _FakeSession()

        def close(self) -> None:
            return None

    fake_neo4j = types.ModuleType("neo4j")
    fake_neo4j.GraphDatabase = types.SimpleNamespace(driver=lambda *_a, **_kw: _FakeDriver())  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "neo4j", fake_neo4j)

    cfg_neo = _make_cfg(
        tmp_path / "neo_vec",
        graphrag_mode="neo4j",
        neo4j_user="neo4j",
        neo4j_password="strong_test_password_123",
    )
    rep, _, ans, _ = run_graphrag_pipeline(cfg_neo, max_hops=3)
    assert rep.graphrag_mode == "neo4j"
    assert tx_committed["n"] == 1
    assert any("DROP INDEX chunk_embedding_idx IF EXISTS" in q for q, _ in executed)
    assert any("CREATE VECTOR INDEX chunk_embedding_idx" in q for q, _ in executed)
    assert any("CALL db.awaitIndexes(300)" in q for q, _ in executed)
    assert any("UNWIND $doc_ids" in q and "doc_ids" in p for q, p in executed)
    assert any("db.create.setNodeVectorProperty" in q and "chunks" in p for q, p in executed)
    assert any("UNWIND $triples" in q and "triples" in p for q, p in executed)
    assert any("orphan_entities_removed" in q for q, _ in executed)
    assert any("db.index.vector.queryNodes" in q and "query_embedding" in p for q, p in executed)
    assert any("RELATED_TO*1..3" in q and "seed_entity_ids" in p for q, p in executed)
    assert any("COUNT { (:Document) }" in q for q, _ in executed)
    assert rep.graph_counts["documents"] == 10 and rep.graph_counts["relations"] == 17
    assert ans.status == "ANSWERED"
    assert "FinSec Governance Team" in ans.answer
    assert "DOC-003#C01" in ans.citations


def test_neo4j5_zero_norm_query_guard_and_execute_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from graphrag_neo4j.neo4j_adapter import Neo4jGraphRAGAdapter, _ensure_valid_cosine_vector

    calls: list[str] = []
    ew_count = {"n": 0}

    class _FakeRes:
        def consume(self) -> None:
            return None

        def __iter__(self):
            return iter([])

    class _FakeSess:
        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

        def execute_write(self, fn):
            ew_count["n"] += 1
            return fn(self)

        def run(self, query: str, **_params):
            calls.append(query)
            return _FakeRes()

    class _FakeDrv:
        def verify_connectivity(self) -> None:
            return None

        def session(self, database: str = "neo4j"):
            return _FakeSess()

        def close(self) -> None:
            return None

    fake_neo4j = types.ModuleType("neo4j")
    fake_neo4j.GraphDatabase = types.SimpleNamespace(driver=lambda *_a, **_kw: _FakeDrv())  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "neo4j", fake_neo4j)

    cfg_neo = _make_cfg(tmp_path / "zero", graphrag_mode="neo4j", neo4j_user="neo4j", neo4j_password="strong_password_123")
    adapter = Neo4jGraphRAGAdapter(cfg_neo)
    try:
        emb = LocalHashEmbedder(dim=128)
        # 1. Consulta solo con stopwords/puntuación produce vector nulo -> NO debe invocar queryNodes (evita crash Neo4j 5.26)
        assert emb.embed("¿Qué de la? ...") == [0.0] * 128
        res = adapter.hybrid_retrieve("¿Qué de la? ...", emb)
        assert res.chunks == [] and res.triples == []
        assert not any("db.index.vector.queryNodes" in q for q in calls)

        # 2. Vector degenerado se normaliza a vector unitario válido para setNodeVectorProperty
        unit = _ensure_valid_cosine_vector([0.0] * 128, 128)
        assert len(unit) == 128 and unit[0] == 1.0

        # 3. ingest_batch usa execute_write gestionado y ejecuta poda de entidades huérfanas
        batch = extract_validated_kg(build_enterprise_corpus(include_malicious_samples=False)[:2])
        adapter.ingest_batch(batch, emb)
        assert ew_count["n"] == 1
        assert any("orphan_entities_removed" in q for q in calls)
    finally:
        adapter.close()


def test_max_hops_honored_multichunk_no_title_leak_and_llm_error_handling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import urllib.error
    import urllib.request
    from graphrag_neo4j.corpus import SourceDocument

    # 1. max_hops=1 en memoria NO debe expandirse a 3 saltos (respeta el límite configurado)
    cfg = _make_cfg(tmp_path, max_graph_hops=1)
    _, _, ans_1hop, _ = run_graphrag_pipeline(
        cfg,
        query="¿Qué equipo es dueño de la política que gobierna el almacén donde escribe Payments Stream Service?",
        max_hops=1,
    )
    assert "DOC-003#C01" not in ans_1hop.citations

    # 2. Multi-chunk: el título solo se antepone al chunk 1 y #C100 es válido en el esquema
    validate_extraction_payload({"chunk_id": "DOC-001#C100", "doc_id": "DOC-001", "entities": [], "relations": []})
    multi_doc = SourceDocument(
        doc_id="DOC-050",
        title="Arquitectura Payments Stream Service",
        domain="test",
        author_email="a@enterprise-graphrag.example",
        updated_utc="2026-03-01T00:00:00Z",
        body=(
            "Payments Stream Service almacena datos en Delta Fraud Ledger para auditoría en tiempo real. "
            "Por separado, GDPR Retention Policy es propiedad exclusiva de Privacy DPO Team en auditorías anuales."
        ),
    )
    batch = extract_validated_kg([multi_doc], chunk_size_chars=100)
    assert len(batch.chunks) >= 2
    chunk2_eids = {e.entity_id for e in batch.chunk_entities[batch.chunks[1].chunk_id]}
    assert "SVC_PAYMENTS" not in chunk2_eids

    # 3. LLM_MODE=openai_compatible convierte errores HTTP/red en RuntimeError limpio
    import socket

    def _boom(self, *_a, **_kw):
        raise urllib.error.URLError("connection refused")

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )
    monkeypatch.setattr(urllib.request.OpenerDirector, "open", _boom)
    cfg_llm = _make_cfg(
        tmp_path / "llm",
        llm_mode="openai_compatible",
        llm_endpoint_url="https://api.example.com/v1/chat/completions",
        llm_api_key="test_key_placeholder_12345",
    )
    store = InMemoryGraphRAGStore()
    store.ingest(batch, LocalHashEmbedder(128))
    ret = store.hybrid_retrieve("Payments Stream Service", LocalHashEmbedder(128), max_hops=1)
    with pytest.raises(RuntimeError, match="Error invocando LLM HTTPS"):
        synthesize_grounded_answer(ret, cfg_llm)


def test_cypher_splitter_validator_and_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert split_cypher_statements("// comentario ;\nCREATE INDEX a;\nMATCH (n) RETURN n;") == [
        "CREATE INDEX a",
        "MATCH (n) RETURN n",
    ]

    val = validate_graphrag_artifacts(PROJECT_ROOT)
    assert val.passed, f"Errores en validador GraphRAG: {val.errors}"
    assert len(val.checks_passed) == 10

    monkeypatch.setenv("GRAPHRAG_MODE", "memory")
    monkeypatch.setenv("EXPORT_DIR", str(tmp_path / "exports"))
    monkeypatch.setenv("QUARANTINE_DIR", str(tmp_path / "quarantine"))
    monkeypatch.setenv("AUDIT_DB_PATH", str(tmp_path / "audit.db"))

    assert main(["--validate-graphrag"]) == 0
    capsys.readouterr()

    assert main(["--evaluate", "--json-summary"]) == 0
    out = capsys.readouterr().out
    payload = json.loads(out[out.find("{") :])
    assert payload["evaluation"]["hybrid_graphrag_multihop_pct"] == 100.0
    assert payload["qa_answer"]["faithfulness_pct"] == 100.0

    # --ask sin --evaluate salta el benchmark y --top-k / --max-hops fuera de rango fallan con exit=1
    assert main(["--ask", "¿En qué almacén guarda Payments Stream Service?", "--json-summary"]) == 0
    out_ask = capsys.readouterr().out
    payload_ask = json.loads(out_ask[out_ask.find("{") :])
    assert payload_ask["evaluation"] is None
    assert payload_ask["qa_answer"]["status"] == "ANSWERED"

    assert main(["--ask", "Payments Stream Service", "--top-k", "0"]) == 1
    assert main(["--ask", "Payments Stream Service", "--max-hops", "99"]) == 1


def test_etl_dedup_title_pii_word_boundary_long_chunk_and_stale_reingest() -> None:
    from graphrag_neo4j.corpus import SourceDocument
    from graphrag_neo4j.extractor import chunk_text, match_entities_in_text

    # 1. Oración larga sin punto debe respetar estrictamente max_chars
    long_sent = " ".join(["arquitectura"] * 30)
    parts = chunk_text(long_sent, max_chars=80)
    assert len(parts) >= 4 and all(len(p) <= 80 for p in parts)

    # 2. Límites de palabra evitan falsos positivos de subcadena ('subfinsec' != 'finsec')
    assert match_entities_in_text("Proyecto subfinsec interno sin entidad real") == []

    # 3. ETL: deduplicación por doc_id + redacción PII en título + cuarentena por email/timestamp inválido
    d1 = SourceDocument(
        doc_id="DOC-060",
        title="Runbook contacto sec.ops@enterprise-graphrag.example",
        domain="ops",
        author_email="owner@enterprise-graphrag.example",
        updated_utc="2026-03-01T10:00:00Z",
        body="Payments Stream Service almacena datos en Delta Fraud Ledger.",
    )
    d_bad_email = SourceDocument(
        doc_id="DOC-061",
        title="Sin autor",
        domain="ops",
        author_email="not-an-email",
        updated_utc="2026-03-01T10:00:00Z",
        body="Payments Stream Service almacena datos en Delta Fraud Ledger.",
    )
    d_bad_ts = SourceDocument(
        doc_id="DOC-062",
        title="Fecha mala",
        domain="ops",
        author_email="owner@enterprise-graphrag.example",
        updated_utc="fecha-invalida",
        body="Payments Stream Service almacena datos en Delta Fraud Ledger.",
    )
    batch = extract_validated_kg([d1, d1, d_bad_email, d_bad_ts])
    assert len(batch.chunks) == 1
    assert batch.duplicates_skipped == 1
    assert len(batch.quarantine) == 2
    assert "sec.ops@enterprise-graphrag.example" not in batch.chunks[0].doc_title
    assert "[REDACTED_EMAIL]" in batch.chunks[0].doc_title

    # 4. Re-ingesta de DOC-060 actualizado reemplaza triples obsoletos en memoria (cero relaciones fantasma)
    embedder = LocalHashEmbedder(128)
    store = InMemoryGraphRAGStore()
    store.ingest(batch, embedder)
    assert any(r.target_id == "DS_DELTA_LEDGER" for r in store.relations.values())

    d1_updated = SourceDocument(
        doc_id="DOC-060",
        title="Actualizado",
        domain="ops",
        author_email="owner@enterprise-graphrag.example",
        updated_utc="2026-03-02T10:00:00Z",
        body="Payments Stream Service almacena datos en Snowflake Analytics Warehouse.",
    )
    store.ingest(extract_validated_kg([d1_updated]), embedder)
    assert not any(r.target_id == "DS_DELTA_LEDGER" for r in store.relations.values())
    assert "DS_DELTA_LEDGER" not in store.entities
    assert any(r.target_id == "DS_SNOWFLAKE" for r in store.relations.values())


def test_azure_openai_cloud_header_and_packaged_cypher_resources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import urllib.request
    from importlib import resources as importlib_resources

    # 1. Verificar paridad exacta de recursos Cypher empaquetados en wheel
    for cypher_file in sorted((PROJECT_ROOT / "cypher").glob("*.cypher")):
        pkg_text = importlib_resources.files("graphrag_neo4j.resources").joinpath(cypher_file.name).read_text(
            encoding="utf-8"
        )
        assert cypher_file.read_text(encoding="utf-8") == pkg_text

    # 2. Verificar que Azure OpenAI recibe encabezado `api-key` en lugar de solo Bearer
    import socket

    captured_headers: dict[str, str] = {}

    class _FakeHttpResp:
        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

        def read(self) -> bytes:
            return json.dumps(
                {"choices": [{"message": {"content": "Respuesta anclada [DOC-001#C01]."}}]}
            ).encode("utf-8")

    def _fake_open(self, req, timeout=20):
        captured_headers.update({k.lower(): v for k, v in req.header_items()})
        return _FakeHttpResp()

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )
    monkeypatch.setattr(urllib.request.OpenerDirector, "open", _fake_open)
    cfg_az = _make_cfg(
        tmp_path / "az",
        llm_mode="openai_compatible",
        llm_endpoint_url="https://demo-res.openai.azure.com/openai/deployments/gpt4o/chat/completions?api-version=2024-06-01",
        llm_api_key="azure_test_key_placeholder_12345",
    )
    docs = build_enterprise_corpus(include_malicious_samples=False)[:2]
    store = InMemoryGraphRAGStore()
    emb = LocalHashEmbedder(128)
    store.ingest(extract_validated_kg(docs), emb)
    ret = store.hybrid_retrieve("Payments Stream Service", emb, max_hops=1, role="admin")
    ans = synthesize_grounded_answer(ret, cfg_az)
    assert ans.status == "ANSWERED"
    assert captured_headers.get("api-key") == "azure_test_key_placeholder_12345"
    assert "authorization" not in captured_headers

    # 3. Respuesta LLM sin citas o con cita inventada [DOC-999#C01] debe ser bloqueada como INSUFFICIENT_EVIDENCE
    class _FakeHallucinatedResp(_FakeHttpResp):
        def read(self) -> bytes:
            return json.dumps(
                {"choices": [{"message": {"content": "Respuesta inventada sin soporte [DOC-999#C01]."}}]}
            ).encode("utf-8")

    monkeypatch.setattr(urllib.request.OpenerDirector, "open", lambda self, req, timeout=20: _FakeHallucinatedResp())
    ans_halluc = synthesize_grounded_answer(ret, cfg_az)
    assert ans_halluc.status == "INSUFFICIENT_EVIDENCE"
    assert ans_halluc.citations == []
    assert ans_halluc.faithfulness_pct == 0.0


def test_cosine_unnormalized_accent_dedup_and_multidoc_stress() -> None:
    from graphrag_neo4j.corpus import SourceDocument
    from graphrag_neo4j.embeddings import cosine_similarity

    # Vectores no unitarios deben devolver similitud coseno exacta (no producto punto crudo)
    assert abs(cosine_similarity([0.5, 0.0], [0.5, 0.0]) - 1.0) < 1e-9
    assert abs(cosine_similarity([3.0, 0.0], [4.0, 0.0]) - 1.0) < 1e-9
    assert cosine_similarity([0.0, 0.0], [1.0, 0.0]) == 0.0

    # Duplicado con distinta tilde debe deduplicarse limpiamente
    d1 = SourceDocument(
        doc_id="DOC-701",
        title="Política de retención",
        domain="privacy",
        author_email="dpo@enterprise-graphrag.example",
        updated_utc="2026-03-01T00:00:00Z",
        body="Snowflake Analytics Warehouse está gobernado por GDPR Retention Policy con auditoría trimestral.",
    )
    d2 = SourceDocument(
        doc_id="DOC-702",
        title="Politica de retencion",
        domain="privacy",
        author_email="dpo@enterprise-graphrag.example",
        updated_utc="2026-03-02T00:00:00Z",
        body="Snowflake Analytics Warehouse esta gobernado por GDPR Retention Policy con auditoria trimestral.",
    )
    batch = extract_validated_kg([d1, d2])
    assert len(batch.chunks) == 1
    assert batch.duplicates_skipped == 1

    # Stress multi-documento con caché de embeddings de triples en rank_triples_for_query
    base = build_enterprise_corpus(include_malicious_samples=False)
    docs = [
        SourceDocument(
            doc_id=f"DOC-{rep * 100 + int(d.doc_id.split('-')[1]):04d}",
            title=d.title,
            domain=d.domain,
            author_email=d.author_email,
            updated_utc=d.updated_utc,
            body=f"{d.body} Lote operacional {rep}.",
            classification=d.classification,
        )
        for rep in range(10)
        for d in base
    ]
    store = InMemoryGraphRAGStore()
    emb = LocalHashEmbedder(128)
    store.ingest(extract_validated_kg(docs), emb)
    ret = store.hybrid_retrieve("¿Quién es dueño de la política que gobierna Delta Fraud Ledger?", emb, role="admin")
    assert ret.chunks and ret.triples


def test_evaluator_symmetric_budget_and_scoring_on_partial_evidence(tmp_path: Path) -> None:
    from graphrag_neo4j.evaluator import EvalCase, evaluate_vector_vs_hybrid
    from graphrag_neo4j.graphrag_engine import RetrievalResult, RetrievedChunk

    cfg = _make_cfg(tmp_path, top_k_chunks=4)
    embedder = LocalHashEmbedder(128)
    recorded_top_k: dict[str, list[int]] = {"vector": [], "hybrid": []}

    partial_cases = (
        # Chunk matched, entity missing
        EvalCase(
            case_id="PARTIAL-CHUNK-ONLY",
            query="q_chunk_only",
            query_type="multi_hop",
            expected_entity_id="ENT_TARGET_A",
            expected_chunk_id="DOC-A#C01",
        ),
        # Entity matched, chunk missing
        EvalCase(
            case_id="PARTIAL-ENTITY-ONLY",
            query="q_entity_only",
            query_type="multi_hop",
            expected_entity_id="ENT_TARGET_B",
            expected_chunk_id="DOC-B#C01",
        ),
        # Both chunk and entity matched
        EvalCase(
            case_id="COMPLETE-BOTH",
            query="q_both",
            query_type="multi_hop",
            expected_entity_id="ENT_TARGET_C",
            expected_chunk_id="DOC-C#C01",
        ),
    )

    def _build_identical_result(query: str, strategy: str) -> RetrievalResult:
        if query == "q_chunk_only":
            chunks = [
                RetrievedChunk(
                    chunk_id="DOC-A#C01",
                    doc_id="DOC-A",
                    doc_title="Doc A",
                    text="Evidencia parcial solo chunk.",
                    score=0.9,
                    retrieval_source=strategy,
                    mentioned_entities=["ENT_OTHER"],
                )
            ]
        elif query == "q_entity_only":
            chunks = [
                RetrievedChunk(
                    chunk_id="DOC-OTHER#C01",
                    doc_id="DOC-OTHER",
                    doc_title="Doc Other",
                    text="Evidencia parcial solo entidad.",
                    score=0.85,
                    retrieval_source=strategy,
                    mentioned_entities=["ENT_TARGET_B"],
                )
            ]
        else:
            chunks = [
                RetrievedChunk(
                    chunk_id="DOC-C#C01",
                    doc_id="DOC-C",
                    doc_title="Doc C",
                    text="Evidencia completa chunk y entidad.",
                    score=0.95,
                    retrieval_source=strategy,
                    mentioned_entities=["ENT_TARGET_C"],
                )
            ]
        return RetrievalResult(query=query, strategy=strategy, chunks=chunks, triples=[], seed_entities=[])

    class _SymmetricPartialStore(InMemoryGraphRAGStore):
        def vector_only_retrieve(
            self,
            query: str,
            embedder_arg,
            *,
            top_k: int = 3,
            min_similarity: float = 0.18,
            role: str = "analyst",
        ) -> RetrievalResult:
            recorded_top_k["vector"].append(top_k)
            return _build_identical_result(query, "vector_only")

        def hybrid_retrieve(
            self,
            query: str,
            embedder_arg,
            *,
            top_k: int = 4,
            max_hops: int = 3,
            min_similarity: float = 0.18,
            role: str = "analyst",
        ) -> RetrievalResult:
            recorded_top_k["hybrid"].append(top_k)
            return _build_identical_result(query, "hybrid_graphrag")

    summary = evaluate_vector_vs_hybrid(_SymmetricPartialStore(), embedder, cfg, cases=partial_cases)

    # (a) Identical top_k budget passed to both vector and hybrid retrieval
    assert summary.retrieval_top_k == 4
    assert recorded_top_k["vector"] == [4, 4, 4]
    assert recorded_top_k["hybrid"] == [4, 4, 4]

    # (b) Identical partial evidence yields identical scores across both methods (zero measurement bias)
    assert summary.vector_only_recall_pct == summary.hybrid_graphrag_recall_pct
    assert summary.vector_only_multihop_pct == summary.hybrid_graphrag_multihop_pct
    assert summary.vector_only_chunk_hit_rate == summary.hybrid_graphrag_chunk_hit_rate
    assert summary.vector_only_entity_hit_rate == summary.hybrid_graphrag_entity_hit_rate
    assert summary.vector_only_multihop_coverage_rate == summary.hybrid_graphrag_multihop_coverage_rate

    # (c) Separate chunk_hit_rate, entity_hit_rate, and multihop_coverage_rate are accurate
    assert summary.vector_only_chunk_hit_rate == round(2 / 3, 4)
    assert summary.vector_only_entity_hit_rate == round(2 / 3, 4)
    assert summary.vector_only_multihop_coverage_rate == round(1 / 3, 4)
    assert summary.hybrid_graphrag_chunk_hit_rate == round(2 / 3, 4)
    assert summary.hybrid_graphrag_entity_hit_rate == round(2 / 3, 4)
    assert summary.hybrid_graphrag_multihop_coverage_rate == round(1 / 3, 4)
    assert summary.vector_only_multihop_pct == 33.33
    assert summary.hybrid_graphrag_multihop_pct == 33.33

    # Verify per-case partial hits are scored identically for vector and hybrid
    by_case = {r.case_id: r for r in summary.case_results}
    assert by_case["PARTIAL-CHUNK-ONLY"].vector_only_chunk_hit is True
    assert by_case["PARTIAL-CHUNK-ONLY"].vector_only_entity_hit is False
    assert by_case["PARTIAL-CHUNK-ONLY"].vector_only_hit is False
    assert by_case["PARTIAL-CHUNK-ONLY"].hybrid_graphrag_hit is False

    assert by_case["PARTIAL-ENTITY-ONLY"].vector_only_chunk_hit is False
    assert by_case["PARTIAL-ENTITY-ONLY"].vector_only_entity_hit is True
    assert by_case["PARTIAL-ENTITY-ONLY"].vector_only_hit is False
    assert by_case["PARTIAL-ENTITY-ONLY"].hybrid_graphrag_hit is False

    assert by_case["COMPLETE-BOTH"].vector_only_chunk_hit is True
    assert by_case["COMPLETE-BOTH"].vector_only_entity_hit is True
    assert by_case["COMPLETE-BOTH"].vector_only_hit is True
    assert by_case["COMPLETE-BOTH"].hybrid_graphrag_hit is True


def test_hybrid_retrieve_strictly_enforces_top_k_chunk_budget() -> None:
    docs = build_enterprise_corpus(include_malicious_samples=False)
    batch = extract_validated_kg(docs)
    embedder = LocalHashEmbedder(dim=128)
    store = InMemoryGraphRAGStore()
    store.ingest(batch, embedder)

    query = "¿Qué equipo es dueño de la política que gobierna el almacén donde escribe Payments Stream Service?"
    res_k2 = store.hybrid_retrieve(query, embedder, top_k=2, max_hops=3, role="admin")
    assert len(res_k2.chunks) <= 2
    assert len(res_k2.chunks) == 2

    res_k1 = store.hybrid_retrieve(query, embedder, top_k=1, max_hops=3, role="admin")
    assert len(res_k1.chunks) <= 1
