"""Pruebas de seguridad OWASP Top 10, PII SHA-256, anti-Cypher Injection (CWE-943) y CWE-1236."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from retail_graph.config import RetailGraphConfig
from retail_graph.logger import get_logger
from retail_graph.pipeline import run_retail_graph_pipeline
from retail_graph.security import (
    hash_pii_email,
    redact_pii_for_quarantine,
    safe_subpath,
    sanitize_csv_value,
    validate_cypher_identifier,
)
from retail_graph.validator import validate_graph_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_pii_hashed_and_never_leaked_in_exports_or_quarantine(tmp_path: Path) -> None:
    cfg = RetailGraphConfig(
        graph_mode="memory",
        neo4j_uri="bolt://127.0.0.1:7687",
        neo4j_database="neo4j",
        neo4j_user="neo4j",
        neo4j_password="",
        default_orders_count=200,
        min_jaccard_similarity=0.15,
        top_k_recommendations=5,
        min_copurchase_support=2,
        louvain_resolution=1.0,
        pagerank_damping=0.85,
        export_dir=tmp_path / "exports",
        quarantine_dir=tmp_path / "quarantine",
        audit_db_path=tmp_path / "audit.db",
        max_input_rows=250_000,
        project_root=PROJECT_ROOT,
    )
    _, graph = run_retail_graph_pipeline(cfg, total_orders=300, seed=42)

    # Todos los clientes tienen email_sha256 de 64 caracteres hex (sin correo en claro)
    assert graph.customers
    assert all(len(c.email_sha256) == 64 and "@" not in c.email_sha256 for c in graph.customers.values())
    assert hash_pii_email("SYNTHETIC.USER0001@retail-graph.example") == hash_pii_email("synthetic.user0001@retail-graph.example")

    # Cuarentena y exportaciones no deben contener correos en texto plano ni fórmulas peligrosas sin escape
    quarantine_csv = (cfg.quarantine_dir / "retail_graph_quarantine.csv").read_text(encoding="utf-8")
    assert "@retail-graph.example" not in quarantine_csv
    assert "[REDACTED_EMAIL]" in quarantine_csv

    for exp_file in cfg.export_dir.glob("*.csv"):
        txt = exp_file.read_text(encoding="utf-8")
        assert "@retail-graph.example" not in txt


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("=CMD()", "'=CMD()"),
        ("+SUM(1,2)", "'+SUM(1,2)"),
        ("-1+1", "'-1+1"),
        ('@HYPERLINK("x")', '\'@HYPERLINK("x")'),
        ("\t=1", "'\t=1"),
        ("\r\n+1", "'\r\n+1"),
        ("\u00a0=1", "'\u00a0=1"),
        ("-inf", "'-inf"),
        (" -5.0", "' -5.0"),
        ("-42.50", "-42.50"),
    ],
)
def test_cwe1236_csv_formula_sanitization(raw: str, expected: str) -> None:
    assert sanitize_csv_value(raw) == expected


def test_cwe943_cypher_injection_and_cwe22_path_traversal_guards(tmp_path: Path) -> None:
    for bad_ident in ("Customer; MATCH (n) DETACH DELETE n", "123_bad", "a-b", ""):
        with pytest.raises(ValueError, match="CWE-943"):
            validate_cypher_identifier(bad_ident)
    assert validate_cypher_identifier("SIMILAR_TO") == "SIMILAR_TO"

    with pytest.raises(ValueError, match="CWE-22"):
        safe_subpath(tmp_path, "..", "etc", "passwd")
    assert "user@example.com" not in redact_pii_for_quarantine("bad email user@example.com")


def test_config_validation_fail_fast_neo4j_and_utc_logger(tmp_path: Path) -> None:
    base_kw = dict(
        graph_mode="memory",
        neo4j_uri="bolt://127.0.0.1:7687",
        neo4j_database="neo4j",
        neo4j_user="neo4j",
        neo4j_password="",
        default_orders_count=200,
        min_jaccard_similarity=0.15,
        top_k_recommendations=5,
        min_copurchase_support=2,
        louvain_resolution=1.0,
        pagerank_damping=0.85,
        export_dir=tmp_path / "exports",
        quarantine_dir=tmp_path / "quarantine",
        audit_db_path=tmp_path / "audit.db",
        max_input_rows=250_000,
        project_root=PROJECT_ROOT,
    )
    for bad in (
        {"graph_mode": "invalid"},
        {"neo4j_uri": "http://127.0.0.1:7474"},
        {"neo4j_database": "neo4j; DROP DATABASE"},
        {"min_jaccard_similarity": 0.0},
        {"top_k_recommendations": 0},
        {"pagerank_damping": 1.0},
    ):
        with pytest.raises(ValueError):
            RetailGraphConfig(**{**base_kw, **bad})  # type: ignore[arg-type]

    # Fail-fast en GRAPH_MODE=neo4j sin driver/credenciales (cero fallback silencioso)
    with pytest.raises(RuntimeError, match="GRAPH_MODE='neo4j'"):
        run_retail_graph_pipeline(RetailGraphConfig(**{**base_kw, "graph_mode": "neo4j"}), total_orders=50)  # type: ignore[arg-type]

    # Logger ISO-8601 UTC
    log = get_logger("retail_graph.test_utc")
    fmt = log.handlers[0].formatter
    assert fmt is not None and fmt.converter is time.gmtime and fmt.datefmt == "%Y-%m-%dT%H:%M:%SZ"

    # Validador estático completo
    val = validate_graph_artifacts(PROJECT_ROOT)
    assert val.passed, f"Errores de seguridad/arquitectura: {val.errors}"
    assert len(val.checks_passed) == 10


def test_governance_anti_leakage_formula_prefix_cli_validation_and_immutable_audit(tmp_path: Path) -> None:
    import sqlite3
    from contextlib import closing
    from retail_graph.graph_engine import validate_and_clean_order_lines

    # 1. Redacción completa en cuarentena (PAN Luhn, teléfonos, emails y tokens/secretos)
    test_pan = "-".join(["4111", "1111", "1111", "1111"])
    fake_tok = "Bearer " + "abc1234567890xyzTOKEN"
    red = redact_pii_for_quarantine(f"mail=a@example.com tel=+54 11 5555-1234 card={test_pan} tok={fake_tok}")
    assert "a@example.com" not in red and "5555-1234" not in red and test_pan not in red and "xyzTOKEN" not in red
    assert "[REDACTED_EMAIL]" in red and "[REDACTED_PHONE]" in red and "[REDACTED_PAN]" in red and "[REDACTED_SECRET]" in red

    # 2. product_name con prefijo de fórmula (+SUM / -1+1) bloqueado en ETL hacia cuarentena
    bad_formula_row = {
        "order_id": "ORD-9991",
        "customer_id": "CUST-0001",
        "customer_email": "u@retail-graph.example",
        "segment": "vip",
        "store_id": "STR-01",
        "channel": "ecommerce",
        "country": "AR",
        "product_id": "PRD-101",
        "product_name": "+SUM(1,2)",
        "category": "Coffee",
        "quantity": 1,
        "unit_price_usd": 10.0,
        "currency": "USD",
        "order_ts": "2025-04-01T10:00:00Z",
    }
    etl = validate_and_clean_order_lines([bad_formula_row, bad_formula_row])
    assert len(etl.valid_lines) == 0
    assert len(etl.quarantine) == 2

    # 3. --recommend con intento Cypher Injection bloqueado + bitácora SQLite inmutable + cuarentena deduplicada
    cfg = RetailGraphConfig(
        graph_mode="memory",
        neo4j_uri="bolt://127.0.0.1:7687",
        neo4j_database="neo4j",
        neo4j_user="neo4j",
        neo4j_password="",
        default_orders_count=100,
        min_jaccard_similarity=0.15,
        top_k_recommendations=5,
        min_copurchase_support=2,
        louvain_resolution=1.0,
        pagerank_damping=0.85,
        export_dir=tmp_path / "exports",
        quarantine_dir=tmp_path / "quarantine",
        audit_db_path=tmp_path / "audit.db",
        max_input_rows=250_000,
        project_root=PROJECT_ROOT,
    )
    with pytest.raises(ValueError, match="CWE-943"):
        run_retail_graph_pipeline(cfg, total_orders=50, recommend_customer="CUST-1' RETURN 1//")

    run_retail_graph_pipeline(cfg, raw_rows=[bad_formula_row, bad_formula_row])
    q_lines = (cfg.quarantine_dir / "retail_graph_quarantine.csv").read_text(encoding="utf-8").strip().splitlines()
    assert len(q_lines) == 2  # Header + 1 fila deduplicada (no 2 repetidas)

    with closing(sqlite3.connect(cfg.audit_db_path)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="inmutable"):
            conn.execute("DELETE FROM graph_pipeline_runs")
        with pytest.raises(sqlite3.IntegrityError, match="inmutable"):
            conn.execute("UPDATE graph_pipeline_runs SET valid_lines = 999")
