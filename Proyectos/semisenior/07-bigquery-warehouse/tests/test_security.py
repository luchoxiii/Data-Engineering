"""Suite de pruebas de seguridad OWASP (A01-A05) para 07-bigquery-warehouse."""

from __future__ import annotations

from pathlib import Path

import pytest

from bq_warehouse.config import BigQueryConfig
from bq_warehouse.sanitize import (
    check_file_size,
    hash_pii_email,
    mask_email_for_quarantine,
    safe_subpath,
    sanitize_csv_value,
    validate_run_id,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    "bad_segment",
    [
        "../etc",
        "../../secret",
        "dir/nested",
        "orders; DROP TABLE x",
        "UPPER_CASE",
    ],
)
def test_owasp_a01_blocks_path_traversal_segments(tmp_path: Path, bad_segment: str) -> None:
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, bad_segment)


def test_owasp_a01_quarantine_blocks_run_id_traversal() -> None:
    with pytest.raises(ValueError):
        validate_run_id("../../evil")
    assert validate_run_id("run-2025_01") == "run-2025_01"


def test_owasp_a02_pii_email_hashed_and_masked() -> None:
    digest = hash_pii_email("  ANA.Martinez@example.com ")
    assert len(digest) == 64
    assert digest == hash_pii_email("ana.martinez@example.com")
    assert "@" not in digest
    masked = mask_email_for_quarantine("ana.martinez@example.com")
    assert masked == "an***@example.com"


def test_owasp_a01_safe_subpath_blocks_equals_unless_allow_hive(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, "order_year=2025")
    hive_path = safe_subpath(tmp_path, "fct_orders", "order_year=2025", allow_hive=True)
    assert hive_path.is_relative_to(tmp_path.resolve())


def test_owasp_a03_csv_formula_injection_and_bigquery_identifiers() -> None:
    assert sanitize_csv_value("=CMD|' /C calc'!A0") == "'=CMD|' /C calc'!A0"
    assert sanitize_csv_value("  +SUM(A1:A5)") == "'  +SUM(A1:A5)"
    assert sanitize_csv_value("  -1+1") == "'  -1+1"
    assert sanitize_csv_value("\n=CMD()") == "'\n=CMD()"
    assert sanitize_csv_value("\u00a0+SUM(1,2)") == "'\u00a0+SUM(1,2)"
    assert sanitize_csv_value("-inf") == "'-inf"
    assert sanitize_csv_value("  -2") == "'  -2"
    assert sanitize_csv_value("-2") == "-2"
    assert sanitize_csv_value("@HYPERLINK(\"http://evil\")") == "'@HYPERLINK(\"http://evil\")"
    assert sanitize_csv_value("Normal Text") == "Normal Text"

    with pytest.raises(ValueError):
        BigQueryConfig(project_id="bad_project; DROP TABLE x")
    with pytest.raises(ValueError):
        BigQueryConfig(marts_dataset="marts; --")


def test_owasp_a04_rejects_oversized_input_csv(tmp_path: Path) -> None:
    big = tmp_path / "oversized.csv"
    big.write_bytes(b"a" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="MAX_INPUT_FILE_MB"):
        check_file_size(big, max_mb=1)


def test_owasp_a05_containerfile_uses_non_root_user() -> None:
    content = (PROJECT_ROOT / "Containerfile").read_text(encoding="utf-8")
    assert "USER appuser" in content
    assert "docker.io/library/python:" in content


def test_exact_duplicate_csv_headers_rejected_in_local_engine(tmp_path: Path) -> None:
    from bq_warehouse.local_engine import _read_csv_checked

    dup = tmp_path / "dup.csv"
    dup.write_text("order_id,order_id,amount\n1,2,10\n", encoding="utf-8")
    with pytest.raises(ValueError, match="duplicadas"):
        _read_csv_checked(dup)
