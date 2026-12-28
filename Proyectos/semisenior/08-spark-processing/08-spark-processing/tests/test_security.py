"""Suite red-team OWASP (A01-A05) para 08-spark-processing."""

from __future__ import annotations

from pathlib import Path

import pytest

from spark_processing.config import CloudSparkConfig
from spark_processing.security import (
    check_file_size,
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
        "order_year=2025",
    ],
)
def test_owasp_a01_safe_subpath_blocks_traversal_and_raw_equals(
    tmp_path: Path, bad_segment: str
) -> None:
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, bad_segment)


def test_owasp_a01_safe_subpath_allows_hive_only_when_explicit_and_blocks_run_id_traversal(
    tmp_path: Path,
) -> None:
    hive = safe_subpath(tmp_path, "orders_analytics", "order_year=2025", allow_hive=True)
    assert hive.is_relative_to(tmp_path.resolve())
    with pytest.raises(ValueError):
        validate_run_id("../../evil")
    assert validate_run_id("run_2025-01") == "run_2025-01"


def test_owasp_a03_csv_formula_injection_unicode_and_cloud_identifiers() -> None:
    assert sanitize_csv_value("=CMD|' /C calc'!A0") == "'=CMD|' /C calc'!A0"
    assert sanitize_csv_value("  +SUM(A1:A5)") == "'  +SUM(A1:A5)"
    assert sanitize_csv_value("\n=CMD()") == "'\n=CMD()"
    assert sanitize_csv_value("\u00a0+SUM(1,2)") == "'\u00a0+SUM(1,2)"
    assert sanitize_csv_value("-inf") == "'-inf"
    assert sanitize_csv_value("  -2") == "'  -2"
    assert sanitize_csv_value("-5") == "-5"
    assert sanitize_csv_value("Normal Note") == "Normal Note"

    with pytest.raises(ValueError, match="S3_DATA_BUCKET"):
        CloudSparkConfig(s3_data_bucket="BAD_BUCKET; rm -rf /")
    with pytest.raises(ValueError, match="AWS_REGION"):
        CloudSparkConfig(aws_region="us-east-1; whoami")


def test_owasp_a04_rejects_oversized_input_file(tmp_path: Path) -> None:
    huge = tmp_path / "huge.csv"
    huge.write_bytes(b"a" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="MAX_INPUT_FILE_MB"):
        check_file_size(huge, max_mb=1)


def test_owasp_a05_containerfiles_use_non_root_user() -> None:
    for name in ("Containerfile", "Containerfile.spark"):
        content = (PROJECT_ROOT / name).read_text(encoding="utf-8")
        assert "USER appuser" in content
        assert "docker.io/library/python:" in content


def test_exact_duplicate_csv_headers_rejected_in_spark_local_engine(tmp_path: Path) -> None:
    from spark_processing.local_engine import _clean_orders_csv

    dup = tmp_path / "dup_orders.csv"
    dup.write_text("order_id,order_id,quantity\n1,2,3\n", encoding="utf-8")
    with pytest.raises(ValueError, match="duplicadas"):
        _clean_orders_csv(dup, max_mb=10)
