"""Pruebas de seguridad OWASP (CWE-20, CWE-22, CWE-1236, detección de secretos y fail-closed) para 14-devsecops-iac."""

from __future__ import annotations

from pathlib import Path

import pytest

from devsecops_iac.config import DevSecOpsConfig, PROJECT_ROOT
from devsecops_iac.drift_engine import generate_rollback_plan, run_devsecops_cycle
from devsecops_iac.security import (
    hash_identity,
    rust_acceleration_status,
    safe_subpath,
    sanitize_csv_value,
    sanitize_csv_values_batch,
    scan_for_secrets,
    validate_run_id,
)


@pytest.mark.parametrize(
    "payload",
    [
        "=CMD|' /C calc'!A0",
        "+2+3",
        "@SUM(A1:A2)",
        "  =HYPERLINK(\"http://evil\")",
        "\t-1+1",
        "\n=1+1",
    ],
)
def test_csv_formula_injection_neutralized(payload: str) -> None:
    sanitized = sanitize_csv_value(payload)
    assert isinstance(sanitized, str)
    assert sanitized.startswith("'")


def test_csv_preserves_safe_negative_numbers_and_batch_parity() -> None:
    assert sanitize_csv_value("-42.5") == "-42.5"
    batch = sanitize_csv_values_batch(["ok", "-10.25", "=1+1", "  +cmd"])
    assert batch == ["ok", "-10.25", "'=1+1", "'  +cmd"]
    assert isinstance(rust_acceleration_status()["portfolio_fast_core"], bool)


def test_path_traversal_and_run_id_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="CWE-22"):
        safe_subpath(tmp_path, "..", "etc", "passwd")
    with pytest.raises(ValueError, match="CWE-22"):
        safe_subpath(tmp_path, "sub/../../evil.csv")
    with pytest.raises(ValueError, match="CWE-22"):
        validate_run_id("../evil")
    assert safe_subpath(tmp_path, "report_dev.csv").parent == tmp_path.resolve()


def test_config_rejects_invalid_env_bucket_and_ticket(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="TARGET_ENV"):
        DevSecOpsConfig("production", "local", "valid-bucket-1", "valid-lock-1", "us-east-1", "", tmp_path, tmp_path / "a.db", PROJECT_ROOT)
    with pytest.raises(ValueError, match="TF_STATE_BUCKET"):
        DevSecOpsConfig("dev", "local", "BAD_BUCKET;rm", "valid-lock-1", "us-east-1", "", tmp_path, tmp_path / "a.db", PROJECT_ROOT)
    with pytest.raises(ValueError, match="PROD_APPROVAL_TICKET"):
        DevSecOpsConfig("prod", "local", "valid-bucket-1", "valid-lock-1", "us-east-1", ";DROP TABLE", tmp_path, tmp_path / "a.db", PROJECT_ROOT)


def test_cloud_mode_is_fail_closed(tmp_path: Path) -> None:
    cfg = DevSecOpsConfig(
        target_env="prod",
        execution_mode="cloud",
        tf_state_bucket="enterprise-tfstate-devsecops-14",
        tf_state_lock_table="enterprise-tflock-devsecops-14",
        cloud_region="us-east-1",
        prod_approval_ticket="CHG-202601",
        reports_dir=tmp_path / "reports",
        audit_db_path=tmp_path / "audit.db",
        project_root=PROJECT_ROOT,
    )
    with pytest.raises(RuntimeError, match="EXECUTION_MODE='cloud'"):
        run_devsecops_cycle(cfg, action="apply")


def test_invalid_approval_ticket_rejected_at_runtime(tmp_path: Path) -> None:
    cfg = DevSecOpsConfig(
        target_env="prod",
        execution_mode="local",
        tf_state_bucket="enterprise-tfstate-devsecops-14",
        tf_state_lock_table="enterprise-tflock-devsecops-14",
        cloud_region="us-east-1",
        prod_approval_ticket="",
        reports_dir=tmp_path / "reports",
        audit_db_path=tmp_path / "audit.db",
        project_root=PROJECT_ROOT,
    )
    with pytest.raises(ValueError, match="approval_ticket"):
        run_devsecops_cycle(cfg, action="apply", approval_ticket="INVALID;INJECT")


def test_missing_rollback_snapshot_raises_key_error(tmp_path: Path) -> None:
    cfg = DevSecOpsConfig(
        target_env="dev",
        execution_mode="local",
        tf_state_bucket="enterprise-tfstate-devsecops-14",
        tf_state_lock_table="enterprise-tflock-devsecops-14",
        cloud_region="us-east-1",
        prod_approval_ticket="",
        reports_dir=tmp_path / "reports",
        audit_db_path=tmp_path / "audit.db",
        project_root=PROJECT_ROOT,
    )
    with pytest.raises(KeyError):
        generate_rollback_plan(cfg, "snap-dev-0000000000")


def test_secret_scanner_and_identity_hash() -> None:
    fake_tok = "ghp_" + "A1b2C3d4E5f6G7h8I9j0"
    assert scan_for_secrets(f"token = '{fake_tok}'") == ["line 1"]
    assert scan_for_secrets("token = os.getenv('GITHUB_TOKEN')") == []
    assert hash_identity("  Admin@Enterprise.com ") == hash_identity("admin@enterprise.com")
    assert len(hash_identity("admin@enterprise.com")) == 64
