"""Pruebas de seguridad OWASP/PCI/GDPR (RBAC Deny-by-Default, Luhn anti-PAN, CWE-22, CWE-1236, fail-closed)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from enterprise_platform.config import PROJECT_ROOT, PlatformConfig
from enterprise_platform.ingestion import ingest_and_clean
from enterprise_platform.pipeline import run_enterprise_platform
from enterprise_platform.security import (
    authorize_action,
    contains_pan_card,
    hash_pii,
    mask_email,
    rust_acceleration_status,
    safe_subpath,
    sanitize_csv_value,
    sanitize_csv_values_batch,
    scan_for_secrets,
    validate_run_id,
)


def test_rbac_deny_by_default() -> None:
    authorize_action("analyst", "read_gold")
    authorize_action("admin", "read_unmasked_pii")
    with pytest.raises(PermissionError, match="Deny-by-Default"):
        authorize_action("analyst", "read_unmasked_pii")
    with pytest.raises(PermissionError, match="Deny-by-Default"):
        authorize_action("analyst", "run_pipeline")
    with pytest.raises(PermissionError, match="Deny-by-Default"):
        authorize_action("guest", "read_gold")


def test_luhn_anti_pan_blocks_credit_card_in_ingestion() -> None:
    # Número de prueba Visa válido por Luhn (estándar RFC/Stripe de pruebas, no real)
    test_pan = "4242" + "-4242-" + "4242-4242"
    assert contains_pan_card(f"Pago tarjeta {test_pan}") is True
    assert contains_pan_card("Order reference 1234567890") is False

    now = datetime(2026, 5, 10, 12, 0, 0, tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rec = {
        "event_id": "evt-pan-1",
        "order_id": "ORD-PAN-1",
        "event_timestamp": now,
        "region": "NA",
        "currency": "USD",
        "channel": "web",
        "status": "COMPLETED",
        "quantity": 1,
        "unit_price": "50.00",
        "discount_amount": "0.00",
        "customer_email": "victim@example.com",
        "notes": f"card {test_pan}",
        "ingestion_source": "batch",
    }
    res = ingest_and_clean([rec], [])
    assert res.silver_events == []
    assert len(res.dlq_records) == 1
    assert res.dlq_records[0].reason == "pci_pan_detected_in_payload"


@pytest.mark.parametrize(
    "payload",
    [
        "=CMD|' /C calc'!A0",
        "+1+1",
        "@SUM(A1:A5)",
        "  =HYPERLINK(\"http://evil\")",
        "\t-2+3",
    ],
)
def test_csv_formula_injection_neutralized(payload: str) -> None:
    sanitized = sanitize_csv_value(payload)
    assert isinstance(sanitized, str)
    assert sanitized.startswith("'")


def test_csv_negative_number_preserved_and_batch_parity() -> None:
    assert sanitize_csv_value("-99.95") == "-99.95"
    assert sanitize_csv_values_batch(["ok", "-5.0", "=1+1", " +bad"]) == ["ok", "-5.0", "'=1+1", "' +bad"]
    assert isinstance(rust_acceleration_status()["portfolio_fast_core"], bool)


def test_path_traversal_and_run_id_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="CWE-22"):
        safe_subpath(tmp_path, "..", "secret.csv")
    with pytest.raises(ValueError, match="CWE-22"):
        validate_run_id("../evil")
    assert safe_subpath(tmp_path, "gold", "kpis.parquet").is_relative_to(tmp_path.resolve())


def test_config_validation_and_fail_closed_cloud_mode(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="DEFAULT_SERVING_ROLE"):
        PlatformConfig("dev", "local", "superadmin", tmp_path, tmp_path / "a.db", tmp_path, "valid-bucket-15", "us-east-1", 0.05, 300, PROJECT_ROOT)
    with pytest.raises(ValueError, match="CLOUD_BUCKET"):
        PlatformConfig("dev", "local", "analyst", tmp_path, tmp_path / "a.db", tmp_path, "BAD_BUCKET!", "us-east-1", 0.05, 300, PROJECT_ROOT)

    cloud_cfg = PlatformConfig("prod", "cloud", "analyst", tmp_path, tmp_path / "a.db", tmp_path, "enterprise-platform-lakehouse-15", "us-east-1", 0.05, 300, PROJECT_ROOT)
    with pytest.raises(RuntimeError, match="EXECUTION_MODE='cloud'"):
        run_enterprise_platform(cloud_cfg)


def test_pii_masking_and_secret_scanner() -> None:
    assert mask_email("alice.smith@enterprise.com") == "al***@enterprise.com"
    assert hash_pii("  Alice@Enterprise.com ") == hash_pii("alice@enterprise.com")
    fake_secret = "AKIA" + "9876543210FEDCBA"
    assert scan_for_secrets(f"key = '{fake_secret}'") == ["line 1"]
    assert scan_for_secrets("password: '{{ env_var(\"POSTGRES_PASSWORD\") }}'") == []
