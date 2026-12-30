"""Pipeline demostrativo del Lakehouse Empresarial Multi-Cloud (AWS S3 + Azure ADLS + GCP GCS)."""

from __future__ import annotations

import argparse
import csv
import dataclasses
import hashlib
import json
import math
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Mapping

import pyarrow as pa

from .catalog import CatalogSummary, FederatedCatalog
from .config import MultiCloudConfig, load_config
from .finops import estimate_multicloud_tco
from .logger import get_logger
from .security import (
    hash_pii_emails_batch,
    is_null_sentinel,
    mask_email_for_quarantine,
    parse_utc_timestamp,
    rust_acceleration_status,
    safe_subpath,
    sanitize_csv_values_batch,
    validate_email,
    validate_iso_date,
)
from .storage import CloudSourceObject, discover_multicloud_sources, publish_lakehouse_layer_to_clouds
from .table_formats import evaluate_delta_vs_iceberg, write_open_table
from .validator import validate_multicloud_artifacts

logger = get_logger(__name__)

REQUIRED_COLUMNS: tuple[str, ...] = (
    "order_id",
    "order_date",
    "customer_id",
    "customer_email",
    "region",
    "category",
    "quantity",
    "unit_price",
    "discount_pct",
    "currency",
    "status",
    "updated_at",
    "notes",
)
VALID_REGIONS = frozenset({"NORTH_AMERICA", "EUROPE", "LATAM", "APAC"})
VALID_CATEGORIES = frozenset({"cloud_hardware", "analytics_license", "security_suite", "data_governance"})
VALID_CURRENCIES = frozenset({"USD", "EUR"})
VALID_STATUSES = frozenset({"completed", "cancelled"})
FX_TO_USD: dict[str, float] = {"USD": 1.0, "EUR": 1.08}
DATED_FX_TO_USD: dict[tuple[str, str], float] = {
    ("USD", "2025-01-01"): 1.0,
    ("EUR", "2025-01-01"): 1.08,
}
MAX_QUANTITY = 100_000
MAX_UNIT_PRICE = 1_000_000.0
MAX_NOTES_LEN = 500


def resolve_fx_rate(
    currency: str,
    order_date: str,
    fx_rates: Mapping[Any, float] | None = None,
    *,
    missing_rate_policy: str = "raise",
    allow_static_fallback: bool = False,
) -> float:
    """Resuelve tasa FX a USD parametrizada por (moneda, fecha), validando finitud > 0 y política explícita ante períodos sin tasa."""
    if missing_rate_policy not in {"raise", "default_fallback"}:
        raise ValueError(f"missing_rate_policy inválida: '{missing_rate_policy}'. Use 'raise' o 'default_fallback'.")
    cur = currency.strip().upper()
    if cur == "USD":
        return 1.0

    def _validate_rate(raw_rate: float) -> float:
        rate = float(raw_rate)
        if not math.isfinite(rate) or rate <= 0.0:
            raise ValueError(f"Tasa FX inválida para '{cur}' ({order_date}): debe ser finita y > 0, recibida {raw_rate!r}.")
        return rate

    table: Mapping[Any, float] = fx_rates if fx_rates is not None else DATED_FX_TO_USD
    if (cur, order_date) in table:
        return _validate_rate(table[(cur, order_date)])
    dated_candidates = [
        (str(key[1]), float(rate))
        for key, rate in table.items()
        if isinstance(key, tuple) and len(key) == 2 and str(key[0]).upper() == cur and str(key[1]) <= order_date
    ]
    if dated_candidates:
        dated_candidates.sort(key=lambda item: item[0])
        return _validate_rate(dated_candidates[-1][1])
    if cur in table:
        return _validate_rate(table[cur])
    if allow_static_fallback or missing_rate_policy == "default_fallback":
        if cur in FX_TO_USD:
            return _validate_rate(FX_TO_USD[cur])
    raise ValueError(
        f"No existe tasa FX vigente para currency='{cur}' en o antes de '{order_date}' en la tabla provista."
    )


BRONZE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("cloud_origin", pa.string(), nullable=False),
        pa.field("source_uri", pa.string(), nullable=False),
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("order_date", pa.string(), nullable=False),
        pa.field("customer_id", pa.string(), nullable=False),
        pa.field("customer_email_masked", pa.string(), nullable=False),
        pa.field("customer_email_sha", pa.string(), nullable=False),
        pa.field("region", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("raw_currency", pa.string(), nullable=False),
        pa.field("raw_quantity", pa.string(), nullable=False),
        pa.field("raw_unit_price", pa.string(), nullable=False),
        pa.field("raw_discount_pct", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("updated_at", pa.string(), nullable=False),
        pa.field("notes", pa.string(), nullable=False),
    ]
)

SILVER_ARROW_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("order_date", pa.string(), nullable=False),
        pa.field("customer_id", pa.string(), nullable=False),
        pa.field("customer_email_sha", pa.string(), nullable=False),
        pa.field("cloud_origin", pa.string(), nullable=False),
        pa.field("region", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("quantity", pa.int64(), nullable=False),
        pa.field("unit_price", pa.float64(), nullable=False),
        pa.field("discount_pct", pa.float64(), nullable=False),
        pa.field("net_amount_usd", pa.float64(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("updated_at_utc", pa.string(), nullable=False),
    ]
)

GOLD_ARROW_SCHEMA = pa.schema(
    [
        pa.field("cloud_origin", pa.string(), nullable=False),
        pa.field("region", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("completed_orders", pa.int64(), nullable=False),
        pa.field("cancelled_orders", pa.int64(), nullable=False),
        pa.field("total_units", pa.int64(), nullable=False),
        pa.field("net_revenue_usd", pa.float64(), nullable=False),
    ]
)


@dataclass(frozen=True)
class MultiCloudRunReport:
    execution_mode: str
    table_format_mode: str
    actor_role: str
    clouds_ingested: list[str]
    rows_raw_total: int
    rows_silver_unique: int
    rows_quarantined: int
    duplicates_resolved: int
    gold_rows: int
    bronze_version: int
    silver_version: int
    gold_version: int
    idempotent_noop: bool
    duration_ms: float
    catalog: CatalogSummary
    cloud_row_breakdown: dict[str, int] = field(default_factory=dict)
    fx_rates_applied: dict[str, float] = field(default_factory=dict)
    rust_acceleration: dict[str, bool] = field(default_factory=rust_acceleration_status)


def _read_source_records(src: CloudSourceObject) -> list[dict[str, str]]:
    if src.file_format == "csv":
        with src.local_path.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.reader(fh)
            raw_headers = next(reader, None)
            if not raw_headers:
                raise ValueError(f"CSV vacío sin encabezados: {src.local_path.name}")
            headers = [h.strip().lower() for h in raw_headers]
            seen: set[str] = set()
            dups = sorted({h for h in headers if h in seen or seen.add(h)})
            if dups:
                raise ValueError(f"Encabezados CSV duplicados en '{src.local_path.name}': {dups}")
            missing = [c for c in REQUIRED_COLUMNS if c not in headers]
            if missing:
                raise ValueError(f"Columnas faltantes en '{src.local_path.name}': {missing}")
            out: list[dict[str, str]] = []
            for row_idx, vals in enumerate(reader, start=2):
                if not vals or all(v.strip() == "" for v in vals):
                    continue
                if len(vals) > len(headers):
                    raise ValueError(
                        f"Fila {row_idx} en '{src.local_path.name}' contiene columnas extra ({len(vals)} > {len(headers)})."
                    )
                rec = {col: (vals[i] if i < len(vals) else "") for i, col in enumerate(headers)}
                rec["cloud_origin"] = src.cloud_zone
                rec["source_uri"] = src.logical_uri
                out.append(rec)
            return out

    # JSON array o JSONL (rechaza claves duplicadas tras normalizar)
    def _no_dup_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for k, v in pairs:
            nk = str(k).strip().lower()
            if nk in result:
                raise ValueError(f"Claves JSON duplicadas tras normalizar en '{src.local_path.name}': '{nk}'")
            result[nk] = v
        return result

    raw_text = src.local_path.read_text(encoding="utf-8-sig").strip()
    if not raw_text:
        return []
    try:
        if raw_text.startswith("["):
            parsed_items = json.loads(raw_text, object_pairs_hook=_no_dup_pairs)
            if not isinstance(parsed_items, list):
                raise ValueError(f"JSON raíz inválido en {src.local_path.name}")
        else:
            parsed_items = [
                json.loads(ln, object_pairs_hook=_no_dup_pairs)
                for ln in raw_text.splitlines()
                if ln.strip()
            ]
    except (json.JSONDecodeError, RecursionError) as exc:
        raise ValueError(f"JSON inválido o demasiado profundo (CWE-674) en '{src.local_path.name}': {type(exc).__name__}") from exc

    out = []
    for idx, obj in enumerate(parsed_items, 1):
        if not isinstance(obj, dict):
            raise ValueError(f"Registro JSON inválido en {src.local_path.name}:{idx}")
        norm = {k: ("" if v is None else str(v)) for k, v in obj.items()}
        missing = [c for c in REQUIRED_COLUMNS if c not in norm]
        if missing:
            raise ValueError(f"Campos faltantes en {src.local_path.name}:{idx}: {missing}")
        norm["cloud_origin"] = src.cloud_zone
        norm["source_uri"] = src.logical_uri
        out.append(norm)
    return out


def _export_quarantine(rows: list[dict[str, str]], quarantine_dir: Path) -> Path | None:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = safe_subpath(quarantine_dir, "quarantine_multicloud.csv")
    if not rows:
        if out_path.exists():
            out_path.unlink()
        return None

    fieldnames = ["cloud_origin", "source_uri", *REQUIRED_COLUMNS, "rejection_reason"]
    seen: set[tuple[str, ...]] = set()
    unique_rows: list[dict[str, str]] = []
    for r in rows:
        masked = dict(r)
        masked["customer_email"] = mask_email_for_quarantine(r.get("customer_email", ""))
        sig = tuple(str(masked.get(k, "")) for k in fieldnames)
        if sig not in seen:
            seen.add(sig)
            unique_rows.append(masked)

    safe_cols: dict[str, list[str]] = {}
    for col in fieldnames:
        safe_cols[col] = sanitize_csv_values_batch([str(r.get(col, "")) for r in unique_rows])

    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(fieldnames)
        writer.writerows(zip(*(safe_cols[col] for col in fieldnames)))
    return out_path


def _build_silver_candidate(
    *,
    order_id: str,
    order_date: str,
    customer_id: str,
    customer_email_sha: str,
    cloud_origin: str,
    region: str,
    category: str,
    currency: str,
    quantity: int,
    unit_price: float,
    discount_pct: float,
    net_amount_usd: float,
    status: str,
    updated_at_utc: str,
) -> dict[str, Any]:
    """Construye la representación canónica única de Silver compartida entre la ruta en vivo y la reconstrucción."""
    return {
        "order_id": order_id,
        "order_date": order_date,
        "customer_id": customer_id,
        "customer_email_sha": customer_email_sha,
        "cloud_origin": cloud_origin,
        "region": region,
        "category": category,
        "currency": currency,
        "quantity": quantity,
        "unit_price": round(unit_price, 2),
        "discount_pct": round(discount_pct, 2),
        "net_amount_usd": net_amount_usd,
        "status": status,
        "updated_at_utc": updated_at_utc,
    }


def _canonical_tie_hash(candidate: dict[str, Any]) -> str:
    """Calcula el hash determinístico sobre la representación canónica exacta de Silver (mismos campos en vivo y rebuild)."""
    canonical_fields = (
        "order_id",
        "order_date",
        "customer_id",
        "customer_email_sha",
        "cloud_origin",
        "region",
        "category",
        "currency",
        "quantity",
        "unit_price",
        "discount_pct",
        "net_amount_usd",
        "status",
        "updated_at_utc",
    )
    payload = {k: candidate[k] for k in canonical_fields}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def _compute_monetary_dec(
    raw_unit_price: str,
    raw_discount_pct: str,
    qty_val: int,
    fx_rate: float,
) -> tuple[float, float, float]:
    """Cuantiza unit_price y discount_pct en Decimal (ROUND_HALF_UP) ANTES de calcular totales para consistencia contable."""
    try:
        unit_raw = Decimal(raw_unit_price.strip())
    except InvalidOperation as exc:
        raise ValueError("invalid_unit_price") from exc
    if not unit_raw.is_finite() or unit_raw <= Decimal("0") or unit_raw > Decimal(str(MAX_UNIT_PRICE)):
        raise ValueError("invalid_unit_price")
    unit_q = unit_raw.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if unit_q <= Decimal("0.00"):
        raise ValueError("invalid_unit_price")

    raw_d = raw_discount_pct.strip()
    try:
        disc_raw = Decimal("0.00") if raw_d == "" else Decimal(raw_d)
    except InvalidOperation as exc:
        raise ValueError("invalid_discount_pct") from exc
    if not disc_raw.is_finite() or disc_raw < Decimal("0") or disc_raw > Decimal("100"):
        raise ValueError("invalid_discount_pct")
    disc_q = disc_raw.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    fx_dec = Decimal(str(fx_rate))
    gross_orig = (unit_q * Decimal(qty_val)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    net_orig = (gross_orig * (Decimal("100") - disc_q) / Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    net_usd = (net_orig * fx_dec).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return float(unit_q), float(disc_q), float(net_usd)


def reconstruct_silver_from_bronze(
    bronze_table: pa.Table,
    fx_rates: Mapping[Any, float] | None = None,
    *,
    missing_rate_policy: str = "raise",
    allow_static_fallback: bool = False,
) -> list[dict[str, Any]]:
    """Reconstruye los registros Silver válidos desde Bronze usando la misma función canónica de desempate que el pipeline en vivo."""
    rows = bronze_table.to_pylist()
    best_by_order: dict[str, tuple[datetime, str, str, dict[str, Any]]] = {}
    for row in rows:
        raw_oid = str(row.get("order_id", "")).strip()
        oid = raw_oid.upper()
        odate = str(row.get("order_date", "")).strip()
        raw_cid = str(row.get("customer_id", "")).strip()
        cid = raw_cid.upper()
        email_sha = str(row.get("customer_email_sha", "")).strip()
        region = str(row.get("region", "")).strip().upper()
        category = str(row.get("category", "")).strip().lower()
        currency = str(row.get("raw_currency", "")).strip().upper()
        status = str(row.get("status", "")).strip().lower()
        notes = str(row.get("notes", ""))

        if (
            is_null_sentinel(raw_oid)
            or len(oid) > 64
            or is_null_sentinel(raw_cid)
            or len(cid) > 64
            or len(email_sha) != 64
            or region not in VALID_REGIONS
            or category not in VALID_CATEGORIES
            or currency not in VALID_CURRENCIES
            or status not in VALID_STATUSES
            or len(notes) > MAX_NOTES_LEN
        ):
            continue
        try:
            validate_iso_date(odate)
            parsed_ts = parse_utc_timestamp(str(row.get("updated_at", "")))
            qf = float(str(row.get("raw_quantity", "")).strip())
        except ValueError:
            continue
        if not math.isfinite(qf) or qf <= 0 or qf > MAX_QUANTITY or qf % 1 != 0:
            continue
        qty_val = int(qf)
        try:
            fx = resolve_fx_rate(
                currency,
                odate,
                fx_rates,
                missing_rate_policy=missing_rate_policy,
                allow_static_fallback=allow_static_fallback,
            )
            unit_price_f, disc_pct_f, net_usd_f = _compute_monetary_dec(
                str(row.get("raw_unit_price", "")),
                str(row.get("raw_discount_pct", "")),
                qty_val,
                fx,
            )
        except ValueError as exc:
            if "Tasa FX inválida" in str(exc):
                raise
            continue
        if not math.isfinite(net_usd_f):
            continue
        cand = _build_silver_candidate(
            order_id=oid,
            order_date=odate,
            customer_id=cid,
            customer_email_sha=email_sha,
            cloud_origin=str(row["cloud_origin"]),
            region=region,
            category=category,
            currency=currency,
            quantity=qty_val,
            unit_price=unit_price_f,
            discount_pct=disc_pct_f,
            net_amount_usd=net_usd_f,
            status=status,
            updated_at_utc=parsed_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        tie_sha = _canonical_tie_hash(cand)
        key = (parsed_ts, cand["cloud_origin"], tie_sha)
        prev = best_by_order.get(oid)
        if prev is None or key > prev[:3]:
            best_by_order[oid] = (parsed_ts, cand["cloud_origin"], tie_sha, cand)
    return [best_by_order[k][3] for k in sorted(best_by_order.keys())]


def run_multicloud_lakehouse(
    config: MultiCloudConfig,
    actor_role: str | None = None,
    fx_rates: Mapping[Any, float] | None = None,
    *,
    missing_rate_policy: str = "raise",
    allow_static_fallback: bool = False,
) -> MultiCloudRunReport:
    """Ejecuta el flujo Medallion Multi-Cloud completo (AWS S3 + Azure ADLS + GCP GCS -> Delta + Iceberg v2)."""
    t0 = time.perf_counter()
    role = (actor_role or config.default_role).strip().lower()
    catalog = FederatedCatalog(config.catalog_db_path, config.catalog_name)

    # RBAC preventivo antes de leer/escribir capas del Lakehouse (OWASP A01)
    catalog.authorize(role, "bronze", "write")
    catalog.authorize(role, "silver", "write")
    catalog.authorize(role, "gold", "write")

    sources = discover_multicloud_sources(config)
    all_raw: list[dict[str, str]] = []
    cloud_counts: dict[str, int] = defaultdict(int)
    for src in sources:
        recs = _read_source_records(src)
        all_raw.extend(recs)
        cloud_counts[src.cloud_zone] += len(recs)

    # 1. Capa BRONZE (contrato completo reconstruible hacia Silver, sin PII en claro: email enmascarado + hash SHA-256)
    sorted_raw = sorted(
        all_raw,
        key=lambda x: (
            x["cloud_origin"],
            x.get("order_id", ""),
            x.get("updated_at", ""),
            x.get("unit_price", ""),
            x.get("quantity", ""),
        ),
    )
    bronze_email_shas = hash_pii_emails_batch([r.get("customer_email", "") for r in sorted_raw]) if sorted_raw else []
    bronze_rows = [
        {
            "cloud_origin": r["cloud_origin"],
            "source_uri": r["source_uri"],
            "order_id": r.get("order_id", ""),
            "order_date": r.get("order_date", ""),
            "customer_id": r.get("customer_id", ""),
            "customer_email_masked": mask_email_for_quarantine(r.get("customer_email", "")),
            "customer_email_sha": email_sha if validate_email(r.get("customer_email", "").strip()) else "",
            "region": r.get("region", ""),
            "category": r.get("category", ""),
            "raw_currency": r.get("currency", ""),
            "raw_quantity": r.get("quantity", ""),
            "raw_unit_price": r.get("unit_price", ""),
            "raw_discount_pct": r.get("discount_pct", ""),
            "status": r.get("status", ""),
            "updated_at": r.get("updated_at", ""),
            "notes": r.get("notes", ""),
        }
        for r, email_sha in zip(sorted_raw, bronze_email_shas)
    ]
    bronze_table = pa.Table.from_pylist(bronze_rows, schema=BRONZE_ARROW_SCHEMA)
    bronze_dir = safe_subpath(config.lakehouse_root_dir, "bronze", "orders_raw")
    bronze_commit = write_open_table(
        bronze_dir, "orders_raw", "bronze", bronze_table, format_mode=config.table_format_mode, partition_columns=("cloud_origin",)
    )
    bronze_fqn = catalog.register_commit(bronze_commit, bronze_dir.as_posix(), config.table_format_mode, actor_role=role)
    if config.execution_mode == "cloud":
        publish_lakehouse_layer_to_clouds(
            config, bronze_dir, "bronze/orders_raw", catalog=catalog, table_fqn=bronze_fqn, version=bronze_commit.version
        )
    for src in sources:
        catalog.register_lineage(src.cloud_zone, src.logical_uri, bronze_fqn, bronze_commit.version, src.sha256_hex)

    # 2. Capa SILVER (validación estricta + deduplicación global cross-cloud determinística + PII SHA-256)
    best_by_order: dict[str, tuple[datetime, str, str, dict[str, Any]]] = {}
    quarantine_rows: list[dict[str, str]] = []
    duplicates_resolved = 0
    fx_rates_applied: dict[str, float] = {}
    all_raw_shas = hash_pii_emails_batch([r.get("customer_email", "") for r in all_raw]) if all_raw else []

    for row, row_email_sha in zip(all_raw, all_raw_shas):
        reasons: list[str] = []
        raw_oid = row.get("order_id", "").strip()
        oid = raw_oid.upper()
        odate = row.get("order_date", "").strip()
        raw_cid = row.get("customer_id", "").strip()
        cid = raw_cid.upper()
        email = row.get("customer_email", "").strip()
        region = row.get("region", "").strip().upper()
        category = row.get("category", "").strip().lower()
        currency = row.get("currency", "").strip().upper()
        status = row.get("status", "").strip().lower()
        notes = row.get("notes", "")

        if is_null_sentinel(raw_oid) or len(oid) > 64:
            reasons.append("invalid_order_id")
        try:
            validate_iso_date(odate)
        except ValueError:
            reasons.append("invalid_order_date")
        if is_null_sentinel(raw_cid) or len(cid) > 64:
            reasons.append("missing_customer_id")
        if not validate_email(email):
            reasons.append("invalid_customer_email")
        if region not in VALID_REGIONS:
            reasons.append("invalid_region")
        if category not in VALID_CATEGORIES:
            reasons.append("invalid_category")
        if currency not in VALID_CURRENCIES:
            reasons.append("invalid_currency")
        if status not in VALID_STATUSES:
            reasons.append("invalid_status")
        if len(notes) > MAX_NOTES_LEN:
            reasons.append("notes_too_long")

        parsed_ts = datetime(1970, 1, 1, tzinfo=timezone.utc)
        try:
            parsed_ts = parse_utc_timestamp(row.get("updated_at", ""))
        except ValueError:
            reasons.append("invalid_updated_at")

        qty_val = 0
        try:
            qf = float(row.get("quantity", "").strip())
            if not math.isfinite(qf) or qf <= 0 or qf > MAX_QUANTITY or qf % 1 != 0:
                reasons.append("invalid_quantity")
            else:
                qty_val = int(qf)
        except ValueError:
            reasons.append("invalid_quantity")

        price_val = 0.0
        disc_val = 0.0
        net_usd = 0.0
        if not reasons:
            fx = 0.0
            try:
                fx = resolve_fx_rate(
                    currency,
                    odate,
                    fx_rates,
                    missing_rate_policy=missing_rate_policy,
                    allow_static_fallback=allow_static_fallback,
                )
            except ValueError as exc:
                if "No existe tasa FX vigente" in str(exc) or "Tasa FX no definida" in str(exc):
                    reasons.append("missing_fx_rate")
                else:
                    raise
            if not reasons:
                try:
                    price_val, disc_val, net_usd = _compute_monetary_dec(
                        row.get("unit_price", ""),
                        row.get("discount_pct", ""),
                        qty_val,
                        fx,
                    )
                    fx_rates_applied[f"{currency}@{odate}"] = fx
                except ValueError as exc:
                    reasons.append(str(exc))
        else:
            # Validar también unit_price / discount_pct para registrar motivos completos en cuarentena
            try:
                _u = Decimal(row.get("unit_price", "").strip())
                if not _u.is_finite() or _u <= Decimal("0") or _u > Decimal(str(MAX_UNIT_PRICE)):
                    reasons.append("invalid_unit_price")
            except InvalidOperation:
                reasons.append("invalid_unit_price")
            try:
                _rd = row.get("discount_pct", "").strip()
                _d = Decimal("0") if _rd == "" else Decimal(_rd)
                if not _d.is_finite() or _d < Decimal("0") or _d > Decimal("100"):
                    reasons.append("invalid_discount_pct")
            except InvalidOperation:
                reasons.append("invalid_discount_pct")

        if not reasons and not math.isfinite(net_usd):
            reasons.append("numeric_overflow")

        if reasons:
            q = dict(row)
            q["rejection_reason"] = "; ".join(reasons)
            quarantine_rows.append(q)
            continue

        candidate = _build_silver_candidate(
            order_id=oid,
            order_date=odate,
            customer_id=cid,
            customer_email_sha=row_email_sha,
            cloud_origin=row["cloud_origin"],
            region=region,
            category=category,
            currency=currency,
            quantity=qty_val,
            unit_price=price_val,
            discount_pct=disc_val,
            net_amount_usd=net_usd,
            status=status,
            updated_at_utc=parsed_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        tie_sha = _canonical_tie_hash(candidate)
        cand_key = (parsed_ts, row["cloud_origin"], tie_sha)
        prev = best_by_order.get(oid)
        if prev is not None:
            duplicates_resolved += 1
            prev_key = (prev[0], prev[1], prev[2])
            if cand_key > prev_key:
                best_by_order[oid] = (parsed_ts, row["cloud_origin"], tie_sha, candidate)
        else:
            best_by_order[oid] = (parsed_ts, row["cloud_origin"], tie_sha, candidate)

    silver_records = [best_by_order[k][3] for k in sorted(best_by_order.keys())]

    _export_quarantine(quarantine_rows, config.quarantine_dir)

    silver_table = pa.Table.from_pylist(silver_records, schema=SILVER_ARROW_SCHEMA)
    silver_dir = safe_subpath(config.lakehouse_root_dir, "silver", "orders_unified")
    silver_commit = write_open_table(
        silver_dir, "orders_unified", "silver", silver_table, format_mode=config.table_format_mode, partition_columns=("order_date",)
    )
    silver_fqn = catalog.register_commit(silver_commit, silver_dir.as_posix(), config.table_format_mode, actor_role=role)
    if config.execution_mode == "cloud":
        publish_lakehouse_layer_to_clouds(
            config, silver_dir, "silver/orders_unified", catalog=catalog, table_fqn=silver_fqn, version=silver_commit.version
        )
    catalog.register_lineage("multicloud_lakehouse", bronze_fqn, silver_fqn, silver_commit.version, bronze_commit.content_sha256)

    # 3. Capa GOLD (mart ejecutivo multi-cloud en USD por cloud_origin, region y category)
    gold_buckets: dict[tuple[str, str, str], list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0])
    for rec in silver_records:
        key = (rec["cloud_origin"], rec["region"], rec["category"])
        b = gold_buckets[key]
        if rec["status"] == "completed":
            b[0] += 1
            b[2] += rec["quantity"]
            b[3] += rec["net_amount_usd"]
        else:
            b[1] += 1

    gold_rows = [
        {
            "cloud_origin": cloud,
            "region": reg,
            "category": cat,
            "completed_orders": int(vals[0]),
            "cancelled_orders": int(vals[1]),
            "total_units": int(vals[2]),
            "net_revenue_usd": round(vals[3], 2),
        }
        for (cloud, reg, cat), vals in sorted(gold_buckets.items())
    ]
    gold_table = pa.Table.from_pylist(gold_rows, schema=GOLD_ARROW_SCHEMA)
    gold_dir = safe_subpath(config.lakehouse_root_dir, "gold", "executive_cloud_kpis")
    gold_commit = write_open_table(
        gold_dir, "executive_cloud_kpis", "gold", gold_table, format_mode=config.table_format_mode, partition_columns=("cloud_origin",)
    )
    gold_fqn = catalog.register_commit(gold_commit, gold_dir.as_posix(), config.table_format_mode, actor_role=role)
    if config.execution_mode == "cloud":
        publish_lakehouse_layer_to_clouds(
            config, gold_dir, "gold/executive_cloud_kpis", catalog=catalog, table_fqn=gold_fqn, version=gold_commit.version
        )
    catalog.register_lineage("multicloud_lakehouse", silver_fqn, gold_fqn, gold_commit.version, silver_commit.content_sha256)

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    summary = catalog.get_summary()
    idempotent = bronze_commit.idempotent_noop and silver_commit.idempotent_noop and gold_commit.idempotent_noop

    logger.info(
        "Lakehouse Multi-Cloud OK | clouds=%s | raw=%d | silver=%d | dup=%d | q=%d | gold=%d | fmt=%s | noop=%s | %.1fms",
        sorted(cloud_counts.keys()),
        len(all_raw),
        len(silver_records),
        duplicates_resolved,
        len(quarantine_rows),
        len(gold_rows),
        config.table_format_mode,
        idempotent,
        elapsed_ms,
    )

    return MultiCloudRunReport(
        execution_mode=config.execution_mode,
        table_format_mode=config.table_format_mode,
        actor_role=role,
        clouds_ingested=sorted(cloud_counts.keys()),
        rows_raw_total=len(all_raw),
        rows_silver_unique=len(silver_records),
        rows_quarantined=len(quarantine_rows),
        duplicates_resolved=duplicates_resolved,
        gold_rows=len(gold_rows),
        bronze_version=bronze_commit.version,
        silver_version=silver_commit.version,
        gold_version=gold_commit.version,
        idempotent_noop=idempotent,
        duration_ms=elapsed_ms,
        catalog=summary,
        cloud_row_breakdown=dict(sorted(cloud_counts.items())),
        fx_rates_applied=dict(sorted(fx_rates_applied.items())),
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="multicloud-lakehouse",
        description="Lakehouse empresarial multi-cloud (AWS S3 + Azure ADLS + GCP GCS, Delta + Iceberg v2, Terraform, FinOps).",
    )
    parser.add_argument("--validate-multicloud", action="store_true", help="Audita módulos Terraform, docs, FinOps y OWASP.")
    parser.add_argument("--finops-report", action="store_true", help="Imprime estimación comparativa de costos FinOps.")
    parser.add_argument("--format-matrix", action="store_true", help="Imprime matriz de decisión Delta Lake vs Apache Iceberg.")
    parser.add_argument("--mode", choices=("local", "cloud"), default=None, help="Sobreescribe EXECUTION_MODE ('local' o 'cloud').")
    parser.add_argument("--format", choices=("both", "delta", "iceberg"), default=None)
    parser.add_argument("--role", default=None, help="Rol RBAC del catálogo central (data_engineer, bi_analyst, auditor).")
    parser.add_argument("--json-summary", action="store_true", help="Imprime resultado en formato JSON.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        config = load_config()
        if args.mode:
            config = dataclasses.replace(config, execution_mode=args.mode)
        if args.format:
            config = dataclasses.replace(config, table_format_mode=args.format)

        if args.validate_multicloud:
            report = validate_multicloud_artifacts(config.project_root)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False))
            else:
                logger.info(
                    "Artefactos Multi-Cloud validados (%d controles, %d módulos Terraform): %s",
                    len(report.checks_passed),
                    report.terraform_modules_checked,
                    ", ".join(report.checks_passed),
                )
            if not report.passed:
                for err in report.errors:
                    logger.error("Validación fallida: %s", err)
                return 1
            return 0

        if args.finops_report and args.format_matrix:
            print(
                json.dumps(
                    {
                        "finops_report": [dataclasses.asdict(s) for s in estimate_multicloud_tco()],
                        "format_matrix": evaluate_delta_vs_iceberg(),
                    },
                    indent=2,
                    ensure_ascii=False,
                )
            )
            return 0

        if args.finops_report:
            scenarios = [dataclasses.asdict(s) for s in estimate_multicloud_tco()]
            print(json.dumps(scenarios, indent=2, ensure_ascii=False))
            return 0

        if args.format_matrix:
            print(json.dumps(evaluate_delta_vs_iceberg(), indent=2, ensure_ascii=False))
            return 0

        run_rep = run_multicloud_lakehouse(config, actor_role=args.role)
        if args.json_summary:
            print(json.dumps(dataclasses.asdict(run_rep), indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:  # noqa: BLE001
        logger.error("Fallo en CLI multicloud-lakehouse: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
