"""Motor stateful estilo Apache Flink: watermarks por partición, reglas antifraude, Delta Lake y replay."""

from __future__ import annotations

import bisect
import csv
import hashlib
import json
import sqlite3
import time
import uuid
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .broker import EventBroker, InMemoryKafkaBroker
from .config import FintechConfig
from .logger import get_logger
from .schema import TransactionEvent, TransactionValidationError, dumps_json_bytes, parse_and_validate_tx
from .security import (
    hash_token_sha256,
    redact_sensitive_for_dlq,
    rust_acceleration_status,
    safe_subpath,
    sanitize_csv_values_batch,
)

logger = get_logger(__name__)

HIGH_RISK_MCCS = frozenset({"crypto_exchange", "online_gaming", "wire_transfer"})

SERVING_SCHEMA = """
CREATE TABLE IF NOT EXISTS transactions_ledger (
    tx_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    card_token_sha256 TEXT NOT NULL,
    merchant_id TEXT NOT NULL,
    merchant_category TEXT NOT NULL,
    country TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_orig REAL NOT NULL,
    amount_usd REAL NOT NULL,
    channel TEXT NOT NULL,
    event_ts TEXT NOT NULL,
    is_late INTEGER NOT NULL,
    risk_score INTEGER NOT NULL,
    is_flagged_fraud INTEGER NOT NULL,
    triggered_rules TEXT NOT NULL,
    synthetic_label TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id INTEGER NOT NULL,
    ingested_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fraud_alerts (
    tx_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    country TEXT NOT NULL,
    merchant_category TEXT NOT NULL,
    amount_usd REAL NOT NULL,
    risk_score INTEGER NOT NULL,
    severity TEXT NOT NULL,
    triggered_rules TEXT NOT NULL,
    event_ts TEXT NOT NULL,
    detected_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dlq_events (
    dlq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id INTEGER NOT NULL,
    error_reason TEXT NOT NULL,
    redacted_payload TEXT NOT NULL,
    failed_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stream_benchmarks (
    run_id TEXT PRIMARY KEY,
    started_utc TEXT NOT NULL,
    consumed INTEGER NOT NULL,
    unique_processed INTEGER NOT NULL,
    duplicates_skipped INTEGER NOT NULL,
    dlq_routed INTEGER NOT NULL,
    alerts_generated INTEGER NOT NULL,
    throughput_eps REAL NOT NULL,
    latency_p95_ms REAL NOT NULL,
    precision_pct REAL NOT NULL,
    recall_pct REAL NOT NULL,
    f1_pct REAL NOT NULL
);
"""

TRANSACTIONS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("tx_id", pa.string(), nullable=False),
        pa.field("account_id", pa.string(), nullable=False),
        pa.field("card_token_sha256", pa.string(), nullable=False),
        pa.field("merchant_id", pa.string(), nullable=False),
        pa.field("merchant_category", pa.string(), nullable=False),
        pa.field("country", pa.string(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("amount_orig", pa.float64(), nullable=False),
        pa.field("amount_usd", pa.float64(), nullable=False),
        pa.field("channel", pa.string(), nullable=False),
        pa.field("event_ts", pa.string(), nullable=False),
        pa.field("is_late", pa.int64(), nullable=False),
        pa.field("risk_score", pa.int64(), nullable=False),
        pa.field("is_flagged_fraud", pa.int64(), nullable=False),
        pa.field("triggered_rules", pa.string(), nullable=False),
        pa.field("synthetic_label", pa.string(), nullable=False),
    ]
)


@dataclass
class AccountKeyedState:
    recent_timestamps: list[float] = field(default_factory=list)
    last_country: str = ""
    last_ts_epoch: float = 0.0
    tx_count: int = 0
    amount_sum_usd: float = 0.0


@dataclass(frozen=True)
class RuleQualityMetrics:
    true_positives: int
    false_positives: int
    false_negatives: int
    true_negatives: int
    precision_pct: float
    recall_pct: float
    f1_pct: float


@dataclass(frozen=True)
class LatencyMetrics:
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


@dataclass(frozen=True)
class FintechProcessingReport:
    run_id: str
    messages_consumed: int
    unique_processed: int
    duplicates_skipped: int
    dlq_routed: int
    late_accepted: int
    late_dropped: int
    alerts_generated: int
    alerts_by_rule: dict[str, int]
    delta_version: int
    throughput_eps: float
    latency: LatencyMetrics
    rule_quality: RuleQualityMetrics
    partition_distribution: list[int] = field(default_factory=list)
    rust_acceleration: dict[str, bool] = field(default_factory=rust_acceleration_status)


@dataclass(frozen=True)
class ReprocessReport:
    delta_version_replayed: int
    transactions_replayed: int
    alerts_recomputed: int
    serving_ledger_count: int
    serving_alerts_count: int


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return round(sorted_vals[idx], 3)


def _evaluate_fraud_rules(
    state: AccountKeyedState,
    amount_usd: float,
    mcc: str,
    country: str,
    event_epoch: float,
    config: FintechConfig,
) -> tuple[int, list[str], str]:
    """Evalúa las 4 reglas antifraude stateful sobre la cuenta y actualiza su estado acotado."""
    score = 0
    rules: list[str] = []

    # 1. HIGH_AMOUNT_ANOMALY: umbral absoluto o >= 5x media histórica de la cuenta (>=3 txs previas)
    baseline_avg = (state.amount_sum_usd / state.tx_count) if state.tx_count >= 3 else 0.0
    if amount_usd >= config.high_amount_usd_threshold or (baseline_avg > 0 and amount_usd >= baseline_avg * 5.0 and amount_usd >= 1000.0):
        score += 45
        rules.append("HIGH_AMOUNT_ANOMALY")

    # 2. CARD_VELOCITY_BURST: >= N transacciones únicas en ventana deslizante de event-time (soporta eventos tardíos)
    bisect.insort(state.recent_timestamps, event_epoch)
    max_epoch = state.recent_timestamps[-1]
    prune_cutoff = max_epoch - config.velocity_window_seconds - config.allowed_lateness_seconds
    prune_idx = bisect.bisect_left(state.recent_timestamps, prune_cutoff)
    if prune_idx > 0:
        del state.recent_timestamps[:prune_idx]
    win_start_idx = bisect.bisect_left(state.recent_timestamps, event_epoch - config.velocity_window_seconds)
    win_end_idx = bisect.bisect_right(state.recent_timestamps, event_epoch)
    if (win_end_idx - win_start_idx) >= config.velocity_max_tx:
        score += 40
        rules.append("CARD_VELOCITY_BURST")

    # 3. IMPOSSIBLE_TRAVEL: 2 países distintos en menos de IMPOSSIBLE_TRAVEL_SECONDS
    if state.last_country and state.last_country != country:
        delta_s = abs(event_epoch - state.last_ts_epoch)
        if delta_s <= config.impossible_travel_seconds:
            score += 55
            rules.append("IMPOSSIBLE_TRAVEL")

    # 4. HIGH_RISK_MCC_SPIKE: categoría de alto riesgo >= $1,500 USD
    if mcc in HIGH_RISK_MCCS and amount_usd >= 1500.0:
        score += 35
        rules.append("HIGH_RISK_MCC_SPIKE")

    # Actualizar estado de la cuenta (siempre acotado en memoria)
    if event_epoch >= state.last_ts_epoch:
        state.last_country = country
        state.last_ts_epoch = event_epoch
    state.tx_count += 1
    state.amount_sum_usd += amount_usd

    capped_score = min(100, score)
    if capped_score >= 75:
        severity = "CRITICAL"
    elif capped_score >= 50:
        severity = "HIGH"
    elif capped_score >= 35:
        severity = "MEDIUM"
    else:
        severity = "LOW"
    return capped_score, rules, severity


def _open_sqlite(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=30.0)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA busy_timeout = 10000;")
    return conn


def _delta_schema_string(schema: pa.Schema) -> str:
    def _dtype(t: pa.DataType) -> str:
        if pa.types.is_integer(t):
            return "long"
        if pa.types.is_floating(t):
            return "double"
        if pa.types.is_boolean(t):
            return "boolean"
        return "string"

    return json.dumps(
        {
            "type": "struct",
            "fields": [
                {"name": f.name, "type": _dtype(f.type), "nullable": f.nullable, "metadata": {}}
                for f in schema
            ],
        }
    )


BQ_STREAMING_CHUNK_SIZE = 500
REDSHIFT_BATCH_SIZE = 500


def _chunked(items: list[Any], size: int) -> list[list[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def _sync_serving_to_bigquery(
    config: FintechConfig,
    ledger_rows: list[dict[str, Any]],
    alert_rows: list[dict[str, Any]],
    *,
    replace_alerts: bool = False,
) -> None:
    """Sincroniza ledger y alertas hacia BigQuery en lotes <=500 filas (con reemplazo atómico en reprocesamiento)."""
    try:
        from google.cloud import bigquery
    except ImportError as exc:
        raise RuntimeError(
            "WAREHOUSE_MODE='bigquery' requiere instalar `pip install -e .[bigquery]` y credenciales ADC "
            "(ver sql/01_bigquery_redshift_ddl.sql y README.md). Sin fallback silencioso a SQLite."
        ) from exc

    client = bigquery.Client(project=config.bq_project_id, location=config.bq_location)
    hist_tbl = f"{config.bq_project_id}.{config.bq_dataset}.fintech_transactions_hist"
    alerts_tbl = f"{config.bq_project_id}.{config.bq_dataset}.fintech_fraud_alerts"

    all_bq_hist = [
        {
            **r,
            "amount_orig": f"{float(r['amount_orig']):.2f}",
            "amount_usd": f"{float(r['amount_usd']):.2f}",
            "event_date": str(r["event_ts"])[:10],
            "is_late": bool(r["is_late"]),
            "is_flagged_fraud": bool(r["is_flagged_fraud"]),
        }
        for r in ledger_rows
    ]
    all_bq_alerts = [
        {
            **a,
            "amount_usd": f"{float(a['amount_usd']):.2f}",
            "alert_date": str(a["event_ts"])[:10],
        }
        for a in alert_rows
    ]

    if replace_alerts and hasattr(client, "load_table_from_json") and hasattr(bigquery, "LoadJobConfig"):
        if all_bq_hist:
            hist_cfg = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
            client.load_table_from_json(all_bq_hist, hist_tbl, job_config=hist_cfg).result()
        if all_bq_alerts:
            alert_cfg = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
            client.load_table_from_json(all_bq_alerts, alerts_tbl, job_config=alert_cfg).result()
        elif hasattr(client, "query"):
            client.query(f"TRUNCATE TABLE `{alerts_tbl}`").result()
        return

    for batch in _chunked(all_bq_hist, BQ_STREAMING_CHUNK_SIZE):
        row_ids = [f"{r['tx_id']}@{r['ingested_utc']}" if replace_alerts else r["tx_id"] for r in batch]
        errs = client.insert_rows_json(hist_tbl, batch, row_ids=row_ids)
        if errs:
            raise RuntimeError(f"Errores BigQuery insert_rows_json ({hist_tbl}): {errs[:3]}")

    for batch in _chunked(all_bq_alerts, BQ_STREAMING_CHUNK_SIZE):
        errs = client.insert_rows_json(alerts_tbl, batch, row_ids=[a["tx_id"] for a in batch])
        if errs:
            raise RuntimeError(f"Errores BigQuery insert_rows_json ({alerts_tbl}): {errs[:3]}")


def _sync_serving_to_redshift(
    config: FintechConfig,
    ledger_rows: list[dict[str, Any]],
    alert_rows: list[dict[str, Any]],
    *,
    replace_alerts: bool = False,
) -> None:
    """Sincroniza ledger y alertas hacia Amazon Redshift con upsert idempotente vía staging TEMP TABLE + DELETE USING."""
    try:
        import psycopg
    except ImportError as exc:
        raise RuntimeError(
            "WAREHOUSE_MODE='redshift' requiere instalar `pip install -e .[redshift]` y configurar "
            "REDSHIFT_HOST/REDSHIFT_USER/REDSHIFT_PASSWORD (ver sql/03_redshift_ddl.sql)."
        ) from exc
    if not config.redshift_host or not config.redshift_user or not config.redshift_password:
        raise RuntimeError(
            "WAREHOUSE_MODE='redshift' requiere REDSHIFT_HOST, REDSHIFT_USER y REDSHIFT_PASSWORD en entorno."
        )

    schema = config.redshift_schema
    with closing(
        psycopg.connect(
            host=config.redshift_host,
            port=config.redshift_port,
            dbname=config.redshift_db,
            user=config.redshift_user,
            password=config.redshift_password,
            sslmode="require",
            connect_timeout=10,
        )
    ) as conn:
        with conn.cursor() as cur:
            # Compatible con Redshift Provisioned y Serverless (evita -c en startup options)
            cur.execute("SET statement_timeout TO 60000")

            if ledger_rows:
                cur.execute(
                    f"CREATE TEMP TABLE tmp_tx_stage (LIKE {schema}.fintech_transactions_hist)"
                )
                for batch in _chunked(ledger_rows, REDSHIFT_BATCH_SIZE):
                    cur.executemany(
                        """
                        INSERT INTO tmp_tx_stage (
                            tx_id, account_id, card_token_sha256, merchant_id, merchant_category,
                            country, currency, amount_orig, amount_usd, channel, event_ts,
                            is_late, risk_score, is_flagged_fraud, triggered_rules,
                            partition_id, offset_id, ingested_utc
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        [
                            (
                                r["tx_id"],
                                r["account_id"],
                                r["card_token_sha256"],
                                r["merchant_id"],
                                r["merchant_category"],
                                r["country"],
                                r["currency"],
                                r["amount_orig"],
                                r["amount_usd"],
                                r["channel"],
                                r["event_ts"],
                                bool(r["is_late"]),
                                int(r["risk_score"]),
                                bool(r["is_flagged_fraud"]),
                                r["triggered_rules"],
                                int(r["partition_id"]),
                                int(r["offset_id"]),
                                r["ingested_utc"],
                            )
                            for r in batch
                        ],
                    )
                cur.execute(
                    f"""
                    DELETE FROM {schema}.fintech_transactions_hist
                    USING tmp_tx_stage
                    WHERE {schema}.fintech_transactions_hist.tx_id = tmp_tx_stage.tx_id
                    """
                )
                cur.execute(
                    f"INSERT INTO {schema}.fintech_transactions_hist SELECT * FROM tmp_tx_stage"
                )
                cur.execute("DROP TABLE tmp_tx_stage")

            if replace_alerts:
                cur.execute(f"DELETE FROM {schema}.fintech_fraud_alerts")

            if alert_rows:
                cur.execute(
                    f"CREATE TEMP TABLE tmp_alerts_stage (LIKE {schema}.fintech_fraud_alerts)"
                )
                for batch in _chunked(alert_rows, REDSHIFT_BATCH_SIZE):
                    cur.executemany(
                        """
                        INSERT INTO tmp_alerts_stage (
                            tx_id, account_id, country, merchant_category, amount_usd,
                            risk_score, severity, triggered_rules, event_ts, detected_utc
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        [
                            (
                                a["tx_id"],
                                a["account_id"],
                                a["country"],
                                a["merchant_category"],
                                a["amount_usd"],
                                int(a["risk_score"]),
                                a["severity"],
                                a["triggered_rules"],
                                a["event_ts"],
                                a["detected_utc"],
                            )
                            for a in batch
                        ],
                    )
                if not replace_alerts:
                    cur.execute(
                        f"""
                        DELETE FROM {schema}.fintech_fraud_alerts
                        USING tmp_alerts_stage
                        WHERE {schema}.fintech_fraud_alerts.tx_id = tmp_alerts_stage.tx_id
                        """
                    )
                cur.execute(
                    f"INSERT INTO {schema}.fintech_fraud_alerts SELECT * FROM tmp_alerts_stage"
                )
                cur.execute("DROP TABLE tmp_alerts_stage")
        conn.commit()


def _write_delta_ledger(ledger_dir: Path, rows: list[dict[str, Any]]) -> int:
    """Persiste el ledger histórico inmutable en formato Delta Lake (Parquet Snappy + _delta_log NDJSON)."""
    table_dir = safe_subpath(ledger_dir, "transactions_hist")
    data_dir = table_dir / "data"
    delta_dir = table_dir / "_delta_log"
    data_dir.mkdir(parents=True, exist_ok=True)
    delta_dir.mkdir(parents=True, exist_ok=True)

    sorted_rows = sorted(rows, key=lambda r: (r["event_ts"], r["tx_id"]))
    arrow_tbl = pa.Table.from_pylist(sorted_rows, schema=TRANSACTIONS_ARROW_SCHEMA)
    try:
        import orjson as _orjson_mod  # type: ignore[import-not-found]

        canonical_bytes = _orjson_mod.dumps(sorted_rows, option=_orjson_mod.OPT_SORT_KEYS)
    except (ImportError, OSError):
        canonical_bytes = json.dumps(sorted_rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
    content_hash = hashlib.sha256(canonical_bytes).hexdigest()

    state_file = table_dir / "_delta_state.json"
    if state_file.exists():
        try:
            prev = json.loads(state_file.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, RecursionError) as exc:
            raise ValueError(
                f"Estado Delta JSON corrupto o demasiado profundo (CWE-674) en '{state_file.name}': {type(exc).__name__}"
            ) from exc
    else:
        prev = None
    if prev and prev.get("content_sha256") == content_hash:
        return int(prev["version"])

    version = 0 if prev is None else int(prev["version"]) + 1
    rel_pq = f"data/part-{version:05d}-{content_hash[:12]}.snappy.parquet"
    pq_path = table_dir / rel_pq
    pq.write_table(arrow_tbl, pq_path, compression="snappy")
    now_ms = int(time.time() * 1000)

    actions: list[dict[str, Any]] = [
        {
            "commitInfo": {
                "timestamp": now_ms,
                "operation": "WRITE" if version == 0 else "MERGE",
                "operationMetrics": {"numOutputRows": str(arrow_tbl.num_rows)},
            }
        }
    ]
    if version == 0:
        actions.append({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
        actions.append(
            {
                "metaData": {
                    "id": str(uuid.uuid4()),
                    "name": "fintech.transactions_hist",
                    "format": {"provider": "parquet", "options": {}},
                    "schemaString": _delta_schema_string(TRANSACTIONS_ARROW_SCHEMA),
                    "partitionColumns": [],
                    "createdTime": now_ms,
                }
            }
        )
    if prev and prev.get("parquet_file"):
        actions.append({"remove": {"path": prev["parquet_file"], "deletionTimestamp": now_ms, "dataChange": True}})
    actions.append(
        {
            "add": {
                "path": rel_pq,
                "partitionValues": {},
                "size": pq_path.stat().st_size,
                "modificationTime": now_ms,
                "dataChange": True,
            }
        }
    )
    (delta_dir / f"{version:020d}.json").write_text(
        "\n".join(json.dumps(a) for a in actions) + "\n", encoding="utf-8"
    )
    history = list(prev.get("version_history", [])) if isinstance(prev, dict) else []
    history.append({"version": version, "parquet_file": rel_pq, "row_count": arrow_tbl.num_rows, "timestamp_ms": now_ms})
    state_file.write_text(
        json.dumps(
            {
                "version": version,
                "parquet_file": rel_pq,
                "content_sha256": content_hash,
                "version_history": history[-50:],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return version


def _export_dlq_csv(rows: list[dict[str, str]], quarantine_dir: Path) -> Path | None:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = safe_subpath(quarantine_dir, "fintech_dlq_latest.csv")
    if not rows:
        if out_path.exists():
            out_path.unlink()
        return None
    fieldnames = ["partition_id", "offset_id", "error_reason", "redacted_payload"]
    seen: set[tuple[str, ...]] = set()
    unique: list[dict[str, str]] = []
    for r in rows:
        sig = (r["error_reason"], r["redacted_payload"])
        if sig not in seen:
            seen.add(sig)
            unique.append(r)

    safe_cols = {col: sanitize_csv_values_batch([str(r.get(col, "")) for r in unique]) for col in fieldnames}
    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(fieldnames)
        writer.writerows(zip(*(safe_cols[col] for col in fieldnames)))
    return out_path


def _compute_rule_metrics(tp: int, fp: int, fn: int, tn: int) -> RuleQualityMetrics:
    prec = (tp / (tp + fp)) if (tp + fp) > 0 else 1.0
    rec = (tp / (tp + fn)) if (tp + fn) > 0 else 1.0
    f1 = (2.0 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
    return RuleQualityMetrics(
        true_positives=tp,
        false_positives=fp,
        false_negatives=fn,
        true_negatives=tn,
        precision_pct=round(prec * 100.0, 2),
        recall_pct=round(rec * 100.0, 2),
        f1_pct=round(f1 * 100.0, 2),
    )


def process_fintech_stream(
    broker: EventBroker,
    config: FintechConfig,
    batch_size: int = 250,
) -> FintechProcessingReport:
    """Procesa transacciones en tiempo real con estado por cuenta, Delta Lake y warehouse serving."""
    if config.warehouse_mode == "bigquery":
        try:
            import google.cloud.bigquery  # noqa: F401
        except ImportError as exc:
            raise RuntimeError(
                "WAREHOUSE_MODE='bigquery' requiere instalar `google-cloud-bigquery` y credenciales cloud activas "
                "(ver sql/01_bigquery_redshift_ddl.sql y README.md). Sin fallback silencioso a SQLite."
            ) from exc
    elif config.warehouse_mode == "redshift":
        try:
            import psycopg  # noqa: F401
        except ImportError as exc:
            raise RuntimeError(
                "WAREHOUSE_MODE='redshift' requiere instalar `psycopg[binary]` y credenciales cloud activas "
                "(ver sql/01_bigquery_redshift_ddl.sql y README.md). Sin fallback silencioso a SQLite."
            ) from exc
        if not config.redshift_host or not config.redshift_user or not config.redshift_password:
            raise RuntimeError(
                "WAREHOUSE_MODE='redshift' requiere REDSHIFT_HOST, REDSHIFT_USER y REDSHIFT_PASSWORD en entorno."
            )

    run_id = str(uuid.uuid4())
    started_utc = datetime.now(timezone.utc).isoformat()
    config.warehouse_db_path.parent.mkdir(parents=True, exist_ok=True)

    t0 = time.perf_counter()
    latencies_ms: list[float] = []
    dlq_export: list[dict[str, str]] = []
    new_ledger_rows: list[dict[str, Any]] = []
    new_alert_rows: list[dict[str, Any]] = []
    partition_max_ts: dict[int, datetime] = {}
    account_states: dict[str, AccountKeyedState] = defaultdict(AccountKeyedState)
    alerts_by_rule: dict[str, int] = defaultdict(int)

    consumed = 0
    unique_processed = 0
    duplicates_skipped = 0
    dlq_routed = 0
    late_accepted = 0
    late_dropped = 0
    alerts_generated = 0
    tp = fp = fn = tn = 0

    with closing(_open_sqlite(config.warehouse_db_path)) as conn:
        conn.executescript(SERVING_SCHEMA)
        existing_tx_ids: set[str] = set()
        # Hidrata estado stateful por cuenta y watermarks por partición desde el ledger previo (fraude multi-lote)
        for tx_id_row, acc_id_row, country_row, amt_usd_row, ev_ts_row, part_row in conn.execute(
            """
            SELECT tx_id, account_id, country, amount_usd, event_ts, partition_id
            FROM transactions_ledger
            ORDER BY event_ts ASC, tx_id ASC
            """
        ).fetchall():
            existing_tx_ids.add(tx_id_row)
            ev_dt = datetime.fromisoformat(str(ev_ts_row).replace("Z", "+00:00"))
            ev_dt = ev_dt.replace(tzinfo=timezone.utc) if ev_dt.tzinfo is None else ev_dt.astimezone(timezone.utc)
            prev_wm = partition_max_ts.get(int(part_row))
            if prev_wm is None or ev_dt > prev_wm:
                partition_max_ts[int(part_row)] = ev_dt

            ev_epoch = ev_dt.timestamp()
            st = account_states[acc_id_row]
            bisect.insort(st.recent_timestamps, ev_epoch)
            prune_cutoff = st.recent_timestamps[-1] - config.velocity_window_seconds - config.allowed_lateness_seconds
            prune_idx = bisect.bisect_left(st.recent_timestamps, prune_cutoff)
            if prune_idx > 0:
                del st.recent_timestamps[:prune_idx]
            if ev_epoch >= st.last_ts_epoch:
                st.last_country = str(country_row)
                st.last_ts_epoch = ev_epoch
            st.tx_count += 1
            st.amount_sum_usd += float(amt_usd_row)

        while True:
            batch = broker.poll(config.tx_topic, max_messages=batch_size)
            if not batch:
                break

            for rec in batch:
                consumed += 1
                proc_ns = time.perf_counter_ns()
                now_utc = datetime.now(timezone.utc).isoformat()

                # 1. Validación estricta + PCI-DSS anti-PAN
                try:
                    tx: TransactionEvent = parse_and_validate_tx(rec.payload, max_event_bytes=config.max_event_bytes)
                except TransactionValidationError as exc:
                    dlq_routed += 1
                    reason = str(exc)
                    redacted = redact_sensitive_for_dlq(rec.payload.decode("utf-8", errors="replace"))
                    broker.publish(config.dlq_topic, rec.key, dumps_json_bytes({"error": reason, "payload": redacted}))
                    conn.execute(
                        """
                        INSERT INTO dlq_events (run_id, partition_id, offset_id, error_reason, redacted_payload, failed_utc)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (run_id, rec.partition, rec.offset, reason, redacted, now_utc),
                    )
                    dlq_export.append(
                        {
                            "partition_id": str(rec.partition),
                            "offset_id": str(rec.offset),
                            "error_reason": reason,
                            "redacted_payload": redacted,
                        }
                    )
                    latencies_ms.append((time.perf_counter_ns() - proc_ns) / 1_000_000.0)
                    continue

                # 2. Idempotencia estricta ANTES de watermarks y mutación de estado (reintentos at-least-once no van a DLQ)
                if tx.tx_id in existing_tx_ids:
                    duplicates_skipped += 1
                    latencies_ms.append((time.perf_counter_ns() - proc_ns) / 1_000_000.0)
                    continue

                # 3. Control de Watermark por partición (Event-Time)
                is_late = 0
                part_wm = partition_max_ts.get(rec.partition)
                if part_wm is None or tx.event_ts > part_wm:
                    partition_max_ts[rec.partition] = tx.event_ts
                else:
                    lag_s = (part_wm - tx.event_ts).total_seconds()
                    if lag_s > config.allowed_lateness_seconds:
                        late_dropped += 1
                        dlq_routed += 1
                        reason = f"late_event_beyond_watermark ({lag_s:.1f}s > {config.allowed_lateness_seconds}s)"
                        broker.publish(config.dlq_topic, tx.account_id, dumps_json_bytes({"tx_id": tx.tx_id, "error": reason}))
                        conn.execute(
                            """
                            INSERT INTO dlq_events (run_id, partition_id, offset_id, error_reason, redacted_payload, failed_utc)
                            VALUES (?, ?, ?, ?, ?, ?)
                            """,
                            (run_id, rec.partition, rec.offset, reason, tx.tx_id, now_utc),
                        )
                        dlq_export.append(
                            {
                                "partition_id": str(rec.partition),
                                "offset_id": str(rec.offset),
                                "error_reason": reason,
                                "redacted_payload": tx.tx_id,
                            }
                        )
                        latencies_ms.append((time.perf_counter_ns() - proc_ns) / 1_000_000.0)
                        continue
                    if lag_s > 0.0:
                        is_late = 1

                existing_tx_ids.add(tx.tx_id)
                unique_processed += 1
                if is_late:
                    late_accepted += 1

                # 4. Evaluación stateful de reglas antifraude
                state = account_states[tx.account_id]
                risk_score, rules, severity = _evaluate_fraud_rules(
                    state=state,
                    amount_usd=tx.amount_usd,
                    mcc=tx.merchant_category,
                    country=tx.country,
                    event_epoch=tx.event_ts.timestamp(),
                    config=config,
                )
                is_flagged = 1 if risk_score >= 35 else 0
                rules_str = ",".join(rules)
                token_sha = hash_token_sha256(tx.card_token)

                # Precisión / Recall frente a etiqueta sintética
                is_actual_fraud = tx.synthetic_label == "fraud"
                if is_flagged and is_actual_fraud:
                    tp += 1
                elif is_flagged and not is_actual_fraud:
                    fp += 1
                elif not is_flagged and is_actual_fraud:
                    fn += 1
                else:
                    tn += 1

                conn.execute(
                    """
                    INSERT INTO transactions_ledger (
                        tx_id, account_id, card_token_sha256, merchant_id, merchant_category,
                        country, currency, amount_orig, amount_usd, channel, event_ts,
                        is_late, risk_score, is_flagged_fraud, triggered_rules, synthetic_label,
                        partition_id, offset_id, ingested_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(tx_id) DO NOTHING
                    """,
                    (
                        tx.tx_id,
                        tx.account_id,
                        token_sha,
                        tx.merchant_id,
                        tx.merchant_category,
                        tx.country,
                        tx.currency,
                        tx.amount_orig,
                        tx.amount_usd,
                        tx.channel,
                        tx.event_ts_iso,
                        is_late,
                        risk_score,
                        is_flagged,
                        rules_str,
                        tx.synthetic_label,
                        rec.partition,
                        rec.offset,
                        now_utc,
                    ),
                )
                new_ledger_rows.append(
                    {
                        "tx_id": tx.tx_id,
                        "account_id": tx.account_id,
                        "card_token_sha256": token_sha,
                        "merchant_id": tx.merchant_id,
                        "merchant_category": tx.merchant_category,
                        "country": tx.country,
                        "currency": tx.currency,
                        "amount_orig": tx.amount_orig,
                        "amount_usd": tx.amount_usd,
                        "channel": tx.channel,
                        "event_ts": tx.event_ts_iso,
                        "is_late": is_late,
                        "risk_score": risk_score,
                        "is_flagged_fraud": is_flagged,
                        "triggered_rules": rules_str,
                        "partition_id": rec.partition,
                        "offset_id": rec.offset,
                        "ingested_utc": now_utc,
                    }
                )

                if is_flagged:
                    alerts_generated += 1
                    for rname in rules:
                        alerts_by_rule[rname] += 1
                    alert_payload = dumps_json_bytes(
                        {
                            "tx_id": tx.tx_id,
                            "account_id": tx.account_id,
                            "risk_score": risk_score,
                            "severity": severity,
                            "rules": rules,
                            "amount_usd": tx.amount_usd,
                        }
                    )
                    broker.publish(config.alerts_topic, tx.account_id, alert_payload)
                    conn.execute(
                        """
                        INSERT INTO fraud_alerts (
                            tx_id, account_id, country, merchant_category, amount_usd,
                            risk_score, severity, triggered_rules, event_ts, detected_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(tx_id) DO UPDATE SET
                            account_id = excluded.account_id,
                            country = excluded.country,
                            merchant_category = excluded.merchant_category,
                            amount_usd = excluded.amount_usd,
                            risk_score = excluded.risk_score,
                            severity = excluded.severity,
                            triggered_rules = excluded.triggered_rules,
                            event_ts = excluded.event_ts,
                            detected_utc = excluded.detected_utc
                        """,
                        (
                            tx.tx_id,
                            tx.account_id,
                            tx.country,
                            tx.merchant_category,
                            tx.amount_usd,
                            risk_score,
                            severity,
                            rules_str,
                            tx.event_ts_iso,
                            now_utc,
                        ),
                    )
                    new_alert_rows.append(
                        {
                            "tx_id": tx.tx_id,
                            "account_id": tx.account_id,
                            "country": tx.country,
                            "merchant_category": tx.merchant_category,
                            "amount_usd": tx.amount_usd,
                            "risk_score": risk_score,
                            "severity": severity,
                            "triggered_rules": rules_str,
                            "event_ts": tx.event_ts_iso,
                            "detected_utc": now_utc,
                        }
                    )

                latencies_ms.append((time.perf_counter_ns() - proc_ns) / 1_000_000.0)

        # Sincronizar snapshot histórico inmutable hacia Delta Lake
        ledger_rows = [
            {
                "tx_id": r[0],
                "account_id": r[1],
                "card_token_sha256": r[2],
                "merchant_id": r[3],
                "merchant_category": r[4],
                "country": r[5],
                "currency": r[6],
                "amount_orig": float(r[7]),
                "amount_usd": float(r[8]),
                "channel": r[9],
                "event_ts": r[10],
                "is_late": int(r[11]),
                "risk_score": int(r[12]),
                "is_flagged_fraud": int(r[13]),
                "triggered_rules": r[14],
                "synthetic_label": r[15],
            }
            for r in conn.execute(
                """
                SELECT tx_id, account_id, card_token_sha256, merchant_id, merchant_category,
                       country, currency, amount_orig, amount_usd, channel, event_ts,
                       is_late, risk_score, is_flagged_fraud, triggered_rules, synthetic_label
                FROM transactions_ledger
                """
            ).fetchall()
        ]
        delta_ver = _write_delta_ledger(config.delta_ledger_dir, ledger_rows)
        if config.warehouse_mode == "bigquery":
            _sync_serving_to_bigquery(config, new_ledger_rows, new_alert_rows)
        elif config.warehouse_mode == "redshift":
            _sync_serving_to_redshift(config, new_ledger_rows, new_alert_rows)

        elapsed_s = max(time.perf_counter() - t0, 1e-6)
        throughput = round(consumed / elapsed_s, 1)
        sorted_lat = sorted(latencies_ms)
        lat = LatencyMetrics(
            p50_ms=_percentile(sorted_lat, 50),
            p95_ms=_percentile(sorted_lat, 95),
            p99_ms=_percentile(sorted_lat, 99),
            max_ms=round(max(sorted_lat), 3) if sorted_lat else 0.0,
        )
        rq = _compute_rule_metrics(tp, fp, fn, tn)

        conn.execute(
            """
            INSERT INTO stream_benchmarks (
                run_id, started_utc, consumed, unique_processed, duplicates_skipped,
                dlq_routed, alerts_generated, throughput_eps, latency_p95_ms,
                precision_pct, recall_pct, f1_pct
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                started_utc,
                consumed,
                unique_processed,
                duplicates_skipped,
                dlq_routed,
                alerts_generated,
                throughput,
                lat.p95_ms,
                rq.precision_pct,
                rq.recall_pct,
                rq.f1_pct,
            ),
        )
        conn.commit()

    # Confirmar offsets de Kafka SOLO tras persistir exitosamente en SQLite, Delta Lake y Warehouse cloud (at-least-once)
    broker.commit()

    _export_dlq_csv(dlq_export, config.quarantine_dir)
    part_dist = broker.partition_distribution(config.tx_topic) if isinstance(broker, InMemoryKafkaBroker) else []

    logger.info(
        "Flink Engine OK | consumidos=%d | únicos=%d | dup=%d | dlq=%d | alertas=%d | "
        "throughput=%.1f tx/s | p95=%.3fms | P=%.1f%% R=%.1f%% F1=%.1f%%",
        consumed,
        unique_processed,
        duplicates_skipped,
        dlq_routed,
        alerts_generated,
        throughput,
        lat.p95_ms,
        rq.precision_pct,
        rq.recall_pct,
        rq.f1_pct,
    )
    return FintechProcessingReport(
        run_id=run_id,
        messages_consumed=consumed,
        unique_processed=unique_processed,
        duplicates_skipped=duplicates_skipped,
        dlq_routed=dlq_routed,
        late_accepted=late_accepted,
        late_dropped=late_dropped,
        alerts_generated=alerts_generated,
        alerts_by_rule=dict(sorted(alerts_by_rule.items())),
        delta_version=delta_ver,
        throughput_eps=throughput,
        latency=lat,
        rule_quality=rq,
        partition_distribution=part_dist,
    )


def reprocess_from_delta_ledger(config: FintechConfig) -> ReprocessReport:
    """Re-procesa idempotentemente el ledger Delta Lake reconstruyendo estado y alertas sin duplicados."""
    table_dir = safe_subpath(config.delta_ledger_dir, "transactions_hist")
    state_file = table_dir / "_delta_state.json"
    if not state_file.exists():
        raise FileNotFoundError(f"Ledger Delta Lake no encontrado en: {table_dir}")
    state_doc = json.loads(state_file.read_text(encoding="utf-8"))
    delta_ver = int(state_doc["version"])
    rows = pq.read_table(table_dir / state_doc["parquet_file"]).to_pylist()
    rows.sort(key=lambda r: (r["event_ts"], r["tx_id"]))

    account_states: dict[str, AccountKeyedState] = defaultdict(AccountKeyedState)
    now_utc = datetime.now(timezone.utc).isoformat()
    recomputed_alerts = 0
    recomputed_alert_rows: list[dict[str, Any]] = []
    recomputed_ledger_rows: list[dict[str, Any]] = []

    config.warehouse_db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(_open_sqlite(config.warehouse_db_path)) as conn:
        conn.executescript(SERVING_SCHEMA)
        conn.execute("DELETE FROM fraud_alerts")
        for r in rows:
            ev_ts = datetime.fromisoformat(str(r["event_ts"]).replace("Z", "+00:00"))
            score, rules, severity = _evaluate_fraud_rules(
                state=account_states[r["account_id"]],
                amount_usd=float(r["amount_usd"]),
                mcc=str(r["merchant_category"]),
                country=str(r["country"]),
                event_epoch=ev_ts.timestamp(),
                config=config,
            )
            is_flagged = 1 if score >= 35 else 0
            rules_str = ",".join(rules)
            # UPSERT completo para soportar Disaster Recovery sobre una base SQLite vacía/nueva
            conn.execute(
                """
                INSERT INTO transactions_ledger (
                    tx_id, account_id, card_token_sha256, merchant_id, merchant_category,
                    country, currency, amount_orig, amount_usd, channel, event_ts,
                    is_late, risk_score, is_flagged_fraud, triggered_rules, synthetic_label,
                    partition_id, offset_id, ingested_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(tx_id) DO UPDATE SET
                    risk_score = excluded.risk_score,
                    is_flagged_fraud = excluded.is_flagged_fraud,
                    triggered_rules = excluded.triggered_rules
                """,
                (
                    r["tx_id"],
                    r["account_id"],
                    r["card_token_sha256"],
                    r["merchant_id"],
                    r["merchant_category"],
                    r["country"],
                    r["currency"],
                    float(r["amount_orig"]),
                    float(r["amount_usd"]),
                    r["channel"],
                    r["event_ts"],
                    int(r["is_late"]),
                    score,
                    is_flagged,
                    rules_str,
                    str(r.get("synthetic_label", "normal")),
                    0,
                    0,
                    now_utc,
                ),
            )
            recomputed_ledger_rows.append(
                {
                    "tx_id": r["tx_id"],
                    "account_id": r["account_id"],
                    "card_token_sha256": r["card_token_sha256"],
                    "merchant_id": r["merchant_id"],
                    "merchant_category": r["merchant_category"],
                    "country": r["country"],
                    "currency": r["currency"],
                    "amount_orig": float(r["amount_orig"]),
                    "amount_usd": float(r["amount_usd"]),
                    "channel": r["channel"],
                    "event_ts": r["event_ts"],
                    "is_late": int(r["is_late"]),
                    "risk_score": score,
                    "is_flagged_fraud": is_flagged,
                    "triggered_rules": rules_str,
                    "partition_id": 0,
                    "offset_id": 0,
                    "ingested_utc": now_utc,
                }
            )
            if is_flagged:
                recomputed_alerts += 1
                recomputed_alert_rows.append(
                    {
                        "tx_id": r["tx_id"],
                        "account_id": r["account_id"],
                        "country": r["country"],
                        "merchant_category": r["merchant_category"],
                        "amount_usd": float(r["amount_usd"]),
                        "risk_score": score,
                        "severity": severity,
                        "triggered_rules": rules_str,
                        "event_ts": r["event_ts"],
                        "detected_utc": now_utc,
                    }
                )
                conn.execute(
                    """
                    INSERT INTO fraud_alerts (
                        tx_id, account_id, country, merchant_category, amount_usd,
                        risk_score, severity, triggered_rules, event_ts, detected_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(tx_id) DO UPDATE SET
                        account_id = excluded.account_id,
                        country = excluded.country,
                        merchant_category = excluded.merchant_category,
                        amount_usd = excluded.amount_usd,
                        risk_score = excluded.risk_score,
                        severity = excluded.severity,
                        triggered_rules = excluded.triggered_rules,
                        event_ts = excluded.event_ts,
                        detected_utc = excluded.detected_utc
                    """,
                    (
                        r["tx_id"],
                        r["account_id"],
                        r["country"],
                        r["merchant_category"],
                        float(r["amount_usd"]),
                        score,
                        severity,
                        rules_str,
                        r["event_ts"],
                        now_utc,
                    ),
                )
        ledger_cnt = int(conn.execute("SELECT COUNT(*) FROM transactions_ledger").fetchone()[0])
        alerts_cnt = int(conn.execute("SELECT COUNT(*) FROM fraud_alerts").fetchone()[0])
        conn.commit()

    if config.warehouse_mode == "bigquery":
        _sync_serving_to_bigquery(config, recomputed_ledger_rows, recomputed_alert_rows, replace_alerts=True)
    elif config.warehouse_mode == "redshift":
        _sync_serving_to_redshift(config, recomputed_ledger_rows, recomputed_alert_rows, replace_alerts=True)

    return ReprocessReport(
        delta_version_replayed=delta_ver,
        transactions_replayed=len(rows),
        alerts_recomputed=recomputed_alerts,
        serving_ledger_count=ledger_cnt,
        serving_alerts_count=alerts_cnt,
    )
