"""Motor stateful estilo Apache Flink: watermarks por partición, reglas antifraude, Delta Lake y replay."""

from __future__ import annotations

import bisect
import csv
import hashlib
import json
import sqlite3
import threading
import time
import uuid
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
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

CREATE TABLE IF NOT EXISTS alert_outbox (
    idempotency_key TEXT PRIMARY KEY,
    tx_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    created_utc TEXT NOT NULL,
    published_utc TEXT
);

CREATE TABLE IF NOT EXISTS engine_checkpoints (
    checkpoint_id TEXT PRIMARY KEY,
    updated_utc TEXT NOT NULL,
    max_event_ts TEXT NOT NULL,
    delta_version INTEGER NOT NULL,
    total_ledger_rows INTEGER NOT NULL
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
class TimelineEvent:
    event_epoch: float
    tx_id: str
    amount_usd: float
    mcc: str
    country: str
    risk_score: int = 0
    rules: tuple[str, ...] = ()
    severity: str = "LOW"


@dataclass
class AccountKeyedState:
    timeline: list[TimelineEvent] = field(default_factory=list)
    pruned_tx_count: int = 0
    pruned_amount_sum_usd: float = 0.0
    recent_timestamps: list[float] = field(default_factory=list)
    country_history: list[tuple[float, str, str]] = field(default_factory=list)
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
    unlabeled_count: int = 0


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
    engine_runtime: str = "python_local_simulator"
    outbox_published: int = 0
    idle_polls_observed: int = 0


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


def _severity_for_score(score: int) -> str:
    if score >= 75:
        return "CRITICAL"
    if score >= 50:
        return "HIGH"
    if score >= 35:
        return "MEDIUM"
    return "LOW"


def _score_timeline_position(
    timeline: list[TimelineEvent],
    idx: int,
    prefix_cnt: int,
    prefix_sum: float,
    config: FintechConfig,
) -> tuple[int, list[str], str]:
    """Evalúa las 4 reglas antifraude en la posición `idx` usando estrictamente el prefijo cronológico event-time."""
    ev = timeline[idx]
    score = 0
    rules: list[str] = []

    # 1. HIGH_AMOUNT_ANOMALY: umbral absoluto o >= 5x media histórica event-time previa (>=3 txs previas)
    baseline_avg = (prefix_sum / prefix_cnt) if prefix_cnt >= 3 else 0.0
    if ev.amount_usd >= config.high_amount_usd_threshold or (
        baseline_avg > 0.0 and ev.amount_usd >= baseline_avg * 5.0 and ev.amount_usd >= 1000.0
    ):
        score += 45
        rules.append("HIGH_AMOUNT_ANOMALY")

    # 2. CARD_VELOCITY_BURST: >= N transacciones en [t - W, t] en orden cronológico event-time
    win_start = ev.event_epoch - config.velocity_window_seconds
    win_cnt = 1
    j = idx - 1
    while j >= 0 and timeline[j].event_epoch >= win_start:
        win_cnt += 1
        j -= 1
    if win_cnt >= config.velocity_max_tx:
        score += 40
        rules.append("CARD_VELOCITY_BURST")

    # 3. IMPOSSIBLE_TRAVEL: comparado contra el predecesor cronológico inmediato
    if idx > 0:
        prev = timeline[idx - 1]
        if prev.country != ev.country and (ev.event_epoch - prev.event_epoch) <= config.impossible_travel_seconds:
            score += 55
            rules.append("IMPOSSIBLE_TRAVEL")

    # 4. HIGH_RISK_MCC_SPIKE: categoría de alto riesgo >= $1,500 USD
    if ev.mcc in HIGH_RISK_MCCS and ev.amount_usd >= 1500.0:
        score += 35
        rules.append("HIGH_RISK_MCC_SPIKE")

    capped = min(100, score)
    return capped, rules, _severity_for_score(capped)


def _evaluate_fraud_rules(
    state: AccountKeyedState,
    amount_usd: float,
    mcc: str,
    country: str,
    event_epoch: float,
    config: FintechConfig,
    tx_id: str = "",
) -> tuple[int, list[str], str, list[tuple[str, int, list[str], str]]]:
    """Evalúa las 4 reglas en línea temporal event-time, recalculando (alta o retiro de reglas) los eventos posteriores ante llegadas tardías."""
    new_ev = TimelineEvent(
        event_epoch=event_epoch,
        tx_id=tx_id,
        amount_usd=amount_usd,
        mcc=mcc,
        country=country,
    )
    timeline = state.timeline

    # Fast-path O(1) amortizado para eventos en orden (caso común)
    if not timeline or (event_epoch, tx_id) >= (timeline[-1].event_epoch, timeline[-1].tx_id):
        insert_pos = len(timeline)
        timeline.append(new_ev)
        prefix_cnt = state.tx_count
        prefix_sum = state.amount_sum_usd
        score, rules, sev = _score_timeline_position(timeline, insert_pos, prefix_cnt, prefix_sum, config)
        new_ev.risk_score = score
        new_ev.rules = tuple(rules)
        new_ev.severity = sev
        retroactive_updates: list[tuple[str, int, list[str], str]] = []
    else:
        # Inserción ordenada por (event_epoch, tx_id) + recálculo del sufijo afectado (agrega Y retira reglas obsoletas)
        keys = [(e.event_epoch, e.tx_id) for e in timeline]
        insert_pos = bisect.bisect_left(keys, (event_epoch, tx_id))
        timeline.insert(insert_pos, new_ev)

        prefix_cnt = state.pruned_tx_count + insert_pos
        prefix_sum = state.pruned_amount_sum_usd + sum(timeline[k].amount_usd for k in range(insert_pos))
        retroactive_updates = []

        for idx in range(insert_pos, len(timeline)):
            cur = timeline[idx]
            old_sig = (cur.risk_score, cur.rules)
            sc, rls, sv = _score_timeline_position(timeline, idx, prefix_cnt, prefix_sum, config)
            cur.risk_score = sc
            cur.rules = tuple(rls)
            cur.severity = sv
            if idx > insert_pos and (sc, cur.rules) != old_sig and cur.tx_id:
                retroactive_updates.append((cur.tx_id, sc, rls, sv))
            prefix_cnt += 1
            prefix_sum += cur.amount_usd

        score = new_ev.risk_score
        rules = list(new_ev.rules)
        sev = new_ev.severity

    # Actualizar contadores y estado resumido de la cuenta
    state.tx_count += 1
    state.amount_sum_usd += amount_usd
    if timeline:
        state.last_country = timeline[-1].country
        state.last_ts_epoch = timeline[-1].event_epoch

    # Poda acotada preservando siempre ventana activa + predecesor inmediato + historial reciente
    horizon = max(config.velocity_window_seconds, config.impossible_travel_seconds) + config.allowed_lateness_seconds
    cutoff = timeline[-1].event_epoch - horizon
    if len(timeline) > 32:
        prune_n = 0
        while prune_n < len(timeline) - 2 and timeline[prune_n].event_epoch < cutoff:
            prune_n += 1
        if prune_n > 0:
            for evicted in timeline[:prune_n]:
                state.pruned_tx_count += 1
                state.pruned_amount_sum_usd += evicted.amount_usd
            del timeline[:prune_n]

    return score, rules, sev, retroactive_updates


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
    try:
        from psycopg import sql as pg_sql  # type: ignore[import-not-found]
    except ImportError:
        pg_sql = None

    def _rs_stmt(template: str) -> Any:
        if pg_sql is not None:
            return pg_sql.SQL(template).format(schema=pg_sql.Identifier(schema))
        return template.replace("{schema}", schema)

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
                    _rs_stmt("CREATE TEMP TABLE tmp_tx_stage (LIKE {schema}.fintech_transactions_hist)")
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
                    _rs_stmt(
                        """
                        DELETE FROM {schema}.fintech_transactions_hist
                        USING tmp_tx_stage
                        WHERE {schema}.fintech_transactions_hist.tx_id = tmp_tx_stage.tx_id
                        """
                    )
                )
                cur.execute(
                    _rs_stmt("INSERT INTO {schema}.fintech_transactions_hist SELECT * FROM tmp_tx_stage")
                )
                cur.execute("DROP TABLE tmp_tx_stage")

            if replace_alerts:
                cur.execute(_rs_stmt("DELETE FROM {schema}.fintech_fraud_alerts"))

            if alert_rows:
                cur.execute(
                    _rs_stmt("CREATE TEMP TABLE tmp_alerts_stage (LIKE {schema}.fintech_fraud_alerts)")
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
                        _rs_stmt(
                            """
                            DELETE FROM {schema}.fintech_fraud_alerts
                            USING tmp_alerts_stage
                            WHERE {schema}.fintech_fraud_alerts.tx_id = tmp_alerts_stage.tx_id
                            """
                        )
                    )
                cur.execute(
                    _rs_stmt("INSERT INTO {schema}.fintech_fraud_alerts SELECT * FROM tmp_alerts_stage")
                )
                cur.execute("DROP TABLE tmp_alerts_stage")
        conn.commit()


def _write_delta_ledger(ledger_dir: Path, rows: list[dict[str, Any]], *, incremental: bool = True) -> int:
    """Persiste lotes incrementales (append) o snapshot completo en Delta Lake (Parquet Snappy + _delta_log)."""
    table_dir = safe_subpath(ledger_dir, "transactions_hist")
    data_dir = table_dir / "data"
    delta_dir = table_dir / "_delta_log"
    data_dir.mkdir(parents=True, exist_ok=True)
    delta_dir.mkdir(parents=True, exist_ok=True)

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

    if incremental and not rows and prev is not None:
        return int(prev["version"])

    sorted_rows = sorted(rows, key=lambda r: (r["event_ts"], r["tx_id"]))
    arrow_tbl = pa.Table.from_pylist(sorted_rows, schema=TRANSACTIONS_ARROW_SCHEMA)
    try:
        import orjson as _orjson_mod  # type: ignore[import-not-found]

        canonical_bytes = _orjson_mod.dumps(sorted_rows, option=_orjson_mod.OPT_SORT_KEYS)
    except (ImportError, OSError):
        canonical_bytes = json.dumps(sorted_rows, sort_keys=True, separators=(",", ":")).encode("utf-8")
    content_hash = hashlib.sha256(canonical_bytes).hexdigest()

    if prev and prev.get("content_sha256") == content_hash and not incremental:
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
                "operation": "WRITE" if version == 0 else ("APPEND" if incremental else "MERGE"),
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
    prev_active: list[str] = list(prev.get("active_files", [prev["parquet_file"]] if prev and prev.get("parquet_file") else [])) if prev else []
    if not incremental and prev_active:
        for old_f in prev_active:
            actions.append({"remove": {"path": old_f, "deletionTimestamp": now_ms, "dataChange": True}})
        active_files = [rel_pq]
    else:
        active_files = [*prev_active, rel_pq]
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
                "active_files": active_files,
                "content_sha256": content_hash,
                "version_history": history[-50:],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return version


def flush_alert_outbox(db_path: Path, broker: EventBroker) -> int:
    """Publica alertas PENDING desde el outbox transaccional SOLO después de confirmar SQLite y offsets."""
    published_cnt = 0
    with closing(_open_sqlite(db_path)) as conn:
        conn.executescript(SERVING_SCHEMA)
        pending = conn.execute(
            """
            SELECT idempotency_key, topic, partition_key, payload_json
            FROM alert_outbox
            WHERE status = 'PENDING'
            ORDER BY created_utc ASC, idempotency_key ASC
            """
        ).fetchall()
        if not pending:
            return 0
        for idemp_key, topic, part_key, payload_json in pending:
            broker.publish(str(topic), str(part_key), str(payload_json).encode("utf-8"))
        broker.flush()
        now_utc = datetime.now(timezone.utc).isoformat()
        for idemp_key, _, _, _ in pending:
            conn.execute(
                "UPDATE alert_outbox SET status = 'PUBLISHED', published_utc = ? WHERE idempotency_key = ?",
                (now_utc, idemp_key),
            )
            published_cnt += 1
        conn.commit()
    return published_cnt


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


def _compute_rule_metrics(tp: int, fp: int, fn: int, tn: int, unlabeled: int = 0) -> RuleQualityMetrics:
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
        unlabeled_count=unlabeled,
    )


def process_fintech_stream(
    broker: EventBroker,
    config: FintechConfig,
    batch_size: int = 250,
    *,
    continuous: bool = False,
    max_idle_polls: int = 1,
    idle_sleep_seconds: float = 0.02,
    stop_event: threading.Event | None = None,
    reference_time_utc: datetime | None = None,
    max_future_skew_seconds: int | None = None,
) -> FintechProcessingReport:
    """Procesa transacciones en tiempo real (event-time, protección contra reloj futuro, outbox transaccional y modo continuo)."""
    effective_max_skew = config.max_future_skew_seconds if max_future_skew_seconds is None else int(max_future_skew_seconds)
    if effective_max_skew < 0:
        raise ValueError(f"max_future_skew_seconds debe ser >= 0: {effective_max_skew}")
    fixed_ref_utc: datetime | None = None
    if reference_time_utc is not None:
        fixed_ref_utc = (
            reference_time_utc.replace(tzinfo=timezone.utc)
            if reference_time_utc.tzinfo is None
            else reference_time_utc.astimezone(timezone.utc)
        )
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
    new_delta_rows: list[dict[str, Any]] = []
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
    idle_polls_observed = 0
    tp = fp = fn = tn = 0
    unlabeled_count = 0

    with closing(_open_sqlite(config.warehouse_db_path)) as conn:
        conn.executescript(SERVING_SCHEMA)
        # Hidratación incremental acotada: agregados por cuenta + watermarks + SOLO ventana activa en memoria
        for acc_id_row, cnt_row, sum_row in conn.execute(
            "SELECT account_id, COUNT(*), COALESCE(SUM(amount_usd), 0.0) FROM transactions_ledger GROUP BY account_id"
        ).fetchall():
            st = account_states[acc_id_row]
            st.tx_count = int(cnt_row)
            st.amount_sum_usd = float(sum_row)

        for part_row, max_ts_row in conn.execute(
            "SELECT partition_id, MAX(event_ts) FROM transactions_ledger GROUP BY partition_id"
        ).fetchall():
            if max_ts_row is None:
                continue
            ev_dt = datetime.fromisoformat(str(max_ts_row).replace("Z", "+00:00"))
            ev_dt = ev_dt.replace(tzinfo=timezone.utc) if ev_dt.tzinfo is None else ev_dt.astimezone(timezone.utc)
            partition_max_ts[int(part_row)] = ev_dt

        if partition_max_ts:
            lookback_s = max(config.velocity_window_seconds, config.impossible_travel_seconds) + config.allowed_lateness_seconds + 60
            window_counts: dict[str, int] = defaultdict(int)
            window_sums: dict[str, float] = defaultdict(float)
            # Hidratación POR PARTICIÓN con el watermark propio de cada partición (una partición adelantada no expulsa a una lenta)
            for part_id_h, part_max_dt in sorted(partition_max_ts.items()):
                part_cutoff_iso = (part_max_dt - timedelta(seconds=lookback_s)).strftime("%Y-%m-%dT%H:%M:%S")
                for tx_id_row, acc_id_row, country_row, mcc_row, amt_row, score_row, rules_row, ev_ts_row in conn.execute(
                    """
                    SELECT tx_id, account_id, country, merchant_category, amount_usd, risk_score, triggered_rules, event_ts
                    FROM transactions_ledger
                    WHERE partition_id = ? AND event_ts >= ?
                    ORDER BY event_ts ASC, tx_id ASC
                    """,
                    (part_id_h, part_cutoff_iso),
                ).fetchall():
                    ev_dt = datetime.fromisoformat(str(ev_ts_row).replace("Z", "+00:00"))
                    ev_dt = ev_dt.replace(tzinfo=timezone.utc) if ev_dt.tzinfo is None else ev_dt.astimezone(timezone.utc)
                    ev_epoch = ev_dt.timestamp()
                    st = account_states[acc_id_row]
                    r_tuple = tuple(x for x in str(rules_row or "").split(",") if x)
                    st.timeline.append(
                        TimelineEvent(
                            event_epoch=ev_epoch,
                            tx_id=str(tx_id_row),
                            amount_usd=float(amt_row),
                            mcc=str(mcc_row),
                            country=str(country_row),
                            risk_score=int(score_row),
                            rules=r_tuple,
                            severity=_severity_for_score(int(score_row)),
                        )
                    )
                    window_counts[acc_id_row] += 1
                    window_sums[acc_id_row] += float(amt_row)
                    if ev_epoch >= st.last_ts_epoch:
                        st.last_country = str(country_row)
                        st.last_ts_epoch = ev_epoch
            for acc_id_row, st in account_states.items():
                st.timeline.sort(key=lambda e: (e.event_epoch, e.tx_id))
                st.pruned_tx_count = max(0, st.tx_count - window_counts[acc_id_row])
                st.pruned_amount_sum_usd = max(0.0, st.amount_sum_usd - window_sums[acc_id_row])

        seen_in_run: set[str] = set()
        consecutive_idle = 0
        while True:
            if stop_event is not None and stop_event.is_set():
                break
            batch = broker.poll(config.tx_topic, max_messages=batch_size)
            if not batch:
                consecutive_idle += 1
                idle_polls_observed += 1
                if not continuous and consecutive_idle >= max(1, max_idle_polls):
                    break
                if continuous:
                    if stop_event is not None:
                        if stop_event.wait(idle_sleep_seconds):
                            break
                    elif max_idle_polls > 0 and consecutive_idle >= max_idle_polls:
                        break
                    else:
                        time.sleep(idle_sleep_seconds)
                else:
                    time.sleep(idle_sleep_seconds)
                continue
            consecutive_idle = 0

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

                # 2. Idempotencia estricta indexada por PK en SQLite + caché de corrida (sin cargar todo el histórico)
                if tx.tx_id in seen_in_run or conn.execute(
                    "SELECT 1 FROM transactions_ledger WHERE tx_id = ? LIMIT 1", (tx.tx_id,)
                ).fetchone() is not None:
                    duplicates_skipped += 1
                    latencies_ms.append((time.perf_counter_ns() - proc_ns) / 1_000_000.0)
                    continue

                # 2b. Protección contra clock-skew futuro (un evento futuro corrupto o falsificado jamás debe adelantar el watermark)
                msg_ref_utc = fixed_ref_utc if fixed_ref_utc is not None else datetime.now(timezone.utc)
                max_allowed_future_ts = msg_ref_utc + timedelta(seconds=effective_max_skew)
                if tx.event_ts > max_allowed_future_ts:
                    skew_s = (tx.event_ts - msg_ref_utc).total_seconds()
                    dlq_routed += 1
                    reason = f"FUTURE_EVENT_SKEW ({skew_s:.1f}s > {effective_max_skew}s)"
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

                seen_in_run.add(tx.tx_id)
                unique_processed += 1
                if is_late:
                    late_accepted += 1

                # 4. Evaluación stateful en línea temporal event-time (alta y retiro retroactivo de reglas en sufijo afectado)
                state = account_states[tx.account_id]
                risk_score, rules, severity, retroactive_updates = _evaluate_fraud_rules(
                    state=state,
                    amount_usd=tx.amount_usd,
                    mcc=tx.merchant_category,
                    country=tx.country,
                    event_epoch=tx.event_ts.timestamp(),
                    config=config,
                    tx_id=tx.tx_id,
                )
                is_flagged = 1 if risk_score >= 35 else 0
                rules_str = ",".join(rules)
                token_sha = hash_token_sha256(tx.card_token)

                # Precisión / Recall calculados SOLO sobre eventos explícitamente etiquetados ('normal' o 'fraud')
                if tx.synthetic_label in {"normal", "fraud"}:
                    is_actual_fraud = tx.synthetic_label == "fraud"
                    if is_flagged and is_actual_fraud:
                        tp += 1
                    elif is_flagged and not is_actual_fraud:
                        fp += 1
                    elif not is_flagged and is_actual_fraud:
                        fn += 1
                    else:
                        tn += 1
                else:
                    unlabeled_count += 1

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

                new_delta_rows.append(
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
                        "synthetic_label": tx.synthetic_label,
                    }
                )

                if is_flagged:
                    alerts_generated += 1
                    for rname in rules:
                        alerts_by_rule[rname] += 1
                    idemp_key = f"alert:{tx.tx_id}:{rules_str}"
                    alert_payload_str = json.dumps(
                        {
                            "idempotency_key": idemp_key,
                            "tx_id": tx.tx_id,
                            "account_id": tx.account_id,
                            "risk_score": risk_score,
                            "severity": severity,
                            "rules": rules,
                            "amount_usd": tx.amount_usd,
                        },
                        sort_keys=True,
                    )
                    conn.execute(
                        """
                        INSERT INTO alert_outbox (
                            idempotency_key, tx_id, topic, partition_key, payload_json, status, created_utc
                        ) VALUES (?, ?, ?, ?, ?, 'PENDING', ?)
                        ON CONFLICT(idempotency_key) DO NOTHING
                        """,
                        (idemp_key, tx.tx_id, config.alerts_topic, tx.account_id, alert_payload_str, now_utc),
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

                # Corrección retroactiva completa (agrega reglas nuevas Y retira reglas obsoletas) sobre el sufijo afectado
                for retro_tx_id, new_r_score, new_r_rules, new_r_sev in retroactive_updates:
                    rrow = conn.execute(
                        """
                        SELECT account_id, country, merchant_category, amount_usd,
                               is_flagged_fraud, triggered_rules, event_ts
                        FROM transactions_ledger
                        WHERE tx_id = ?
                        """,
                        (retro_tx_id,),
                    ).fetchone()
                    if rrow is None:
                        continue
                    r_acc, r_cty, r_mcc, r_amt, old_flagged, old_rules_str, r_ev_ts = rrow
                    old_rules_set = {x for x in str(old_rules_str or "").split(",") if x}
                    new_rules_set = set(new_r_rules)
                    new_r_flagged = 1 if new_r_score >= 35 else 0
                    new_r_rules_str = ",".join(new_r_rules)

                    conn.execute(
                        """
                        UPDATE transactions_ledger
                        SET risk_score = ?, is_flagged_fraud = ?, triggered_rules = ?
                        WHERE tx_id = ?
                        """,
                        (new_r_score, new_r_flagged, new_r_rules_str, retro_tx_id),
                    )
                    # Actualizar también filas en memoria del lote actual para consistencia inmediata en Delta/Warehouse
                    for drow in new_delta_rows:
                        if drow["tx_id"] == retro_tx_id:
                            drow["risk_score"] = new_r_score
                            drow["is_flagged_fraud"] = new_r_flagged
                            drow["triggered_rules"] = new_r_rules_str
                    for lrow in new_ledger_rows:
                        if lrow["tx_id"] == retro_tx_id:
                            lrow["risk_score"] = new_r_score
                            lrow["is_flagged_fraud"] = new_r_flagged
                            lrow["triggered_rules"] = new_r_rules_str

                    for added_r in new_rules_set - old_rules_set:
                        alerts_by_rule[added_r] += 1
                    for removed_r in old_rules_set - new_rules_set:
                        alerts_by_rule[removed_r] = max(0, alerts_by_rule[removed_r] - 1)
                        if alerts_by_rule[removed_r] == 0:
                            alerts_by_rule.pop(removed_r, None)

                    if new_r_flagged:
                        if not int(old_flagged):
                            alerts_generated += 1
                        conn.execute(
                            """
                            INSERT INTO fraud_alerts (
                                tx_id, account_id, country, merchant_category, amount_usd,
                                risk_score, severity, triggered_rules, event_ts, detected_utc
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(tx_id) DO UPDATE SET
                                risk_score = excluded.risk_score,
                                severity = excluded.severity,
                                triggered_rules = excluded.triggered_rules,
                                detected_utc = excluded.detected_utc
                            """,
                            (
                                retro_tx_id,
                                r_acc,
                                r_cty,
                                r_mcc,
                                float(r_amt),
                                new_r_score,
                                new_r_sev,
                                new_r_rules_str,
                                r_ev_ts,
                                now_utc,
                            ),
                        )
                        conn.execute(
                            "DELETE FROM alert_outbox WHERE tx_id = ? AND status = 'PENDING'",
                            (retro_tx_id,),
                        )
                        retro_idemp = f"alert:{retro_tx_id}:{new_r_rules_str}"
                        retro_payload = json.dumps(
                            {
                                "idempotency_key": retro_idemp,
                                "tx_id": retro_tx_id,
                                "account_id": r_acc,
                                "risk_score": new_r_score,
                                "severity": new_r_sev,
                                "rules": new_r_rules,
                                "amount_usd": float(r_amt),
                            },
                            sort_keys=True,
                        )
                        conn.execute(
                            """
                            INSERT INTO alert_outbox (
                                idempotency_key, tx_id, topic, partition_key, payload_json, status, created_utc
                            ) VALUES (?, ?, ?, ?, ?, 'PENDING', ?)
                            ON CONFLICT(idempotency_key) DO NOTHING
                            """,
                            (retro_idemp, retro_tx_id, config.alerts_topic, r_acc, retro_payload, now_utc),
                        )
                        new_alert_rows = [a for a in new_alert_rows if a["tx_id"] != retro_tx_id]
                        new_alert_rows.append(
                            {
                                "tx_id": retro_tx_id,
                                "account_id": r_acc,
                                "country": r_cty,
                                "merchant_category": r_mcc,
                                "amount_usd": float(r_amt),
                                "risk_score": new_r_score,
                                "severity": new_r_sev,
                                "triggered_rules": new_r_rules_str,
                                "event_ts": r_ev_ts,
                                "detected_utc": now_utc,
                            }
                        )
                    else:
                        if int(old_flagged):
                            alerts_generated = max(0, alerts_generated - 1)
                        conn.execute("DELETE FROM fraud_alerts WHERE tx_id = ?", (retro_tx_id,))
                        conn.execute(
                            "DELETE FROM alert_outbox WHERE tx_id = ? AND status = 'PENDING'",
                            (retro_tx_id,),
                        )
                        new_alert_rows = [a for a in new_alert_rows if a["tx_id"] != retro_tx_id]

                latencies_ms.append((time.perf_counter_ns() - proc_ns) / 1_000_000.0)

        # Escritura Delta Lake incremental (solo las filas nuevas del lote, sin re-leer todo el ledger)
        delta_ver = _write_delta_ledger(config.delta_ledger_dir, new_delta_rows, incremental=True)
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
        rq = _compute_rule_metrics(tp, fp, fn, tn, unlabeled=unlabeled_count)

        total_ledger_rows = int(conn.execute("SELECT COUNT(*) FROM transactions_ledger").fetchone()[0])
        max_ev_str = conn.execute("SELECT COALESCE(MAX(event_ts), '') FROM transactions_ledger").fetchone()[0]
        conn.execute(
            """
            INSERT INTO engine_checkpoints (checkpoint_id, updated_utc, max_event_ts, delta_version, total_ledger_rows)
            VALUES (?, ?, ?, ?, ?)
            """,
            (run_id, datetime.now(timezone.utc).isoformat(), str(max_ev_str), delta_ver, total_ledger_rows),
        )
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

    # 1. Confirmar offsets de Kafka tras persistir SQLite + outbox + Delta + Warehouse
    broker.commit()
    # 2. Publicar alertas desde outbox transaccional idempotente (nunca antes de persistir!)
    outbox_published = flush_alert_outbox(config.warehouse_db_path, broker)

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
        outbox_published=outbox_published,
        idle_polls_observed=idle_polls_observed,
    )


def _read_active_delta_rows(table_dir: Path) -> tuple[int, list[dict[str, Any]]]:
    """Reconstruye todas las filas activas leyendo _delta_log/*.json (soporta appends incrementales y merges)."""
    delta_dir = table_dir / "_delta_log"
    logs = sorted(delta_dir.glob("*.json")) if delta_dir.exists() else []
    if not logs:
        raise FileNotFoundError(f"Ledger Delta Lake no encontrado en: {table_dir}")
    active: dict[str, str] = {}
    last_ver = 0
    for lp in logs:
        last_ver = int(lp.stem)
        for ln in lp.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            act = json.loads(ln)
            if "remove" in act:
                active.pop(act["remove"]["path"], None)
            if "add" in act:
                p = act["add"]["path"]
                active[p] = p
    by_tx: dict[str, dict[str, Any]] = {}
    for rel_p in active.values():
        part_rows = pq.read_table(safe_subpath(table_dir, *rel_p.split("/"))).to_pylist()
        for r in part_rows:
            by_tx[str(r["tx_id"])] = r
    rows = list(by_tx.values())
    rows.sort(key=lambda r: (r["event_ts"], r["tx_id"]))
    return last_ver, rows


def reprocess_from_delta_ledger(
    config: FintechConfig,
    *,
    restore_mode: str = "full_replace",
) -> ReprocessReport:
    """Re-procesa el ledger Delta Lake (`full_replace` elimina huérfanos en destino y verifica set de IDs; `incremental_merge` preserva previos)."""
    if restore_mode not in {"full_replace", "incremental_merge"}:
        raise ValueError(f"restore_mode inválido: '{restore_mode}'. Use 'full_replace' o 'incremental_merge'.")
    table_dir = safe_subpath(config.delta_ledger_dir, "transactions_hist")
    delta_ver, rows = _read_active_delta_rows(table_dir)
    expected_tx_ids = {str(r["tx_id"]) for r in rows}

    account_states: dict[str, AccountKeyedState] = defaultdict(AccountKeyedState)
    now_utc = datetime.now(timezone.utc).isoformat()
    recomputed_alerts = 0
    recomputed_alert_rows: list[dict[str, Any]] = []
    recomputed_ledger_rows: list[dict[str, Any]] = []

    config.warehouse_db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(_open_sqlite(config.warehouse_db_path)) as conn:
        conn.executescript(SERVING_SCHEMA)
        conn.execute("DELETE FROM fraud_alerts")
        if restore_mode == "full_replace":
            conn.execute("DELETE FROM transactions_ledger")
        for r in rows:
            ev_ts = datetime.fromisoformat(str(r["event_ts"]).replace("Z", "+00:00"))
            score, rules, severity, _ = _evaluate_fraud_rules(
                state=account_states[r["account_id"]],
                amount_usd=float(r["amount_usd"]),
                mcc=str(r["merchant_category"]),
                country=str(r["country"]),
                event_epoch=ev_ts.timestamp(),
                config=config,
                tx_id=str(r["tx_id"]),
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
        actual_ids = {str(r[0]) for r in conn.execute("SELECT tx_id FROM transactions_ledger").fetchall()}
        if restore_mode == "full_replace" and actual_ids != expected_tx_ids:
            conn.rollback()
            raise RuntimeError(
                f"Inconsistencia de restauración full_replace: destino={len(actual_ids)} != snapshot={len(expected_tx_ids)}"
            )
        ledger_cnt = len(actual_ids)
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
