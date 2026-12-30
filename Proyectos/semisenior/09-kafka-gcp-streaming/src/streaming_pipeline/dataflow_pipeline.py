"""Pipeline productivo de streaming en Apache Beam / Google Cloud Dataflow (Pub/Sub -> BigQuery + DLQ).

Buenas prácticas reales para DataflowRunner (GCP):
- Clases `DoFn` definidas a nivel de módulo (serializables/picklables sin closures externos).
- `SetupOptions.save_main_session = True` y soporte de Service Account de mínimo privilegio (`service_account_email`).
- Redacción de PII/tokens antes de publicar hacia DLQ.
- Ventanas Tumbling con `AfterWatermark(late=AfterCount(1))` y `window_emitted_utc` para deduplicación en BigQuery.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from .config import StreamingConfig
from .schema import EventValidationError, parse_and_validate_event
from .security import dumps_json_bytes, redact_pii_payload

BQ_EVENTS_SCHEMA = (
    "event_id:STRING,event_type:STRING,order_id:STRING,customer_id:STRING,"
    "store_id:STRING,region:STRING,currency:STRING,amount:FLOAT64,"
    "event_ts:TIMESTAMP,window_start_utc:TIMESTAMP,ingested_utc:TIMESTAMP"
)

BQ_WINDOWS_SCHEMA = (
    "window_start_utc:TIMESTAMP,region:STRING,currency:STRING,event_count:INT64,"
    "total_amount:FLOAT64,window_emitted_utc:TIMESTAMP"
)

try:
    import apache_beam as _beam
    from apache_beam import pvalue as _pvalue, window as _window

    _DoFnBase: type = _beam.DoFn
except ImportError:  # pragma: no cover - apache-beam es dependencia opcional [gcp]
    _beam = None  # type: ignore[assignment]
    _pvalue = None  # type: ignore[assignment]
    _window = None  # type: ignore[assignment]
    _DoFnBase = object


class ValidateAndRouteDoFn(_DoFnBase):  # type: ignore[misc]
    """DoFn de nivel superior (picklable en DataflowRunner) que valida contrato y enruta DLQ redactada."""

    DLQ_TAG = "dlq"

    def __init__(self, max_event_bytes: int = 65536) -> None:
        self.max_event_bytes = max_event_bytes

    def process(self, raw_bytes: bytes) -> Any:
        try:
            ev = parse_and_validate_event(raw_bytes, max_event_bytes=self.max_event_bytes)
            now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            yield _window.TimestampedValue(
                {
                    "event_id": ev.event_id,
                    "event_type": ev.event_type,
                    "order_id": ev.order_id,
                    "customer_id": ev.customer_id,
                    "store_id": ev.store_id,
                    "region": ev.region,
                    "currency": ev.currency,
                    "amount": float(ev.amount),
                    "event_ts": ev.event_ts_iso,
                    "ingested_utc": now_iso,
                },
                ev.event_ts.timestamp(),
            )
        except EventValidationError as exc:
            safe_raw = redact_pii_payload(raw_bytes.decode("utf-8", errors="replace")[:500])
            dlq_record = dumps_json_bytes(
                {
                    "error_reason": str(exc),
                    "raw_payload": safe_raw,
                    "failed_utc": datetime.now(timezone.utc).isoformat(),
                }
            )
            yield _pvalue.TaggedOutput(self.DLQ_TAG, dlq_record)


class FormatWindowMetricDoFn(_DoFnBase):  # type: ignore[misc]
    """DoFn de nivel superior (picklable) que formatea deltas de ventanas tumbling por región y moneda."""

    def process(
        self,
        element: tuple[tuple[str, str], tuple[int, float]],
        win: Any = (_beam.DoFn.WindowParam if _beam is not None else None),
    ) -> Any:
        (region, currency), (cnt, total_amt) = element
        yield {
            "window_start_utc": win.start.to_utc_datetime().strftime("%Y-%m-%dT%H:%M:%SZ"),
            "region": region,
            "currency": currency,
            "event_count": int(cnt),
            "total_amount": round(float(total_amt), 2),
            "window_emitted_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        }


def run_dataflow_streaming_job(
    config: StreamingConfig,
    runner: str = "DirectRunner",
) -> None:
    """Construye y lanza el pipeline Apache Beam para Google Cloud Dataflow."""
    try:
        import apache_beam as beam
        from apache_beam import window
        from apache_beam.options.pipeline_options import (
            GoogleCloudOptions,
            PipelineOptions,
            SetupOptions,
            StandardOptions,
            WorkerOptions,
        )
        from apache_beam.transforms.trigger import AccumulationMode, AfterCount, AfterWatermark
    except ImportError as exc:
        raise RuntimeError(
            "El pipeline Dataflow requiere `pip install -e .[gcp]` (apache-beam[gcp])."
        ) from exc

    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    options.view_as(StandardOptions).runner = runner
    options.view_as(SetupOptions).save_main_session = True

    gcp_opts = options.view_as(GoogleCloudOptions)
    gcp_opts.project = config.gcp.project_id
    gcp_opts.region = config.gcp.region
    gcp_opts.job_name = f"retail-streaming-{uuid.uuid4().hex[:8]}"
    gcp_opts.staging_location = f"gs://{config.gcp.staging_bucket}/staging"
    gcp_opts.temp_location = f"gs://{config.gcp.staging_bucket}/temp"
    if config.gcp.worker_service_account:
        gcp_opts.service_account_email = config.gcp.worker_service_account

    worker_opts = options.view_as(WorkerOptions)
    worker_opts.use_public_ips = False

    sub_path = f"projects/{config.gcp.project_id}/subscriptions/{config.gcp.pubsub_subscription}"
    dlq_topic_path = f"projects/{config.gcp.project_id}/topics/{config.gcp.pubsub_dlq_topic}"
    events_table = f"{config.gcp.project_id}:{config.gcp.bq_dataset}.{config.gcp.bq_events_table}"
    windows_table = f"{config.gcp.project_id}:{config.gcp.bq_dataset}.{config.gcp.bq_windows_table}"

    with beam.Pipeline(options=options) as p:
        raw_msgs = p | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=sub_path)
        routed = raw_msgs | "ValidateContract" >> beam.ParDo(
            ValidateAndRouteDoFn(max_event_bytes=config.max_event_bytes)
        ).with_outputs(ValidateAndRouteDoFn.DLQ_TAG, main="valid")

        # Rama 1: Mensajes inválidos -> Pub/Sub DLQ Topic (payload redactado de PII)
        _ = routed.dlq | "PublishDLQ" >> beam.io.WriteToPubSub(topic=dlq_topic_path)

        # Rama 2: Eventos válidos -> BigQuery Streaming Inserts
        _ = routed.valid | "WriteEventsBigQuery" >> beam.io.WriteToBigQuery(
            table=events_table,
            schema=BQ_EVENTS_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
        )

        # Rama 3: Ventanas Tumbling 60s con Allowed Lateness y modo DISCARDING (deltas no acumulativos)
        # para que WRITE_APPEND en BigQuery sea estrictamente aditivo y nunca duplique totales en late firings.
        _ = (
            routed.valid
            | "TumblingWindow1m"
            >> beam.WindowInto(
                window.FixedWindows(config.window_size_seconds),
                trigger=AfterWatermark(late=AfterCount(1)),
                accumulation_mode=AccumulationMode.DISCARDING,
                allowed_lateness=config.allowed_lateness_seconds,
            )
            | "KeyByRegionCurrency"
            >> beam.Map(lambda ev: ((ev["region"], ev["currency"]), (1, ev["amount"])))
            | "SumWindow"
            >> beam.CombinePerKey(
                lambda pairs: (sum(p[0] for p in pairs), sum(p[1] for p in pairs))
            )
            | "FormatWindowRow" >> beam.ParDo(FormatWindowMetricDoFn())
            | "WriteWindowsBigQuery"
            >> beam.io.WriteToBigQuery(
                table=windows_table,
                schema=BQ_WINDOWS_SCHEMA,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
            )
        )
