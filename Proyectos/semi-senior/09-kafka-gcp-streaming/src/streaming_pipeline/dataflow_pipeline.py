"""Pipeline productivo de streaming en Apache Beam / Google Cloud Dataflow (Pub/Sub -> BigQuery + DLQ)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from .config import StreamingConfig
from .schema import EventValidationError, parse_and_validate_event

BQ_EVENTS_SCHEMA = (
    "event_id:STRING,event_type:STRING,order_id:STRING,customer_id:STRING,"
    "store_id:STRING,region:STRING,currency:STRING,amount:FLOAT64,"
    "event_ts:TIMESTAMP,window_start_utc:TIMESTAMP,ingested_utc:TIMESTAMP"
)

BQ_WINDOWS_SCHEMA = (
    "window_start_utc:TIMESTAMP,region:STRING,event_count:INT64,total_amount:FLOAT64"
)


def run_dataflow_streaming_job(
    config: StreamingConfig,
    runner: str = "DirectRunner",
) -> None:
    """Construye y lanza el pipeline Apache Beam para Google Cloud Dataflow."""
    try:
        import apache_beam as beam
        from apache_beam import pvalue, window
        from apache_beam.options.pipeline_options import GoogleCloudOptions, PipelineOptions, StandardOptions
        from apache_beam.transforms.trigger import AccumulationMode, AfterWatermark
    except ImportError as exc:
        raise RuntimeError(
            "El pipeline Dataflow requiere `pip install -e .[gcp]` (apache-beam[gcp])."
        ) from exc

    class ValidateAndRouteDoFn(beam.DoFn):
        DLQ_TAG = "dlq"

        def process(self, raw_bytes: bytes) -> Any:
            try:
                ev = parse_and_validate_event(raw_bytes, max_event_bytes=config.max_event_bytes)
                now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                yield window.TimestampedValue(
                    {
                        "event_id": ev.event_id,
                        "event_type": ev.event_type,
                        "order_id": ev.order_id,
                        "customer_id": ev.customer_id,
                        "store_id": ev.store_id,
                        "region": ev.region,
                        "currency": ev.currency,
                        "amount": ev.amount,
                        "event_ts": ev.event_ts_iso,
                        "ingested_utc": now_iso,
                    },
                    ev.event_ts.timestamp(),
                )
            except EventValidationError as exc:
                dlq_record = json.dumps(
                    {
                        "error_reason": str(exc),
                        "raw_payload": raw_bytes.decode("utf-8", errors="replace")[:500],
                        "failed_utc": datetime.now(timezone.utc).isoformat(),
                    }
                ).encode("utf-8")
                yield pvalue.TaggedOutput(self.DLQ_TAG, dlq_record)

    class FormatWindowMetricDoFn(beam.DoFn):
        def process(
            self,
            element: tuple[str, tuple[int, float]],
            win: Any = beam.DoFn.WindowParam,
        ) -> Any:
            region, (cnt, total_amt) = element
            yield {
                "window_start_utc": win.start.to_utc_datetime().strftime("%Y-%m-%dT%H:%M:%SZ"),
                "region": region,
                "event_count": int(cnt),
                "total_amount": round(float(total_amt), 2),
            }

    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    options.view_as(StandardOptions).runner = runner
    gcp_opts = options.view_as(GoogleCloudOptions)
    gcp_opts.project = config.gcp.project_id
    gcp_opts.region = config.gcp.region
    gcp_opts.staging_location = f"gs://{config.gcp.staging_bucket}/staging"
    gcp_opts.temp_location = f"gs://{config.gcp.staging_bucket}/temp"

    sub_path = f"projects/{config.gcp.project_id}/subscriptions/{config.gcp.pubsub_subscription}"
    dlq_topic_path = f"projects/{config.gcp.project_id}/topics/{config.gcp.pubsub_dlq_topic}"
    events_table = f"{config.gcp.project_id}:{config.gcp.bq_dataset}.{config.gcp.bq_events_table}"
    windows_table = f"{config.gcp.project_id}:{config.gcp.bq_dataset}.{config.gcp.bq_windows_table}"

    with beam.Pipeline(options=options) as p:
        raw_msgs = p | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=sub_path)
        routed = raw_msgs | "ValidateContract" >> beam.ParDo(ValidateAndRouteDoFn()).with_outputs(
            ValidateAndRouteDoFn.DLQ_TAG, main="valid"
        )

        # Rama 1: Mensajes inválidos -> Pub/Sub DLQ Topic
        _ = routed.dlq | "PublishDLQ" >> beam.io.WriteToPubSub(topic=dlq_topic_path)

        # Rama 2: Eventos válidos -> BigQuery Streaming Inserts
        _ = routed.valid | "WriteEventsBigQuery" >> beam.io.WriteToBigQuery(
            table=events_table,
            schema=BQ_EVENTS_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
            method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
        )

        # Rama 3: Ventanas Tumbling 60s con Allowed Lateness -> BigQuery Window Metrics
        _ = (
            routed.valid
            | "TumblingWindow1m"
            >> beam.WindowInto(
                window.FixedWindows(config.window_size_seconds),
                trigger=AfterWatermark(),
                accumulation_mode=AccumulationMode.ACCUMULATING,
                allowed_lateness=config.allowed_lateness_seconds,
            )
            | "KeyByRegion" >> beam.Map(lambda ev: (ev["region"], (1, ev["amount"])))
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
