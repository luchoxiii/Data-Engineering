"""Contrato de datos común y registros de auditoría para ingesta multi-API."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class UnifiedRecord:
    record_id: str
    source_api: str
    endpoint: str
    entity_type: str
    entity_key: str
    metric_name: str
    metric_value: float
    unit: str
    event_timestamp: str
    extracted_at: str
    payload_json: str


@dataclass(frozen=True)
class ConnectorExtractResult:
    source_api: str
    endpoint: str
    records: list[UnifiedRecord]
    pages_fetched: int


@dataclass(frozen=True)
class IngestionRunStatus:
    run_id: str
    source_api: str
    endpoint: str
    status: str  # "SUCCESS" o "FAILED"
    pages_fetched: int
    records_extracted: int
    records_loaded: int
    started_at: str
    finished_at: str
    duration_seconds: float
    error_message: str | None = None
