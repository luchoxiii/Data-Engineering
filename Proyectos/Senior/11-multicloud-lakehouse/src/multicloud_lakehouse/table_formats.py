"""Motor de formatos abiertos interoperables: Apache Parquet + Delta Lake + Apache Iceberg v2 (UniForm)."""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .security import sha256_file

try:
    import orjson as _orjson
except (ImportError, OSError):  # pragma: no cover - fallback a json stdlib
    _orjson = None


@dataclass(frozen=True)
class OpenTableCommit:
    table_name: str
    layer: str
    version: int
    snapshot_id: int
    row_count: int
    parquet_file: str
    parquet_bytes: int
    content_sha256: str
    delta_log_path: str | None
    iceberg_metadata_path: str | None
    idempotent_noop: bool


def _arrow_type_to_iceberg(arrow_type: pa.DataType) -> str:
    if pa.types.is_integer(arrow_type):
        return "long"
    if pa.types.is_floating(arrow_type):
        return "double"
    if pa.types.is_boolean(arrow_type):
        return "boolean"
    return "string"


def _compute_canonical_sha256(table: pa.Table) -> str:
    """Calcula un hash determinístico del contenido lógico ordenado de la tabla Arrow."""
    rows = table.to_pylist()
    if _orjson is not None:
        try:
            canonical = _orjson.dumps(rows, option=_orjson.OPT_SORT_KEYS)
            return hashlib.sha256(canonical).hexdigest()
        except TypeError:
            pass
    canonical = json.dumps(rows, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _load_latest_state(table_dir: Path) -> dict[str, Any] | None:
    state_file = table_dir / "_table_state.json"
    if not state_file.exists():
        return None
    try:
        data = json.loads(state_file.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, RecursionError) as exc:
        raise ValueError(f"Estado de tabla JSON corrupto o demasiado profundo (CWE-674) en '{state_file.name}': {type(exc).__name__}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"Estado de tabla JSON inválido en '{state_file.name}'.")
    return data


def write_open_table(
    table_dir: Path,
    table_name: str,
    layer: str,
    arrow_table: pa.Table,
    format_mode: str = "both",
    partition_columns: tuple[str, ...] = (),
) -> OpenTableCommit:
    """Escribe Parquet Snappy una sola vez y emite metadatos Delta Lake y/o Apache Iceberg v2.

    Es estrictamente idempotente: si el hash lógico de los datos coincide con la última versión
    confirmada, evita crear archivos Parquet o snapshots duplicados.
    """
    table_dir.mkdir(parents=True, exist_ok=True)
    data_dir = table_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    content_hash = _compute_canonical_sha256(arrow_table)
    prev_state = _load_latest_state(table_dir)

    if (
        prev_state is not None
        and prev_state.get("content_sha256") == content_hash
        and prev_state.get("format_mode") == format_mode
    ):
        return OpenTableCommit(
            table_name=table_name,
            layer=layer,
            version=int(prev_state["version"]),
            snapshot_id=int(prev_state["snapshot_id"]),
            row_count=int(prev_state["row_count"]),
            parquet_file=str(prev_state["parquet_file"]),
            parquet_bytes=int(prev_state["parquet_bytes"]),
            content_sha256=content_hash,
            delta_log_path=prev_state.get("delta_log_path"),
            iceberg_metadata_path=prev_state.get("iceberg_metadata_path"),
            idempotent_noop=True,
        )

    new_version = 0 if prev_state is None else int(prev_state["version"]) + 1
    now_ms = int(time.time() * 1000)
    snapshot_id = now_ms * 1000 + new_version
    table_uuid = prev_state["table_uuid"] if prev_state else str(uuid.uuid4())
    prev_delta_parquet = prev_state.get("delta_parquet_file") if prev_state else None
    prev_delta_version = prev_state.get("delta_version") if prev_state else None

    rel_parquet = f"data/part-{new_version:05d}-{content_hash[:12]}.snappy.parquet"
    parquet_path = table_dir / rel_parquet
    pq.write_table(arrow_table, parquet_path, compression="snappy")
    parquet_bytes = parquet_path.stat().st_size
    file_sha = sha256_file(parquet_path)

    delta_log_str: str | None = None
    delta_version_written: int | None = int(prev_delta_version) if prev_delta_version is not None else None
    delta_parquet_written: str | None = str(prev_delta_parquet) if prev_delta_parquet else None
    iceberg_meta_str: str | None = None

    # 1. Metadatos Delta Lake (_delta_log/0000000000000000000N.json contiguo desde versión 0)
    if format_mode in ("both", "delta"):
        delta_dir = table_dir / "_delta_log"
        delta_dir.mkdir(parents=True, exist_ok=True)
        existing_delta_logs = sorted(delta_dir.glob("*.json"))
        has_prior_delta = bool(existing_delta_logs)
        next_delta_version = 0 if not has_prior_delta else (
            (int(prev_delta_version) + 1) if prev_delta_version is not None else len(existing_delta_logs)
        )
        commit_path = delta_dir / f"{next_delta_version:020d}.json"
        schema_json = json.dumps(
            {
                "type": "struct",
                "fields": [
                    {
                        "name": f.name,
                        "type": _arrow_type_to_iceberg(f.type),
                        "nullable": f.nullable,
                        "metadata": {},
                    }
                    for f in arrow_table.schema
                ],
            }
        )
        actions: list[dict[str, Any]] = [
            {
                "commitInfo": {
                    "timestamp": now_ms,
                    "operation": "WRITE" if not has_prior_delta else "MERGE_OVERWRITE",
                    "engineInfo": "multicloud-lakehouse-uniform/0.1.0",
                    "operationMetrics": {
                        "numOutputRows": str(arrow_table.num_rows),
                        "numOutputBytes": str(parquet_bytes),
                    },
                }
            }
        ]
        if not has_prior_delta:
            actions.append({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
            delta_cfg: dict[str, str] = {
                "delta.universalFormat.enabledFormats": "iceberg" if format_mode == "both" else "",
            }
            if partition_columns:
                delta_cfg["lakehouse.logicalPartitionColumns"] = ",".join(partition_columns)
            actions.append(
                {
                    "metaData": {
                        "id": table_uuid,
                        "name": f"{layer}.{table_name}",
                        "format": {"provider": "parquet", "options": {}},
                        "schemaString": schema_json,
                        "partitionColumns": [],
                        "configuration": delta_cfg,
                        "createdTime": now_ms,
                    }
                }
            )
        if has_prior_delta and prev_delta_parquet:
            actions.append(
                {
                    "remove": {
                        "path": prev_delta_parquet,
                        "deletionTimestamp": now_ms,
                        "dataChange": True,
                    }
                }
            )
        actions.append(
            {
                "add": {
                    "path": rel_parquet,
                    "partitionValues": {},
                    "size": parquet_bytes,
                    "modificationTime": now_ms,
                    "dataChange": True,
                    "stats": json.dumps({"numRecords": arrow_table.num_rows, "sha256": file_sha}),
                }
            }
        )
        commit_path.write_text("\n".join(json.dumps(a) for a in actions) + "\n", encoding="utf-8")
        delta_log_str = commit_path.relative_to(table_dir).as_posix()
        delta_version_written = next_delta_version
        delta_parquet_written = rel_parquet

    # 2. Metadatos Apache Iceberg v2 (metadata/vN.metadata.json apuntando al mismo Parquet)
    if format_mode in ("both", "iceberg"):
        meta_dir = table_dir / "metadata"
        meta_dir.mkdir(parents=True, exist_ok=True)
        prev_snapshots: list[dict[str, Any]] = []
        if prev_state and prev_state.get("iceberg_metadata_path"):
            prev_meta_file = table_dir / str(prev_state["iceberg_metadata_path"])
            if prev_meta_file.exists():
                try:
                    prev_meta_obj = json.loads(prev_meta_file.read_text(encoding="utf-8"))
                except (json.JSONDecodeError, RecursionError) as exc:
                    raise ValueError(
                        f"Metadatos Iceberg corruptos o demasiado profundos (CWE-674) en '{prev_meta_file.name}': {type(exc).__name__}"
                    ) from exc
                prev_snapshots = prev_meta_obj.get("snapshots", []) if isinstance(prev_meta_obj, dict) else []

        iceberg_fields = [
            {
                "id": idx + 1,
                "name": f.name,
                "required": not f.nullable,
                "type": _arrow_type_to_iceberg(f.type),
            }
            for idx, f in enumerate(arrow_table.schema)
        ]
        field_id_by_name = {f["name"]: f["id"] for f in iceberg_fields}
        partition_fields: list[dict[str, Any]] = []
        for idx, col in enumerate(partition_columns):
            if col not in field_id_by_name:
                raise ValueError(f"Columna de partición Iceberg '{col}' no existe en el esquema de '{table_name}'.")
            partition_fields.append(
                {
                    "source-id": field_id_by_name[col],
                    "field-id": 1000 + idx,
                    "name": col,
                    "transform": "identity",
                }
            )
        new_snapshot = {
            "snapshot-id": snapshot_id,
            "parent-snapshot-id": prev_snapshots[-1]["snapshot-id"] if prev_snapshots else None,
            "sequence-number": new_version + 1,
            "timestamp-ms": now_ms,
            "summary": {
                "operation": "overwrite" if new_version > 0 else "append",
                "total-records": str(arrow_table.num_rows),
                "total-files-size": str(parquet_bytes),
                "content-sha256": content_hash,
            },
            "data-files": [
                {
                    "file-path": rel_parquet,
                    "file-format": "PARQUET",
                    "record-count": arrow_table.num_rows,
                    "file-size-in-bytes": parquet_bytes,
                }
            ],
        }
        iceberg_doc = {
            "format-version": 2,
            "table-uuid": table_uuid,
            "location": table_dir.as_posix(),
            "last-sequence-number": new_version + 1,
            "last-updated-ms": now_ms,
            "last-column-id": len(iceberg_fields),
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": iceberg_fields}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": partition_fields}],
            "properties": {
                "write.format.default": "parquet",
                "write.parquet.compression-codec": "snappy",
                "interoperability.mode": format_mode,
            },
            "current-snapshot-id": snapshot_id,
            "snapshots": [*prev_snapshots, new_snapshot],
        }
        meta_path = meta_dir / f"v{new_version + 1}.metadata.json"
        meta_path.write_text(json.dumps(iceberg_doc, indent=2), encoding="utf-8")
        iceberg_meta_str = meta_path.relative_to(table_dir).as_posix()

    state_doc = {
        "table_uuid": table_uuid,
        "table_name": table_name,
        "layer": layer,
        "version": new_version,
        "snapshot_id": snapshot_id,
        "row_count": arrow_table.num_rows,
        "parquet_file": rel_parquet,
        "parquet_bytes": parquet_bytes,
        "content_sha256": content_hash,
        "format_mode": format_mode,
        "delta_log_path": delta_log_str,
        "delta_version": delta_version_written,
        "delta_parquet_file": delta_parquet_written,
        "iceberg_metadata_path": iceberg_meta_str,
        "version_history": [
            *(prev_state.get("version_history", []) if prev_state else []),
            {"version": new_version, "snapshot_id": snapshot_id, "parquet_file": rel_parquet, "row_count": arrow_table.num_rows},
        ],
    }
    (table_dir / "_table_state.json").write_text(json.dumps(state_doc, indent=2), encoding="utf-8")

    return OpenTableCommit(
        table_name=table_name,
        layer=layer,
        version=new_version,
        snapshot_id=snapshot_id,
        row_count=arrow_table.num_rows,
        parquet_file=rel_parquet,
        parquet_bytes=parquet_bytes,
        content_sha256=content_hash,
        delta_log_path=delta_log_str,
        iceberg_metadata_path=iceberg_meta_str,
        idempotent_noop=False,
    )


def read_open_table_version(table_dir: Path, version: int | None = None) -> pa.Table:
    """Lee la última versión o una versión histórica (Time Travel) de una tabla Delta/Iceberg."""
    state = _load_latest_state(table_dir)
    if state is None:
        raise FileNotFoundError(f"Tabla Lakehouse no inicializada en: {table_dir}")
    history = state.get("version_history", [])
    if version is None:
        rel_file = state["parquet_file"]
    else:
        matches = [h for h in history if int(h["version"]) == version]
        if not matches:
            raise ValueError(f"Versión Time Travel {version} no encontrada en {table_dir.name}.")
        rel_file = matches[-1]["parquet_file"]
    return pq.read_table(table_dir / rel_file)


def evaluate_delta_vs_iceberg() -> list[dict[str, object]]:
    """Matriz estructurada de decisión técnica Delta Lake vs Apache Iceberg v2 vs UniForm/XTable."""
    return [
        {
            "workload": "Databricks-centric ACID + Streaming + ML Feature Store",
            "recommended_format": "delta_lake",
            "lock_in_risk": "low_medium",
            "rationale": "Liquid Clustering, Photon y Z-Order nativos maximizan throughput en Databricks.",
        },
        {
            "workload": "Multi-Engine Open Analytics (BigQuery + Snowflake + Trino + Spark)",
            "recommended_format": "apache_iceberg_v2",
            "lock_in_risk": "minimal",
            "rationale": "Hidden Partitioning, Partition Evolution y soporte nativo de primera clase en todos los motores.",
        },
        {
            "workload": "Enterprise Multi-Cloud Lakehouse (AWS + Azure + GCP con múltiples motores)",
            "recommended_format": "hybrid_uniform_delta_iceberg",
            "lock_in_risk": "minimal",
            "rationale": "Cero duplicación de archivos Parquet físicos; expone metadatos Delta e Iceberg v2 en paralelo.",
        },
    ]
