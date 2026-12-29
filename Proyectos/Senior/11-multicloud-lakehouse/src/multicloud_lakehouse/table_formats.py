"""Motor de formatos abiertos interoperables: Apache Parquet + Delta Lake + Apache Iceberg v2 (UniForm) con commits coordinados."""

from __future__ import annotations

import hashlib
import json
import os
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

if sys.platform == "win32":
    import msvcrt
else:  # pragma: no cover - POSIX
    import fcntl

_INPROC_LOCKS_GUARD = threading.Lock()
_INPROC_LOCKS: dict[Path, threading.Lock] = {}


def _get_inproc_lock(target: Path) -> threading.Lock:
    key = target.resolve()
    with _INPROC_LOCKS_GUARD:
        lk = _INPROC_LOCKS.get(key)
        if lk is None:
            lk = threading.Lock()
            _INPROC_LOCKS[key] = lk
        return lk


def _try_acquire_os_lock(fd: int) -> bool:
    """Adquiere bloqueo exclusivo del kernel SO (no vence por tiempo mientras el proceso siga vivo)."""
    try:
        if sys.platform == "win32":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:  # pragma: no cover - POSIX
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _release_os_lock(fd: int) -> None:
    try:
        if sys.platform == "win32":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:  # pragma: no cover - POSIX
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestEntry,
    ManifestEntryStatus,
    write_manifest,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import BooleanType, DoubleType, LongType, NestedField, StringType

from .security import safe_subpath, sha256_file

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
    iceberg_manifest_list_path: str | None = None


def _arrow_type_to_iceberg_str(arrow_type: pa.DataType) -> str:
    if pa.types.is_integer(arrow_type):
        return "long"
    if pa.types.is_floating(arrow_type):
        return "double"
    if pa.types.is_boolean(arrow_type):
        return "boolean"
    return "string"


def _arrow_type_to_pyiceberg(arrow_type: pa.DataType) -> Any:
    if pa.types.is_integer(arrow_type):
        return LongType()
    if pa.types.is_floating(arrow_type):
        return DoubleType()
    if pa.types.is_boolean(arrow_type):
        return BooleanType()
    return StringType()


def _attach_parquet_field_ids(arrow_table: pa.Table) -> pa.Table:
    """Agrega PARQUET:field_id a cada columna para lectura nativa con lectores externos Iceberg v2."""
    new_fields = []
    for idx, field in enumerate(arrow_table.schema, start=1):
        meta = dict(field.metadata or {})
        meta[b"PARQUET:field_id"] = str(idx).encode("utf-8")
        new_fields.append(field.with_metadata(meta))
    return arrow_table.cast(pa.schema(new_fields))


def _atomic_write_text(target_path: Path, content: str) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        tmp_path.write_text(content, encoding="utf-8")
        os.replace(tmp_path, target_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _atomic_write_parquet(arrow_table: pa.Table, target_path: Path) -> int:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        pq.write_table(arrow_table, tmp_path, compression="snappy")
        with tmp_path.open("rb") as fh:
            verified = pq.read_table(fh)
            if verified.num_rows != arrow_table.num_rows:
                raise IOError(
                    f"Verificación readback Parquet inconsistente: {verified.num_rows} != {arrow_table.num_rows}"
                )
        os.replace(tmp_path, target_path)
        return target_path.stat().st_size
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


@contextmanager
def _commit_lock(table_dir: Path, timeout_seconds: float = 15.0, stale_seconds: float = 60.0) -> Iterator[None]:
    """Exclusión mutua cross-hilo y cross-proceso garantizada por lock del kernel SO + token de propiedad (nunca expira estando activo)."""
    _ = stale_seconds  # conservado por compatibilidad de firma; el lock del SO se libera automáticamente si el proceso muere
    table_dir.mkdir(parents=True, exist_ok=True)
    os_lock_path = table_dir / ".commit.flock"
    marker_path = table_dir / ".commit.lock"
    inproc = _get_inproc_lock(os_lock_path)
    if not inproc.acquire(timeout=timeout_seconds):
        raise TimeoutError(f"No se pudo adquirir lock intra-proceso en '{table_dir.name}' tras {timeout_seconds}s.")

    owner_token = f"{os.getpid()}:{uuid.uuid4().hex}"
    lock_fd: int | None = None
    try:
        deadline = time.monotonic() + timeout_seconds
        while True:
            try:
                lock_fd = os.open(str(os_lock_path), os.O_CREAT | os.O_RDWR)
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"No se pudo abrir archivo lock en '{table_dir.name}' tras {timeout_seconds}s.")
                time.sleep(0.01)
                continue
            if _try_acquire_os_lock(lock_fd):
                break
            os.close(lock_fd)
            lock_fd = None
            if time.monotonic() >= deadline:
                raise TimeoutError(f"No se pudo adquirir lock exclusivo SO en '{table_dir.name}' tras {timeout_seconds}s.")
            time.sleep(0.01)

        try:
            marker_path.write_text(owner_token, encoding="utf-8")
            yield
        finally:
            try:
                if marker_path.exists() and marker_path.read_text(encoding="utf-8").strip() == owner_token:
                    marker_path.unlink(missing_ok=True)
            except OSError:
                pass
            if lock_fd is not None:
                _release_os_lock(lock_fd)
                os.close(lock_fd)
    finally:
        inproc.release()


def _compute_canonical_sha256(
    table: pa.Table,
    partition_columns: tuple[str, ...] = (),
) -> str:
    """Calcula un hash UTF-8 determinístico idéntico con orjson o json stdlib (ensure_ascii=False)."""
    payload = {
        "schema": [
            {"name": f.name, "type": str(f.type), "nullable": f.nullable}
            for f in table.schema
        ],
        "partition_columns": list(partition_columns),
        "rows": table.to_pylist(),
    }
    if _orjson is not None:
        try:
            canonical = _orjson.dumps(payload, option=_orjson.OPT_SORT_KEYS)
            return hashlib.sha256(canonical).hexdigest()
        except TypeError:
            pass
    canonical = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _committed_artifacts_exist(
    resolved_dir: Path,
    prev_state: dict[str, Any],
    format_mode: str,
) -> bool:
    """Verifica que todos los artefactos físicos comprometidos (Parquet, Delta log, Iceberg metadata/manifest-list) existan."""
    pq_rel = prev_state.get("parquet_file")
    if not pq_rel:
        return False
    try:
        pq_path = safe_subpath(resolved_dir, *str(pq_rel).split("/"))
    except ValueError:
        return False
    if not pq_path.is_file() or pq_path.stat().st_size == 0:
        return False

    if format_mode in ("both", "delta"):
        d_rel = prev_state.get("delta_log_path")
        if not d_rel:
            return False
        try:
            d_path = safe_subpath(resolved_dir, *str(d_rel).split("/"))
        except ValueError:
            return False
        if not d_path.is_file():
            return False

    if format_mode in ("both", "iceberg"):
        m_rel = prev_state.get("iceberg_metadata_path")
        ml_rel = prev_state.get("iceberg_manifest_list_path")
        if not m_rel or not ml_rel:
            return False
        try:
            m_path = safe_subpath(resolved_dir, *str(m_rel).split("/"))
            ml_path = safe_subpath(resolved_dir, *str(ml_rel).split("/"))
        except ValueError:
            return False
        if not m_path.is_file() or not ml_path.is_file():
            return False

    return True


def _load_latest_state(table_dir: Path) -> dict[str, Any] | None:
    state_file = table_dir / "_table_state.json"
    if not state_file.exists():
        return None
    try:
        data = json.loads(state_file.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, RecursionError) as exc:
        raise ValueError(
            f"Estado de tabla JSON corrupto o demasiado profundo (CWE-674) en '{state_file.name}': {type(exc).__name__}"
        ) from exc
    if not isinstance(data, dict):
        raise ValueError(f"Estado de tabla JSON inválido en '{state_file.name}'.")
    return data


def _write_iceberg_v2_metadata(
    *,
    table_dir: Path,
    table_name: str,
    table_uuid: str,
    arrow_table: pa.Table,
    parquet_path: Path,
    parquet_bytes: int,
    new_version: int,
    snapshot_id: int,
    now_ms: int,
    content_hash: str,
    format_mode: str,
    partition_columns: tuple[str, ...],
    prev_meta_path: Path | None,
) -> tuple[str, str]:
    """Escribe manifest Avro, manifest-list Avro y vN.metadata.json conformes a Apache Iceberg v2."""
    resolved_dir = table_dir.resolve()
    meta_dir = resolved_dir / "metadata"
    meta_dir.mkdir(parents=True, exist_ok=True)

    prev_snapshots: list[dict[str, Any]] = []
    prev_snapshot_log: list[dict[str, Any]] = []
    prev_metadata_log: list[dict[str, Any]] = []
    if prev_meta_path is not None and prev_meta_path.exists():
        try:
            prev_meta_obj = json.loads(prev_meta_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, RecursionError) as exc:
            raise ValueError(
                f"Metadatos Iceberg corruptos o demasiado profundos (CWE-674) en '{prev_meta_path.name}': {type(exc).__name__}"
            ) from exc
        if isinstance(prev_meta_obj, dict):
            prev_snapshots = list(prev_meta_obj.get("snapshots", []))
            prev_snapshot_log = list(prev_meta_obj.get("snapshot-log", []))
            prev_metadata_log = list(prev_meta_obj.get("metadata-log", []))
            prev_metadata_log.append(
                {
                    "timestamp-ms": int(prev_meta_obj.get("last-updated-ms", now_ms)),
                    "metadata-file": prev_meta_path.resolve().as_posix(),
                }
            )

    nested_fields: list[NestedField] = []
    field_id_by_name: dict[str, int] = {}
    name_mapping: list[dict[str, Any]] = []
    for idx, f in enumerate(arrow_table.schema, start=1):
        # En PyIceberg, columnas requeridas vs opcionales: marcamos required=False para interoperabilidad flexible
        nested_fields.append(NestedField(field_id=idx, name=f.name, field_type=_arrow_type_to_pyiceberg(f.type), required=False))
        field_id_by_name[f.name] = idx
        name_mapping.append({"field-id": idx, "names": [f.name]})

    iceberg_schema = Schema(*nested_fields, schema_id=0)

    partition_fields: list[PartitionField] = []
    for idx, col in enumerate(partition_columns):
        if col not in field_id_by_name:
            raise ValueError(f"Columna de partición Iceberg '{col}' no existe en el esquema de '{table_name}'.")
        partition_fields.append(
            PartitionField(
                source_id=field_id_by_name[col],
                field_id=1000 + idx,
                transform=IdentityTransform(),
                name=col,
            )
        )
    partition_spec = PartitionSpec(*partition_fields, spec_id=0)
    last_partition_id = (1000 + len(partition_fields) - 1) if partition_fields else 999

    file_io = PyArrowFileIO()
    seq_num = len(prev_snapshots) + 1
    parent_snapshot_id = prev_snapshots[-1]["snapshot-id"] if prev_snapshots else None

    manifest_uuid = uuid.uuid4().hex
    manifest_path = meta_dir / f"{manifest_uuid}-m0.avro"
    mlist_path = meta_dir / f"snap-{snapshot_id}-1-{manifest_uuid}.avro"

    partition_record = Record(*([None] * len(partition_fields))) if partition_fields else Record()
    with write_manifest(
        format_version=2,
        spec=partition_spec,
        schema=iceberg_schema,
        output_file=file_io.new_output(manifest_path.as_posix()),
        snapshot_id=snapshot_id,
        avro_compression="deflate",
    ) as manifest_writer:
        data_file = DataFile.from_args(
            content=DataFileContent.DATA,
            file_path=parquet_path.resolve().as_posix(),
            file_format=FileFormat.PARQUET,
            partition=partition_record,
            record_count=arrow_table.num_rows,
            file_size_in_bytes=parquet_bytes,
        )
        manifest_writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=snapshot_id,
                sequence_number=seq_num,
                file_sequence_number=seq_num,
                data_file=data_file,
            )
        )

    manifest_file = manifest_writer.to_manifest_file()
    with write_manifest_list(
        format_version=2,
        output_file=file_io.new_output(mlist_path.as_posix()),
        snapshot_id=snapshot_id,
        parent_snapshot_id=parent_snapshot_id,
        sequence_number=seq_num,
        avro_compression="deflate",
    ) as mlist_writer:
        mlist_writer.add_manifests([manifest_file])

    new_snapshot: dict[str, Any] = {
        "snapshot-id": snapshot_id,
        "sequence-number": seq_num,
        "timestamp-ms": now_ms,
        "manifest-list": mlist_path.as_posix(),
        "summary": {
            "operation": "overwrite" if prev_snapshots else "append",
            "total-records": str(arrow_table.num_rows),
            "total-files-size": str(parquet_bytes),
            "content-sha256": content_hash,
        },
        "schema-id": 0,
    }
    if parent_snapshot_id is not None:
        new_snapshot["parent-snapshot-id"] = parent_snapshot_id

    iceberg_doc = {
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": resolved_dir.as_posix(),
        "last-sequence-number": seq_num,
        "last-updated-ms": now_ms,
        "last-column-id": len(nested_fields),
        "current-schema-id": 0,
        "schemas": [iceberg_schema.model_dump(by_alias=True)],
        "default-spec-id": 0,
        "partition-specs": [partition_spec.model_dump(by_alias=True)],
        "last-partition-id": last_partition_id,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {
            "write.format.default": "parquet",
            "write.parquet.compression-codec": "snappy",
            "interoperability.mode": format_mode,
            "schema.name-mapping.default": json.dumps(name_mapping),
        },
        "current-snapshot-id": snapshot_id,
        "refs": {"main": {"snapshot-id": snapshot_id, "type": "branch"}},
        "snapshots": [*prev_snapshots, new_snapshot],
        "snapshot-log": [*prev_snapshot_log, {"timestamp-ms": now_ms, "snapshot-id": snapshot_id}],
        "metadata-log": prev_metadata_log,
    }
    meta_path = meta_dir / f"v{new_version + 1}.metadata.json"
    _atomic_write_text(meta_path, json.dumps(iceberg_doc, indent=2))
    return (
        meta_path.relative_to(resolved_dir).as_posix(),
        mlist_path.relative_to(resolved_dir).as_posix(),
    )


def write_open_table(
    table_dir: Path,
    table_name: str,
    layer: str,
    arrow_table: pa.Table,
    format_mode: str = "both",
    partition_columns: tuple[str, ...] = (),
) -> OpenTableCommit:
    """Escribe Parquet Snappy una sola vez bajo commit coordinado y emite metadatos Delta Lake y/o Apache Iceberg v2."""
    resolved_dir = table_dir.resolve()
    with _commit_lock(resolved_dir):
        data_dir = resolved_dir / "data"
        data_dir.mkdir(parents=True, exist_ok=True)

        tagged_table = _attach_parquet_field_ids(arrow_table)
        content_hash = _compute_canonical_sha256(tagged_table, partition_columns=partition_columns)
        prev_state = _load_latest_state(resolved_dir)

        if (
            prev_state is not None
            and prev_state.get("content_sha256") == content_hash
            and prev_state.get("format_mode") == format_mode
            and _committed_artifacts_exist(resolved_dir, prev_state, format_mode)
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
                iceberg_manifest_list_path=prev_state.get("iceberg_manifest_list_path"),
            )

        new_version = 0 if prev_state is None else int(prev_state["version"]) + 1
        now_ms = int(time.time() * 1000)
        prev_snap = int(prev_state["snapshot_id"]) if prev_state else 0
        snapshot_id = max(now_ms * 1000 + new_version, prev_snap + 1)
        table_uuid = prev_state["table_uuid"] if prev_state else str(uuid.uuid4())
        prev_delta_parquet = prev_state.get("delta_parquet_file") if prev_state else None
        prev_delta_version = prev_state.get("delta_version") if prev_state else None

        rel_parquet = f"data/part-{new_version:05d}-{content_hash[:12]}.snappy.parquet"
        parquet_path = resolved_dir / rel_parquet
        parquet_bytes = _atomic_write_parquet(tagged_table, parquet_path)
        file_sha = sha256_file(parquet_path)

        delta_log_str: str | None = prev_state.get("delta_log_path") if prev_state else None
        delta_version_written: int | None = int(prev_delta_version) if prev_delta_version is not None else None
        delta_parquet_written: str | None = str(prev_delta_parquet) if prev_delta_parquet else None
        iceberg_meta_str: str | None = prev_state.get("iceberg_metadata_path") if prev_state else None
        iceberg_mlist_str: str | None = prev_state.get("iceberg_manifest_list_path") if prev_state else None

        # 1. Metadatos Delta Lake (_delta_log/0000000000000000000N.json contiguo desde versión 0)
        if format_mode in ("both", "delta"):
            delta_dir = resolved_dir / "_delta_log"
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
                            "type": _arrow_type_to_iceberg_str(f.type),
                            "nullable": f.nullable,
                            "metadata": {},
                        }
                        for f in tagged_table.schema
                    ],
                }
            )
            actions: list[dict[str, Any]] = [
                {
                    "commitInfo": {
                        "timestamp": now_ms,
                        "operation": "WRITE" if not has_prior_delta else "MERGE_OVERWRITE",
                        "engineInfo": "multicloud-lakehouse-uniform/0.2.0",
                        "operationMetrics": {
                            "numOutputRows": str(tagged_table.num_rows),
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
                        "stats": json.dumps({"numRecords": tagged_table.num_rows, "sha256": file_sha}),
                    }
                }
            )
            _atomic_write_text(commit_path, "\n".join(json.dumps(a) for a in actions) + "\n")
            delta_log_str = commit_path.relative_to(resolved_dir).as_posix()
            delta_version_written = next_delta_version
            delta_parquet_written = rel_parquet

        # 2. Metadatos Apache Iceberg v2 conformes a especificación (Avro manifest + manifest-list + metadata.json)
        if format_mode in ("both", "iceberg"):
            prev_meta_path: Path | None = None
            if prev_state and prev_state.get("iceberg_metadata_path"):
                prev_meta_path = safe_subpath(resolved_dir, *str(prev_state["iceberg_metadata_path"]).split("/"))
            iceberg_meta_str, iceberg_mlist_str = _write_iceberg_v2_metadata(
                table_dir=resolved_dir,
                table_name=table_name,
                table_uuid=table_uuid,
                arrow_table=tagged_table,
                parquet_path=parquet_path,
                parquet_bytes=parquet_bytes,
                new_version=new_version,
                snapshot_id=snapshot_id,
                now_ms=now_ms,
                content_hash=content_hash,
                format_mode=format_mode,
                partition_columns=partition_columns,
                prev_meta_path=prev_meta_path,
            )

        state_doc = {
            "table_uuid": table_uuid,
            "table_name": table_name,
            "layer": layer,
            "version": new_version,
            "snapshot_id": snapshot_id,
            "row_count": tagged_table.num_rows,
            "parquet_file": rel_parquet,
            "parquet_bytes": parquet_bytes,
            "content_sha256": content_hash,
            "format_mode": format_mode,
            "delta_log_path": delta_log_str,
            "delta_version": delta_version_written,
            "delta_parquet_file": delta_parquet_written,
            "iceberg_metadata_path": iceberg_meta_str,
            "iceberg_manifest_list_path": iceberg_mlist_str,
            "version_history": [
                *(prev_state.get("version_history", []) if prev_state else []),
                {
                    "version": new_version,
                    "snapshot_id": snapshot_id,
                    "parquet_file": rel_parquet,
                    "row_count": tagged_table.num_rows,
                },
            ],
        }
        _atomic_write_text(resolved_dir / "_table_state.json", json.dumps(state_doc, indent=2))

        return OpenTableCommit(
            table_name=table_name,
            layer=layer,
            version=new_version,
            snapshot_id=snapshot_id,
            row_count=tagged_table.num_rows,
            parquet_file=rel_parquet,
            parquet_bytes=parquet_bytes,
            content_sha256=content_hash,
            delta_log_path=delta_log_str,
            iceberg_metadata_path=iceberg_meta_str,
            idempotent_noop=False,
            iceberg_manifest_list_path=iceberg_mlist_str,
        )


def _find_latest_iceberg_metadata(table_dir: Path, version: int | None = None) -> Path | None:
    meta_dir = table_dir.resolve() / "metadata"
    if not meta_dir.exists():
        return None
    if version is not None:
        candidate = meta_dir / f"v{version + 1}.metadata.json"
        return candidate if candidate.exists() else None
    candidates = sorted(
        meta_dir.glob("v*.metadata.json"),
        key=lambda p: int(p.name[1:].split(".", 1)[0]) if p.name[1:].split(".", 1)[0].isdigit() else -1,
    )
    return candidates[-1] if candidates else None


def read_iceberg_external(table_dir: Path, version: int | None = None) -> pa.Table:
    """Lee la tabla con el lector externo oficial PyIceberg (StaticTable -> manifest-list -> manifest -> Parquet)."""
    meta_path = _find_latest_iceberg_metadata(table_dir, version=version)
    if meta_path is None:
        raise FileNotFoundError(f"Metadatos Iceberg v2 no encontrados en: {table_dir}")
    static_tbl = StaticTable.from_metadata(meta_path.resolve().as_posix())
    return static_tbl.scan().to_arrow()


def _read_delta_log_version(table_dir: Path, version: int | None = None) -> pa.Table:
    """Lee una tabla reconstruyendo archivos activos exclusivamente desde _delta_log/*.json (sin estado privado)."""
    resolved = table_dir.resolve()
    delta_dir = resolved / "_delta_log"
    logs = sorted(delta_dir.glob("*.json")) if delta_dir.exists() else []
    if not logs:
        raise FileNotFoundError(f"Delta log no encontrado en: {table_dir}")
    target_logs = logs if version is None else [p for p in logs if int(p.stem) <= version]
    if version is not None and not any(int(p.stem) == version for p in target_logs):
        raise ValueError(f"Versión Delta {version} no encontrada en {table_dir.name}.")
    active_files: dict[str, str] = {}
    for lp in target_logs:
        for ln in lp.read_text(encoding="utf-8").splitlines():
            if not ln.strip():
                continue
            action = json.loads(ln)
            if "remove" in action:
                active_files.pop(action["remove"]["path"], None)
            if "add" in action:
                p = action["add"]["path"]
                active_files[p] = p
    tables = [pq.read_table(safe_subpath(resolved, *rel.split("/"))) for rel in active_files.values()]
    if not tables:
        return pa.table({})
    return pa.concat_tables(tables) if len(tables) > 1 else tables[0]


def read_open_table_version(table_dir: Path, version: int | None = None) -> pa.Table:
    """Lee la última versión o Time Travel directamente desde Iceberg v2 (PyIceberg) o Delta log estándar."""
    meta_path = _find_latest_iceberg_metadata(table_dir, version=version)
    if meta_path is not None:
        return read_iceberg_external(table_dir, version=version)
    delta_dir = table_dir.resolve() / "_delta_log"
    if delta_dir.exists() and list(delta_dir.glob("*.json")):
        return _read_delta_log_version(table_dir, version=version)
    raise FileNotFoundError(f"Tabla Lakehouse (Iceberg/Delta) no inicializada en: {table_dir}")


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
