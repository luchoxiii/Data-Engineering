"""Catálogo federado central y gobierno RBAC/ABAC + linaje multi-cloud + auditoría."""

from __future__ import annotations

import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .table_formats import OpenTableCommit

SAFE_IDENT_RE = re.compile(r"^[a-z0-9_-]{1,64}$")

CATALOG_SCHEMA = """
CREATE TABLE IF NOT EXISTS catalog_tables (
    table_fqn TEXT PRIMARY KEY,
    catalog_name TEXT NOT NULL,
    layer TEXT NOT NULL,
    table_name TEXT NOT NULL,
    table_format TEXT NOT NULL,
    location_uri TEXT NOT NULL,
    latest_version INTEGER NOT NULL,
    row_count INTEGER NOT NULL,
    updated_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS table_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_fqn TEXT NOT NULL,
    format_type TEXT NOT NULL,
    version INTEGER NOT NULL,
    snapshot_id INTEGER NOT NULL,
    parquet_file TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    committed_utc TEXT NOT NULL,
    UNIQUE(table_fqn, format_type, version)
);

CREATE TABLE IF NOT EXISTS data_lineage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    upstream_cloud TEXT NOT NULL,
    upstream_uri TEXT NOT NULL,
    downstream_table TEXT NOT NULL,
    snapshot_version INTEGER NOT NULL,
    source_sha256 TEXT NOT NULL,
    recorded_utc TEXT NOT NULL,
    UNIQUE(upstream_uri, downstream_table, snapshot_version)
);

CREATE TABLE IF NOT EXISTS access_policies (
    role_name TEXT NOT NULL,
    layer TEXT NOT NULL,
    privilege TEXT NOT NULL,
    PRIMARY KEY (role_name, layer, privilege)
);

CREATE TABLE IF NOT EXISTS audit_access_log (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    role_name TEXT NOT NULL,
    layer TEXT NOT NULL,
    privilege TEXT NOT NULL,
    decision TEXT NOT NULL,
    event_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cloud_publish_status (
    table_fqn TEXT NOT NULL,
    version INTEGER NOT NULL,
    cloud_provider TEXT NOT NULL,
    status TEXT NOT NULL,
    files_uploaded INTEGER NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL DEFAULT '',
    updated_utc TEXT NOT NULL,
    PRIMARY KEY (table_fqn, version, cloud_provider)
);
"""

DEFAULT_RBAC_POLICIES: tuple[tuple[str, str, str], ...] = (
    ("data_engineer", "bronze", "read"),
    ("data_engineer", "bronze", "write"),
    ("data_engineer", "silver", "read"),
    ("data_engineer", "silver", "write"),
    ("data_engineer", "gold", "read"),
    ("data_engineer", "gold", "write"),
    ("data_engineer", "catalog", "register"),
    ("bi_analyst", "gold", "read"),
    ("auditor", "catalog", "read_lineage"),
    ("auditor", "catalog", "read_audit"),
)


class AccessDeniedError(PermissionError):
    """Error OWASP A01 lanzado cuando un rol carece de permiso explícito en el catálogo central."""


@dataclass(frozen=True)
class CatalogSummary:
    tables_registered: int
    snapshots_recorded: int
    lineage_edges: int
    rbac_policies: int


class FederatedCatalog:
    """Implementación local determinística del catálogo federado (Unity Catalog + Iceberg REST)."""

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        return conn

    def __init__(self, db_path: Path, catalog_name: str) -> None:
        self.db_path = db_path
        self.catalog_name = catalog_name
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            conn.executescript(CATALOG_SCHEMA)
            conn.executemany(
                "INSERT OR IGNORE INTO access_policies (role_name, layer, privilege) VALUES (?, ?, ?)",
                DEFAULT_RBAC_POLICIES,
            )
            conn.commit()

    def authorize(self, role_name: str, layer: str, privilege: str) -> None:
        """Aplica política Deny-by-Default con validación allowlist (CWE-20) y bitácora (OWASP A01/A09)."""
        role = role_name.strip().lower()
        lyr = layer.strip().lower()
        priv = privilege.strip().lower()
        if not SAFE_IDENT_RE.match(role) or not SAFE_IDENT_RE.match(lyr) or not SAFE_IDENT_RE.match(priv):
            raise ValueError("Identificador RBAC inválido (CWE-20): solo se permiten [a-z0-9_-]{1,64}.")
        now_utc = datetime.now(timezone.utc).isoformat()
        with closing(self._connect()) as conn:
            allowed = conn.execute(
                """
                SELECT 1 FROM access_policies
                WHERE role_name = ? AND layer = ? AND privilege = ?
                """,
                (role, lyr, priv),
            ).fetchone()
            decision = "ALLOW" if allowed else "DENY"
            conn.execute(
                """
                INSERT INTO audit_access_log (role_name, layer, privilege, decision, event_utc)
                VALUES (?, ?, ?, ?, ?)
                """,
                (role, lyr, priv, decision, now_utc),
            )
            conn.commit()
        if not allowed:
            raise AccessDeniedError(
                f"Acceso denegado (OWASP A01): rol '{role}' no tiene permiso '{priv}' sobre '{lyr}'."
            )

    def register_commit(
        self,
        commit: OpenTableCommit,
        location_uri: str,
        format_mode: str,
        actor_role: str = "data_engineer",
    ) -> str:
        self.authorize(actor_role, commit.layer, "write")
        self.authorize(actor_role, "catalog", "register")

        fqn = f"{self.catalog_name}.{commit.layer}.{commit.table_name}"
        now_utc = datetime.now(timezone.utc).isoformat()
        formats = (
            ["delta", "iceberg_v2"]
            if format_mode == "both"
            else ["iceberg_v2" if format_mode == "iceberg" else format_mode]
        )

        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO catalog_tables (
                    table_fqn, catalog_name, layer, table_name, table_format,
                    location_uri, latest_version, row_count, updated_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(table_fqn) DO UPDATE SET
                    catalog_name = excluded.catalog_name,
                    layer = excluded.layer,
                    table_name = excluded.table_name,
                    table_format = excluded.table_format,
                    location_uri = excluded.location_uri,
                    latest_version = excluded.latest_version,
                    row_count = excluded.row_count,
                    updated_utc = excluded.updated_utc
                """,
                (
                    fqn,
                    self.catalog_name,
                    commit.layer,
                    commit.table_name,
                    format_mode,
                    location_uri,
                    commit.version,
                    commit.row_count,
                    now_utc,
                ),
            )
            for fmt in formats:
                conn.execute(
                    """
                    INSERT INTO table_snapshots (
                        table_fqn, format_type, version, snapshot_id,
                        parquet_file, content_sha256, row_count, committed_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(table_fqn, format_type, version) DO UPDATE SET
                        snapshot_id = excluded.snapshot_id,
                        parquet_file = excluded.parquet_file,
                        content_sha256 = excluded.content_sha256,
                        row_count = excluded.row_count,
                        committed_utc = excluded.committed_utc
                    """,
                    (
                        fqn,
                        fmt,
                        commit.version,
                        commit.snapshot_id,
                        commit.parquet_file,
                        commit.content_sha256,
                        commit.row_count,
                        now_utc,
                    ),
                )
            conn.commit()
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        return fqn

    def register_lineage(
        self,
        upstream_cloud: str,
        upstream_uri: str,
        downstream_table: str,
        snapshot_version: int,
        source_sha256: str,
    ) -> None:
        now_utc = datetime.now(timezone.utc).isoformat()
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO data_lineage (
                    upstream_cloud, upstream_uri, downstream_table,
                    snapshot_version, source_sha256, recorded_utc
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(upstream_uri, downstream_table, snapshot_version) DO UPDATE SET
                    upstream_cloud = excluded.upstream_cloud,
                    source_sha256 = excluded.source_sha256,
                    recorded_utc = excluded.recorded_utc
                """,
                (upstream_cloud, upstream_uri, downstream_table, snapshot_version, source_sha256, now_utc),
            )
            conn.commit()
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

    def record_cloud_publish(
        self,
        table_fqn: str,
        version: int,
        cloud_provider: str,
        status: str,
        files_uploaded: int = 0,
        error_message: str = "",
    ) -> None:
        now_utc = datetime.now(timezone.utc).isoformat()
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO cloud_publish_status (
                    table_fqn, version, cloud_provider, status, files_uploaded, error_message, updated_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(table_fqn, version, cloud_provider) DO UPDATE SET
                    status = excluded.status,
                    files_uploaded = excluded.files_uploaded,
                    error_message = excluded.error_message,
                    updated_utc = excluded.updated_utc
                """,
                (table_fqn, int(version), cloud_provider, status, int(files_uploaded), error_message[:500], now_utc),
            )
            conn.commit()
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

    def pending_cloud_providers(
        self,
        table_fqn: str,
        version: int,
        providers: tuple[str, ...] = ("aws_s3", "azure_adls", "gcp_gcs"),
    ) -> list[str]:
        with closing(self._connect()) as conn:
            published = {
                str(r[0])
                for r in conn.execute(
                    """
                    SELECT cloud_provider FROM cloud_publish_status
                    WHERE table_fqn = ? AND version = ? AND status = 'PUBLISHED'
                    """,
                    (table_fqn, int(version)),
                ).fetchall()
            }
        return [p for p in providers if p not in published]

    def get_summary(self) -> CatalogSummary:
        with closing(self._connect()) as conn:
            t_cnt = int(conn.execute("SELECT COUNT(*) FROM catalog_tables").fetchone()[0])
            s_cnt = int(conn.execute("SELECT COUNT(*) FROM table_snapshots").fetchone()[0])
            l_cnt = int(conn.execute("SELECT COUNT(*) FROM data_lineage").fetchone()[0])
            p_cnt = int(conn.execute("SELECT COUNT(*) FROM access_policies").fetchone()[0])
        return CatalogSummary(t_cnt, s_cnt, l_cnt, p_cnt)
