"""Repositorio SQLite idempotente del catálogo de gobierno, glosario, linaje y resultados DQ."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .lineage import LineageGraph
from .quality_engine import DatasetQualityReport

GOVERNANCE_CATALOG_SCHEMA = """
CREATE TABLE IF NOT EXISTS catalog_datasets (
    dataset_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    domain TEXT NOT NULL,
    layer TEXT NOT NULL,
    owner TEXT NOT NULL,
    steward TEXT NOT NULL,
    description TEXT NOT NULL,
    classification TEXT NOT NULL,
    retention_days INTEGER NOT NULL,
    sla_freshness_hours INTEGER NOT NULL,
    pii_columns_json TEXT NOT NULL,
    platform_targets_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    updated_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS business_glossary (
    term TEXT PRIMARY KEY,
    domain TEXT NOT NULL,
    steward TEXT NOT NULL,
    definition TEXT NOT NULL,
    formula TEXT NOT NULL,
    related_datasets_json TEXT NOT NULL,
    updated_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dataset_lineage (
    upstream_dataset TEXT NOT NULL,
    downstream_dataset TEXT NOT NULL,
    transformation TEXT NOT NULL,
    column_mappings_json TEXT NOT NULL,
    updated_utc TEXT NOT NULL,
    PRIMARY KEY (upstream_dataset, downstream_dataset)
);

CREATE TABLE IF NOT EXISTS dq_evaluations (
    dataset_id TEXT PRIMARY KEY,
    suite_name TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    expectations_total INTEGER NOT NULL,
    expectations_passed INTEGER NOT NULL,
    dq_score_pct REAL NOT NULL,
    row_weighted_dq_score_pct REAL NOT NULL DEFAULT 100.0,
    affected_row_rate_pct REAL NOT NULL DEFAULT 0.0,
    critical_failures INTEGER NOT NULL DEFAULT 0,
    retention_violations INTEGER NOT NULL,
    freshness_sla_met INTEGER NOT NULL DEFAULT 1,
    sla_met INTEGER NOT NULL,
    evaluated_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dq_evaluation_history (
    run_id TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    reference_date TEXT NOT NULL,
    suite_name TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    expectations_total INTEGER NOT NULL,
    expectations_passed INTEGER NOT NULL,
    dq_score_pct REAL NOT NULL,
    row_weighted_dq_score_pct REAL NOT NULL,
    affected_row_rate_pct REAL NOT NULL,
    critical_failures INTEGER NOT NULL,
    retention_violations INTEGER NOT NULL,
    freshness_sla_met INTEGER NOT NULL,
    sla_met INTEGER NOT NULL,
    evaluated_utc TEXT NOT NULL,
    PRIMARY KEY (run_id, dataset_id)
);
"""


class GovernanceCatalogStore:
    """Almacén transaccional idempotente (sin duplicados en re-ejecuciones) para metadatos y DQ."""

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        return conn

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            conn.executescript(GOVERNANCE_CATALOG_SCHEMA)
            cols = {r[1] for r in conn.execute("PRAGMA table_info(catalog_datasets)").fetchall()}
            if "status" not in cols:
                conn.execute("ALTER TABLE catalog_datasets ADD COLUMN status TEXT NOT NULL DEFAULT 'ACTIVE'")
            dq_cols = {r[1] for r in conn.execute("PRAGMA table_info(dq_evaluations)").fetchall()}
            if "row_weighted_dq_score_pct" not in dq_cols:
                conn.execute("ALTER TABLE dq_evaluations ADD COLUMN row_weighted_dq_score_pct REAL NOT NULL DEFAULT 100.0")
            if "affected_row_rate_pct" not in dq_cols:
                conn.execute("ALTER TABLE dq_evaluations ADD COLUMN affected_row_rate_pct REAL NOT NULL DEFAULT 0.0")
            if "critical_failures" not in dq_cols:
                conn.execute("ALTER TABLE dq_evaluations ADD COLUMN critical_failures INTEGER NOT NULL DEFAULT 0")
            conn.commit()

    def sync_inventory(
        self,
        datasets: list[dict[str, Any]],
        *,
        full_sync: bool = True,
        hard_delete_missing: bool = False,
    ) -> int:
        """Sincroniza inventario y da de baja (RETIRED o DELETE) datasets ausentes en sincronización completa."""
        now_utc = datetime.now(timezone.utc).isoformat()
        active_ids = {str(d["dataset_id"]) for d in datasets}
        with closing(self._connect()) as conn:
            for d in datasets:
                conn.execute(
                    """
                    INSERT INTO catalog_datasets (
                        dataset_id, display_name, domain, layer, owner, steward, description,
                        classification, retention_days, sla_freshness_hours,
                        pii_columns_json, platform_targets_json, status, updated_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?)
                    ON CONFLICT(dataset_id) DO UPDATE SET
                        display_name = excluded.display_name,
                        domain = excluded.domain,
                        layer = excluded.layer,
                        owner = excluded.owner,
                        steward = excluded.steward,
                        description = excluded.description,
                        classification = excluded.classification,
                        retention_days = excluded.retention_days,
                        sla_freshness_hours = excluded.sla_freshness_hours,
                        pii_columns_json = excluded.pii_columns_json,
                        platform_targets_json = excluded.platform_targets_json,
                        status = 'ACTIVE',
                        updated_utc = excluded.updated_utc
                    """,
                    (
                        d["dataset_id"],
                        d["display_name"],
                        d["domain"],
                        d["layer"],
                        d["owner"],
                        d["steward"],
                        d["description"],
                        d["classification"],
                        int(d["retention_days"]),
                        int(d["sla_freshness_hours"]),
                        json.dumps(d.get("pii_columns", [])),
                        json.dumps(d.get("platform_targets", {})),
                        now_utc,
                    ),
                )
            if full_sync:
                existing_ids = {r[0] for r in conn.execute("SELECT dataset_id FROM catalog_datasets").fetchall()}
                obsolete_ids = sorted(existing_ids - active_ids)
                for obs_id in obsolete_ids:
                    if hard_delete_missing:
                        conn.execute("DELETE FROM catalog_datasets WHERE dataset_id = ?", (obs_id,))
                    else:
                        conn.execute(
                            "UPDATE catalog_datasets SET status = 'RETIRED', updated_utc = ? WHERE dataset_id = ?",
                            (now_utc, obs_id),
                        )
                    conn.execute("DELETE FROM dq_evaluations WHERE dataset_id = ?", (obs_id,))
            conn.commit()
        return len(datasets)

    def list_dataset_ids(self, *, include_retired: bool = False) -> list[str]:
        with closing(self._connect()) as conn:
            if include_retired:
                rows = conn.execute("SELECT dataset_id FROM catalog_datasets ORDER BY dataset_id").fetchall()
            else:
                rows = conn.execute(
                    "SELECT dataset_id FROM catalog_datasets WHERE status = 'ACTIVE' ORDER BY dataset_id"
                ).fetchall()
            return [str(r[0]) for r in rows]

    def retired_dataset_ids(self) -> list[str]:
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT dataset_id FROM catalog_datasets WHERE status = 'RETIRED' ORDER BY dataset_id"
            ).fetchall()
            return [str(r[0]) for r in rows]

    def sync_glossary(self, terms: list[dict[str, Any]]) -> int:
        now_utc = datetime.now(timezone.utc).isoformat()
        with closing(self._connect()) as conn:
            for t in terms:
                conn.execute(
                    """
                    INSERT INTO business_glossary (
                        term, domain, steward, definition, formula, related_datasets_json, updated_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(term) DO UPDATE SET
                        domain = excluded.domain,
                        steward = excluded.steward,
                        definition = excluded.definition,
                        formula = excluded.formula,
                        related_datasets_json = excluded.related_datasets_json,
                        updated_utc = excluded.updated_utc
                    """,
                    (
                        t["term"],
                        t["domain"],
                        t["steward"],
                        t["definition"],
                        t.get("formula", "N/A"),
                        json.dumps(t.get("related_datasets", [])),
                        now_utc,
                    ),
                )
            conn.commit()
        return len(terms)

    def sync_lineage(self, graph: LineageGraph) -> int:
        now_utc = datetime.now(timezone.utc).isoformat()
        with closing(self._connect()) as conn:
            for e in graph.edges:
                conn.execute(
                    """
                    INSERT INTO dataset_lineage (
                        upstream_dataset, downstream_dataset, transformation, column_mappings_json, updated_utc
                    ) VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(upstream_dataset, downstream_dataset) DO UPDATE SET
                        transformation = excluded.transformation,
                        column_mappings_json = excluded.column_mappings_json,
                        updated_utc = excluded.updated_utc
                    """,
                    (
                        e.upstream_dataset,
                        e.downstream_dataset,
                        e.transformation,
                        json.dumps(list(e.column_mappings)),
                        now_utc,
                    ),
                )
            conn.commit()
        return len(graph.edges)

    def save_dq_reports(
        self,
        reports: list[DatasetQualityReport],
        *,
        run_id: str | None = None,
        reference_date: str = "",
    ) -> None:
        """Actualiza snapshot vigente (`dq_evaluations`) y preserva serie histórica en `dq_evaluation_history`."""
        now_utc = datetime.now(timezone.utc).isoformat()
        effective_run_id = run_id or f"run-{now_utc}"
        with closing(self._connect()) as conn:
            for r in reports:
                conn.execute(
                    """
                    INSERT INTO dq_evaluations (
                        dataset_id, suite_name, row_count, expectations_total, expectations_passed,
                        dq_score_pct, row_weighted_dq_score_pct, affected_row_rate_pct, critical_failures,
                        retention_violations, freshness_sla_met, sla_met, evaluated_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(dataset_id) DO UPDATE SET
                        suite_name = excluded.suite_name,
                        row_count = excluded.row_count,
                        expectations_total = excluded.expectations_total,
                        expectations_passed = excluded.expectations_passed,
                        dq_score_pct = excluded.dq_score_pct,
                        row_weighted_dq_score_pct = excluded.row_weighted_dq_score_pct,
                        affected_row_rate_pct = excluded.affected_row_rate_pct,
                        critical_failures = excluded.critical_failures,
                        retention_violations = excluded.retention_violations,
                        freshness_sla_met = excluded.freshness_sla_met,
                        sla_met = excluded.sla_met,
                        evaluated_utc = excluded.evaluated_utc
                    """,
                    (
                        r.dataset_id,
                        r.suite_name,
                        r.row_count,
                        r.expectations_total,
                        r.expectations_passed,
                        r.dq_score_pct,
                        r.row_weighted_dq_score_pct,
                        r.affected_row_rate_pct,
                        r.critical_failures,
                        r.retention_violations,
                        1 if r.freshness_sla_met else 0,
                        1 if r.sla_met else 0,
                        now_utc,
                    ),
                )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO dq_evaluation_history (
                        run_id, dataset_id, reference_date, suite_name, row_count,
                        expectations_total, expectations_passed, dq_score_pct,
                        row_weighted_dq_score_pct, affected_row_rate_pct, critical_failures,
                        retention_violations, freshness_sla_met, sla_met, evaluated_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        effective_run_id,
                        r.dataset_id,
                        reference_date,
                        r.suite_name,
                        r.row_count,
                        r.expectations_total,
                        r.expectations_passed,
                        r.dq_score_pct,
                        r.row_weighted_dq_score_pct,
                        r.affected_row_rate_pct,
                        r.critical_failures,
                        r.retention_violations,
                        1 if r.freshness_sla_met else 0,
                        1 if r.sla_met else 0,
                        now_utc,
                    ),
                )
            conn.commit()

    def get_dq_history(self, dataset_id: str) -> list[dict[str, Any]]:
        """Devuelve historial cronológico de evaluaciones DQ para análisis de tendencias."""
        with closing(self._connect()) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT run_id, dataset_id, reference_date, dq_score_pct,
                       row_weighted_dq_score_pct, affected_row_rate_pct, critical_failures,
                       retention_violations, freshness_sla_met, sla_met, evaluated_utc
                FROM dq_evaluation_history
                WHERE dataset_id = ?
                ORDER BY evaluated_utc ASC, run_id ASC
                """,
                (dataset_id,),
            ).fetchall()
            return [dict(r) for r in rows]
