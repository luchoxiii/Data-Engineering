"""Motor RBAC / ABAC Deny-by-Default, enmascaramiento dinámico PII y auditoría inmutable (OWASP A01/A02)."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from .security import mask_pii_value, validate_classification, validate_identifier

AUDIT_ACCESS_SCHEMA = """
CREATE TABLE IF NOT EXISTS audit_access_log (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    role_name TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    classification TEXT NOT NULL,
    action TEXT NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT NOT NULL,
    event_utc TEXT NOT NULL
);

CREATE TRIGGER IF NOT EXISTS audit_access_log_no_update
BEFORE UPDATE ON audit_access_log
BEGIN
    SELECT RAISE(ABORT, 'audit_access_log is immutable (UPDATE forbidden)');
END;

CREATE TRIGGER IF NOT EXISTS audit_access_log_no_delete
BEFORE DELETE ON audit_access_log
BEGIN
    SELECT RAISE(ABORT, 'audit_access_log is immutable (DELETE forbidden)');
END;
"""


class GovernanceAccessDeniedError(PermissionError):
    """Se dispara cuando la política RBAC/ABAC deniega acceso (OWASP A01)."""


@dataclass(frozen=True)
class AccessDecision:
    role_name: str
    dataset_id: str
    classification: str
    action: str
    allowed: bool
    mask_pii: bool
    reason: str


class AccessControlEngine:
    """Evalúa matriz RBAC/ABAC desde YAML y registra cada decisión ALLOW/DENY en SQLite."""

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        return conn

    def __init__(self, access_matrix_yaml: Path, db_path: Path) -> None:
        raw: dict[str, Any] = yaml.safe_load(access_matrix_yaml.read_text(encoding="utf-8")) or {}
        self.roles: dict[str, dict[str, Any]] = dict(raw.get("roles", {}))
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as conn:
            conn.executescript(AUDIT_ACCESS_SCHEMA)
            conn.commit()

    def evaluate(
        self,
        role_name: str,
        dataset_id: str,
        classification: str,
        action: str,
        raise_on_deny: bool = False,
    ) -> AccessDecision:
        role = validate_identifier(role_name, "role_name")
        ds = validate_identifier(dataset_id, "dataset_id")
        act = validate_identifier(action, "action")
        cls = validate_classification(classification)

        role_cfg = self.roles.get(role)
        allowed = False
        mask_pii = True
        reason = "role_not_found_deny_by_default"

        if role_cfg is not None:
            allowed_classes = {str(c).strip().upper() for c in role_cfg.get("allowed_classifications", [])}
            allowed_actions = {str(a).strip().lower() for a in role_cfg.get("allowed_actions", [])}
            can_unmask = bool(role_cfg.get("can_unmask_pii", False))

            if cls not in allowed_classes:
                reason = f"classification_{cls}_not_permitted_for_{role}"
            elif act not in allowed_actions:
                reason = f"action_{act}_not_permitted_for_{role}"
            elif act == "read_unmasked" and not can_unmask:
                reason = f"unmask_pii_forbidden_for_{role}"
            else:
                allowed = True
                mask_pii = not (can_unmask and act == "read_unmasked")
                reason = "policy_allow"

        now_utc = datetime.now(timezone.utc).isoformat()
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO audit_access_log (
                    role_name, dataset_id, classification, action, decision, reason, event_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (role, ds, cls, act, "ALLOW" if allowed else "DENY", reason, now_utc),
            )
            conn.commit()

        decision = AccessDecision(role, ds, cls, act, allowed, mask_pii, reason)
        if raise_on_deny and not allowed:
            raise GovernanceAccessDeniedError(
                f"Acceso denegado (OWASP A01): role={role}, dataset={ds}, class={cls}, action={act} ({reason})"
            )
        return decision

    def project_rows_for_role(
        self,
        role_name: str,
        dataset_id: str,
        classification: str,
        action: str,
        rows: list[dict[str, str]],
        pii_columns: list[str],
    ) -> list[dict[str, str]]:
        """Aplica autorización RBAC y enmascaramiento dinámico sobre columnas PII antes de entregar datos."""
        decision = self.evaluate(role_name, dataset_id, classification, action, raise_on_deny=True)
        if not decision.mask_pii or not pii_columns:
            return [dict(r) for r in rows]

        pii_set = {c.strip().lower() for c in pii_columns}
        projected: list[dict[str, str]] = []
        for r in rows:
            out = dict(r)
            for col in list(out.keys()):
                if col.strip().lower() in pii_set:
                    out[col] = mask_pii_value(out[col])
            projected.append(out)
        return projected
