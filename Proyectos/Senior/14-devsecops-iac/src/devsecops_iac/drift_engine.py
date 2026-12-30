"""Motor de estado IaC, detección de drift normalizado, gate prod, rollback verificado, lock SO y auditoría WORM."""

from __future__ import annotations

import csv
import dataclasses
import json
import os
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from .config import DevSecOpsConfig, SAFE_TICKET_RE
from .iac_scanner import IaCScanReport, scan_devsecops_repository
from .security import safe_subpath, sanitize_csv_values_batch, sha256_text, validate_run_id

if sys.platform == "win32":
    import msvcrt
else:  # pragma: no cover - POSIX
    import fcntl

_AUDIT_LOCKS_GUARD = threading.Lock()
_AUDIT_LOCKS: dict[Path, threading.Lock] = {}

AUDIT_DDL = """
CREATE TABLE IF NOT EXISTS deployment_runs (
    run_id TEXT PRIMARY KEY,
    executed_utc TEXT NOT NULL,
    environment TEXT NOT NULL,
    action TEXT NOT NULL,
    approval_ticket TEXT NOT NULL,
    plan_sha256 TEXT NOT NULL,
    policy_passed INTEGER NOT NULL,
    findings_count INTEGER NOT NULL,
    drift_count INTEGER NOT NULL,
    status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rollback_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    plan_sha256 TEXT NOT NULL,
    captured_utc TEXT NOT NULL,
    manifest_json TEXT NOT NULL
);

CREATE TRIGGER IF NOT EXISTS trg_deployment_runs_no_update
BEFORE UPDATE ON deployment_runs
BEGIN
    SELECT RAISE(ABORT, 'deployment_runs es inmutable (WORM audit)');
END;

CREATE TRIGGER IF NOT EXISTS trg_deployment_runs_no_delete
BEFORE DELETE ON deployment_runs
BEGIN
    SELECT RAISE(ABORT, 'deployment_runs es inmutable (WORM audit)');
END;

CREATE TRIGGER IF NOT EXISTS trg_rollback_snapshots_no_update
BEFORE UPDATE ON rollback_snapshots
BEGIN
    SELECT RAISE(ABORT, 'rollback_snapshots es inmutable (WORM audit)');
END;

CREATE TRIGGER IF NOT EXISTS trg_rollback_snapshots_no_delete
BEFORE DELETE ON rollback_snapshots
BEGIN
    SELECT RAISE(ABORT, 'rollback_snapshots es inmutable (WORM audit)');
END;
"""


@dataclass(frozen=True)
class DriftItem:
    resource_path: str
    drift_type: str  # "ADDED" | "MODIFIED" | "REMOVED"
    previous_sha256: str
    current_sha256: str


@dataclass(frozen=True)
class DeploymentPlanReport:
    run_id: str
    executed_utc: str
    environment: str
    action: str
    status: str  # "PLANNED" | "APPLIED" | "BLOCKED_POLICY" | "BLOCKED_APPROVAL"
    approval_ticket: str
    plan_sha256: str
    policy_passed: bool
    checks_passed_count: int
    findings_count: int
    drift_items: list[DriftItem]
    rollback_snapshot_id: str | None
    compliance_csv_path: str
    summary_json_path: str


def _get_inproc_lock(target: Path) -> threading.Lock:
    key = target.resolve()
    with _AUDIT_LOCKS_GUARD:
        lk = _AUDIT_LOCKS.get(key)
        if lk is None:
            lk = threading.Lock()
            _AUDIT_LOCKS[key] = lk
        return lk


def _try_acquire_os_lock(fd: int) -> bool:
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


@contextmanager
def _devsecops_commit_lock(db_path: Path, timeout_seconds: float = 15.0) -> Iterator[None]:
    """Exclusión mutua cross-hilo y cross-proceso garantizada por lock del kernel SO + token de propiedad."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    os_lock_path = db_path.parent / ".devsecops_audit.flock"
    marker_path = db_path.parent / ".devsecops_audit.lock"
    inproc = _get_inproc_lock(os_lock_path)
    if not inproc.acquire(timeout=timeout_seconds):
        raise TimeoutError(f"No se pudo adquirir lock intra-proceso DevSecOps tras {timeout_seconds}s.")

    owner_token = f"{os.getpid()}:{uuid.uuid4().hex}"
    lock_fd: int | None = None
    try:
        deadline = time.monotonic() + timeout_seconds
        while True:
            try:
                lock_fd = os.open(str(os_lock_path), os.O_CREAT | os.O_RDWR)
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"No se pudo abrir archivo lock DevSecOps tras {timeout_seconds}s.")
                time.sleep(0.01)
                continue
            if _try_acquire_os_lock(lock_fd):
                break
            os.close(lock_fd)
            lock_fd = None
            if time.monotonic() >= deadline:
                raise TimeoutError(f"No se pudo adquirir lock exclusivo SO DevSecOps tras {timeout_seconds}s.")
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


def _open_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA busy_timeout = 10000;")
    conn.executescript(AUDIT_DDL)
    return conn


def _hash_normalized_file(path: Path) -> str:
    """Normaliza saltos CRLF -> LF antes de calcular SHA-256 para evitar falso drift entre Windows y Linux."""
    raw = path.read_text(encoding="utf-8")
    normalized = raw.replace("\r\n", "\n").replace("\r", "\n")
    return sha256_text(normalized)


def _manifest_plan_sha(files: dict[str, str]) -> str:
    canonical = json.dumps(files, sort_keys=True, separators=(",", ":"))
    return sha256_text(canonical)


def compute_environment_manifest(project_root: Path, environment: str) -> tuple[dict[str, str], str]:
    """Calcula mapa determinístico archivo->SHA-256 (LF normalizado) de Terraform, K8s y políticas del ambiente."""
    root = project_root.resolve()
    files: dict[str, str] = {}
    targets = [
        root / "terraform" / "modules",
        root / "terraform" / "environments" / environment,
        root / "k8s" / "base",
        root / "k8s" / "overlays" / environment,
        root / "policies",
    ]
    for folder in targets:
        if not folder.exists():
            continue
        for fp in sorted(folder.rglob("*")):
            if fp.is_file() and fp.suffix.lower() in {".tf", ".tfvars", ".yaml", ".yml"}:
                rel = fp.relative_to(root).as_posix()
                files[rel] = _hash_normalized_file(fp)
    return files, _manifest_plan_sha(files)


def detect_drift(
    previous_manifest: dict[str, str],
    current_manifest: dict[str, str],
) -> list[DriftItem]:
    """Detecta cambios (ADDED/MODIFIED/REMOVED) entre el último snapshot aplicado y el estado deseado actual."""
    drifts: list[DriftItem] = []
    all_keys = sorted(set(previous_manifest.keys()) | set(current_manifest.keys()))
    for key in all_keys:
        prev = previous_manifest.get(key, "")
        curr = current_manifest.get(key, "")
        if not prev and curr:
            drifts.append(DriftItem(key, "ADDED", "", curr))
        elif prev and not curr:
            drifts.append(DriftItem(key, "REMOVED", prev, ""))
        elif prev != curr:
            drifts.append(DriftItem(key, "MODIFIED", prev, curr))
    return drifts


def _write_sanitized_csv_atomic(out_path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(f".{out_path.name}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        with tmp_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(headers)
            for row in rows:
                writer.writerow(sanitize_csv_values_batch(["" if v is None else str(v) for v in row]))
        os.replace(tmp_path, out_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return out_path


def _write_json_atomic(out_path: Path, payload: dict[str, Any]) -> Path:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(f".{out_path.name}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp_path, out_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return out_path


def run_devsecops_cycle(
    config: DevSecOpsConfig,
    *,
    action: str = "plan",
    approval_ticket: str | None = None,
) -> tuple[DeploymentPlanReport, IaCScanReport]:
    """Ejecuta escaneo Policy-as-Code -> detección de drift -> gate prod -> snapshot WORM bajo lock exclusivo SO."""
    if action not in {"plan", "apply"}:
        raise ValueError(f"action inválida: '{action}'. Use 'plan' o 'apply'.")
    if config.execution_mode == "cloud":
        raise RuntimeError(
            "EXECUTION_MODE='cloud' requiere ejecutar vía scripts/deploy_iac.ps1 o GitHub Actions OIDC "
            "con Terraform y kubectl instalados (sin fallback silencioso)."
        )

    ticket = config.prod_approval_ticket if approval_ticket is None else approval_ticket.strip()
    if not SAFE_TICKET_RE.match(ticket):
        raise ValueError(f"approval_ticket inválido (esperado CHG-xxxx o APR-xxxx): '{ticket}'")
    run_id = validate_run_id(f"iac-{config.target_env}-{uuid.uuid4().hex[:10]}")
    executed_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    with _devsecops_commit_lock(config.audit_db_path):
        scan = scan_devsecops_repository(config.project_root)
        curr_manifest, plan_sha = compute_environment_manifest(config.project_root, config.target_env)

        with closing(_open_db(config.audit_db_path)) as conn:
            prev_row = conn.execute(
                """
                SELECT manifest_json FROM rollback_snapshots
                WHERE environment = ?
                ORDER BY captured_utc DESC, rowid DESC
                LIMIT 1
                """,
                (config.target_env,),
            ).fetchone()
            prev_manifest = json.loads(prev_row[0]) if prev_row else {}
            drift_items = detect_drift(prev_manifest, curr_manifest)

            snapshot_id: str | None = None
            if not scan.passed:
                status = "BLOCKED_POLICY"
            elif action == "apply" and config.target_env == "prod" and not ticket:
                status = "BLOCKED_APPROVAL"
            elif action == "apply":
                status = "APPLIED"
                snapshot_id = f"snap-{config.target_env}-{uuid.uuid4().hex[:10]}"
                conn.execute(
                    """
                    INSERT INTO rollback_snapshots (snapshot_id, run_id, environment, plan_sha256, captured_utc, manifest_json)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        snapshot_id,
                        run_id,
                        config.target_env,
                        plan_sha,
                        executed_utc,
                        json.dumps(curr_manifest, sort_keys=True),
                    ),
                )
            else:
                status = "PLANNED"

            conn.execute(
                """
                INSERT INTO deployment_runs (
                    run_id, executed_utc, environment, action, approval_ticket,
                    plan_sha256, policy_passed, findings_count, drift_count, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    executed_utc,
                    config.target_env,
                    action,
                    ticket,
                    plan_sha,
                    1 if scan.passed else 0,
                    len(scan.findings),
                    len(drift_items),
                    status,
                ),
            )
            conn.commit()
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

        comp_csv = _write_sanitized_csv_atomic(
            safe_subpath(config.reports_dir, f"iac_compliance_{config.target_env}.csv"),
            ["rule_id", "severity", "artifact", "message"],
            [[f.rule_id, f.severity, f.artifact, f.message] for f in scan.findings],
        )
        summary_json = safe_subpath(config.reports_dir, f"devsecops_summary_{config.target_env}.json")
        report = DeploymentPlanReport(
            run_id=run_id,
            executed_utc=executed_utc,
            environment=config.target_env,
            action=action,
            status=status,
            approval_ticket=ticket,
            plan_sha256=plan_sha,
            policy_passed=scan.passed,
            checks_passed_count=len(scan.checks_passed),
            findings_count=len(scan.findings),
            drift_items=drift_items,
            rollback_snapshot_id=snapshot_id,
            compliance_csv_path=str(comp_csv),
            summary_json_path=str(summary_json),
        )
        _write_json_atomic(summary_json, dataclasses.asdict(report))
        return report, scan


def generate_rollback_plan(config: DevSecOpsConfig, snapshot_id: str) -> dict[str, Any]:
    """Genera un plan determinístico de rollback verificando integridad SHA-256 del snapshot almacenado."""
    safe_snap = validate_run_id(snapshot_id)
    with closing(_open_db(config.audit_db_path)) as conn:
        row = conn.execute(
            "SELECT environment, plan_sha256, captured_utc, manifest_json FROM rollback_snapshots WHERE snapshot_id = ?",
            (safe_snap,),
        ).fetchone()
    if row is None:
        raise KeyError(f"Snapshot de rollback no encontrado: '{safe_snap}'")
    env, target_sha, captured_utc, manifest_json = row
    target_manifest = json.loads(manifest_json)
    recomputed_sha = _manifest_plan_sha(target_manifest)
    if recomputed_sha != target_sha:
        raise ValueError(
            f"Integridad del snapshot '{safe_snap}' comprometida: esperado {target_sha}, calculado {recomputed_sha}."
        )
    curr_manifest, curr_sha = compute_environment_manifest(config.project_root, env)
    diffs = detect_drift(curr_manifest, target_manifest)
    return {
        "snapshot_id": safe_snap,
        "environment": env,
        "captured_utc": captured_utc,
        "current_plan_sha256": curr_sha,
        "target_plan_sha256": target_sha,
        "integrity_verified": True,
        "changes_required": len(diffs),
        "steps": [dataclasses.asdict(d) for d in diffs],
    }
