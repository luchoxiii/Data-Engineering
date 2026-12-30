"""Pruebas end-to-end para escáner Policy-as-Code, drift multi-ambiente, gate prod, rollback y WORM."""

from __future__ import annotations

import json
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from devsecops_iac.config import DevSecOpsConfig, PROJECT_ROOT
from devsecops_iac.drift_engine import (
    compute_environment_manifest,
    detect_drift,
    generate_rollback_plan,
    run_devsecops_cycle,
)
from devsecops_iac.iac_scanner import scan_devsecops_repository
from devsecops_iac.pipeline import main as cli_main


def _copy_repo(tmp_path: Path) -> Path:
    dest = tmp_path / "repo"
    for item in (
        "policies",
        "terraform",
        "k8s",
        ".github",
        "scripts",
        "docs",
        "src",
        "Containerfile",
    ):
        src_path = PROJECT_ROOT / item
        dst_path = dest / item
        if src_path.is_dir():
            shutil.copytree(src_path, dst_path)
        else:
            dst_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_path, dst_path)
    return dest


def _make_cfg(root: Path, tmp_path: Path, env: str = "dev", ticket: str = "") -> DevSecOpsConfig:
    return DevSecOpsConfig(
        target_env=env,
        execution_mode="local",
        tf_state_bucket="enterprise-tfstate-devsecops-14",
        tf_state_lock_table="enterprise-tflock-devsecops-14",
        cloud_region="us-east-1",
        prod_approval_ticket=ticket,
        reports_dir=tmp_path / "reports",
        audit_db_path=tmp_path / "warehouse" / "audit.db",
        project_root=root,
        log_level="INFO",
    )


def test_policy_as_code_passes_on_real_repository() -> None:
    report = scan_devsecops_repository(PROJECT_ROOT)
    assert report.passed is True
    assert report.findings == []
    assert set(report.environments_scanned) == {"dev", "staging", "prod"}
    assert "terraform_multi_env_remote_state_lock" in report.checks_passed
    assert "k8s_pod_security_restricted_hardened" in report.checks_passed
    assert "github_actions_oidc_sast_prod_gate" in report.checks_passed


def test_scanner_detects_missing_state_lock_and_open_cidr(tmp_path: Path) -> None:
    repo = _copy_repo(tmp_path)
    backend = repo / "terraform" / "environments" / "dev" / "backend.tf"
    backend.write_text('terraform { backend "local" {} }\n', encoding="utf-8")
    main_tf = repo / "terraform" / "environments" / "dev" / "main.tf"
    main_tf.write_text(
        main_tf.read_text(encoding="utf-8") + '\n# bad\nlocals { cidr_blocks = ["0.0.0.0/0"] }\n',
        encoding="utf-8",
    )

    report = scan_devsecops_repository(repo)
    rule_ids = {f.rule_id for f in report.findings}
    assert report.passed is False
    assert "TF-001" in rule_ids
    assert "TF-004" in rule_ids


def test_scanner_detects_k8s_latest_image_and_privileged_pod(tmp_path: Path) -> None:
    repo = _copy_repo(tmp_path)
    k8s_file = repo / "k8s" / "base" / "platform-stack.yaml"
    txt = k8s_file.read_text(encoding="utf-8")
    txt = txt.replace("runAsNonRoot: true", "runAsNonRoot: false")
    txt = txt.replace("devsecops-iac:0.1.0", "devsecops-iac:latest")
    k8s_file.write_text(txt, encoding="utf-8")

    report = scan_devsecops_repository(repo)
    rule_ids = {f.rule_id for f in report.findings}
    assert report.passed is False
    assert "K8S-001" in rule_ids
    assert "K8S-003" in rule_ids


def test_scanner_detects_injected_secret(tmp_path: Path) -> None:
    repo = _copy_repo(tmp_path)
    fake_aws_key = "AKIA" + "0123456789ABCDEF"
    target = repo / "terraform" / "environments" / "staging" / "main.tf"
    target.write_text(target.read_text(encoding="utf-8") + f'\n# leaked {fake_aws_key}\n', encoding="utf-8")

    report = scan_devsecops_repository(repo)
    assert report.passed is False
    assert any(f.rule_id == "SEC-001" for f in report.findings)


def test_dev_plan_apply_and_prod_approval_gate(tmp_path: Path) -> None:
    repo = _copy_repo(tmp_path)
    cfg_dev = _make_cfg(repo, tmp_path, env="dev")
    plan_rep, scan_rep = run_devsecops_cycle(cfg_dev, action="plan")
    assert scan_rep.passed is True
    assert plan_rep.status == "PLANNED"
    assert plan_rep.rollback_snapshot_id is None
    assert len(plan_rep.drift_items) > 0

    apply_rep, _ = run_devsecops_cycle(cfg_dev, action="apply")
    assert apply_rep.status == "APPLIED"
    assert apply_rep.rollback_snapshot_id is not None

    # Second plan with no file changes -> 0 drift
    clean_plan, _ = run_devsecops_cycle(cfg_dev, action="plan")
    assert clean_plan.status == "PLANNED"
    assert clean_plan.drift_items == []

    # Prod without approval ticket -> BLOCKED_APPROVAL
    cfg_prod = _make_cfg(repo, tmp_path, env="prod", ticket="")
    blocked_rep, _ = run_devsecops_cycle(cfg_prod, action="apply")
    assert blocked_rep.status == "BLOCKED_APPROVAL"
    assert blocked_rep.rollback_snapshot_id is None

    # Prod with valid approval ticket -> APPLIED + snapshot
    approved_rep, _ = run_devsecops_cycle(cfg_prod, action="apply", approval_ticket="CHG-202601")
    assert approved_rep.status == "APPLIED"
    assert approved_rep.approval_ticket == "CHG-202601"
    assert approved_rep.rollback_snapshot_id is not None


def test_drift_detection_and_deterministic_rollback_plan(tmp_path: Path) -> None:
    repo = _copy_repo(tmp_path)
    cfg = _make_cfg(repo, tmp_path, env="staging")
    apply_rep, _ = run_devsecops_cycle(cfg, action="apply")
    assert apply_rep.rollback_snapshot_id is not None

    # Mutate an IaC file and add a new manifest
    k8s_overlay = repo / "k8s" / "overlays" / "staging" / "kustomization.yaml"
    k8s_overlay.write_text(k8s_overlay.read_text(encoding="utf-8") + "\n# drift-change\n", encoding="utf-8")
    extra_tf = repo / "terraform" / "environments" / "staging" / "extra.tf"
    extra_tf.write_text('locals { extra_tag = "drift" }\n', encoding="utf-8")

    plan_after, _ = run_devsecops_cycle(cfg, action="plan")
    drift_types = {d.resource_path: d.drift_type for d in plan_after.drift_items}
    assert drift_types["k8s/overlays/staging/kustomization.yaml"] == "MODIFIED"
    assert drift_types["terraform/environments/staging/extra.tf"] == "ADDED"

    rollback = generate_rollback_plan(cfg, apply_rep.rollback_snapshot_id)
    assert rollback["environment"] == "staging"
    assert rollback["changes_required"] == 2
    step_types = {s["resource_path"]: s["drift_type"] for s in rollback["steps"]}
    assert step_types["k8s/overlays/staging/kustomization.yaml"] == "MODIFIED"
    assert step_types["terraform/environments/staging/extra.tf"] == "REMOVED"


def test_detect_drift_unit_all_three_types() -> None:
    prev = {"a.tf": "111", "b.tf": "222"}
    curr = {"b.tf": "999", "c.tf": "333"}
    items = detect_drift(prev, curr)
    assert [(i.resource_path, i.drift_type) for i in items] == [
        ("a.tf", "REMOVED"),
        ("b.tf", "MODIFIED"),
        ("c.tf", "ADDED"),
    ]


def test_worm_audit_table_blocks_update_and_delete(tmp_path: Path) -> None:
    repo = _copy_repo(tmp_path)
    cfg = _make_cfg(repo, tmp_path, env="dev")
    rep, _ = run_devsecops_cycle(cfg, action="apply")

    with closing(sqlite3.connect(str(cfg.audit_db_path))) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="WORM"):
            conn.execute("UPDATE deployment_runs SET status = 'TAMPERED' WHERE run_id = ?", (rep.run_id,))
        with pytest.raises(sqlite3.IntegrityError, match="WORM"):
            conn.execute("DELETE FROM deployment_runs WHERE run_id = ?", (rep.run_id,))


def test_cli_validate_and_plan_json(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("REPORTS_DIR", str(tmp_path / "reports"))
    monkeypatch.setenv("AUDIT_DB_PATH", str(tmp_path / "audit.db"))

    rc_val = cli_main(["--validate-devsecops", "--json-summary"])
    assert rc_val == 0
    val_payload = json.loads(capsys.readouterr().out)
    assert val_payload["passed"] is True

    rc_plan = cli_main(["--env", "dev", "--action", "plan", "--json-summary"])
    assert rc_plan == 0
    plan_payload = json.loads(capsys.readouterr().out)
    assert plan_payload["status"] == "PLANNED"
    assert plan_payload["environment"] == "dev"

    # Prod apply without approval ticket exits non-zero
    rc_prod_block = cli_main(["--env", "prod", "--action", "apply", "--json-summary"])
    assert rc_prod_block == 1
    prod_payload = json.loads(capsys.readouterr().out)
    assert prod_payload["status"] == "BLOCKED_APPROVAL"


def test_compute_environment_manifest_is_deterministic() -> None:
    files_a, sha_a = compute_environment_manifest(PROJECT_ROOT, "prod")
    files_b, sha_b = compute_environment_manifest(PROJECT_ROOT, "prod")
    assert files_a == files_b
    assert sha_a == sha_b
    assert len(sha_a) == 64


def test_scanner_blocks_false_negatives_hcl_comments_second_deployment_overlays_ci_and_oci(
    tmp_path: Path,
) -> None:
    # 1. encrypt = false, block_public_acls = false, enable_key_rotation = false, multi-CIDR y ::/0
    repo = _copy_repo(tmp_path / "hcl_neg")
    b_tf = repo / "terraform" / "environments" / "dev" / "backend.tf"
    b_tf.write_text(b_tf.read_text(encoding="utf-8").replace("encrypt        = true", "encrypt        = false"), encoding="utf-8")
    st_tf = repo / "terraform" / "modules" / "data_lake_storage" / "main.tf"
    st_tf.write_text(st_tf.read_text(encoding="utf-8").replace("block_public_acls       = true", "block_public_acls       = false"), encoding="utf-8")
    kms_tf = repo / "terraform" / "modules" / "secrets_and_kms" / "main.tf"
    kms_tf.write_text(kms_tf.read_text(encoding="utf-8").replace("enable_key_rotation     = true", "enable_key_rotation     = false"), encoding="utf-8")
    m_tf = repo / "terraform" / "environments" / "prod" / "main.tf"
    m_tf.write_text(
        m_tf.read_text(encoding="utf-8") + '\nlocals { ipv6_cidr_blocks = ["fc00::/7", "::/0"] }\n',
        encoding="utf-8",
    )
    rep1 = scan_devsecops_repository(repo)
    ids1 = {f.rule_id for f in rep1.findings}
    assert rep1.passed is False
    assert {"TF-001", "TF-002", "TF-003", "TF-004"}.issubset(ids1)

    # 2. 2do Deployment privilegiado + overlay con :latest + NetworkPolicy con ingress abierto
    repo2 = _copy_repo(tmp_path / "k8s_neg")
    kbase = repo2 / "k8s" / "base" / "platform-stack.yaml"
    kbase.write_text(
        kbase.read_text(encoding="utf-8")
        + "\n---\napiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: rogue\nspec:\n  template:\n    spec:\n      hostNetwork: true\n      containers:\n        - name: c\n          image: ghcr.io/a/b:1.0\n",
        encoding="utf-8",
    )
    ov = repo2 / "k8s" / "overlays" / "dev" / "kustomization.yaml"
    ov.write_text(ov.read_text(encoding="utf-8") + "\n# bad image\nimage: ghcr.io/a/b:latest\n", encoding="utf-8")
    rep2 = scan_devsecops_repository(repo2)
    ids2 = {f.rule_id for f in rep2.findings}
    assert rep2.passed is False
    assert {"K8S-001", "K8S-003"}.issubset(ids2)

    # 3. Workflow con id-token: write global + Containerfile con USER comentado
    repo3 = _copy_repo(tmp_path / "ci_oci_neg")
    wf = repo3 / ".github" / "workflows" / "devsecops-iac.yml"
    wf.write_text(wf.read_text(encoding="utf-8").replace("permissions:\n  contents: read", "permissions:\n  contents: read\n  id-token: write"), encoding="utf-8")
    cf = repo3 / "Containerfile"
    cf.write_text(cf.read_text(encoding="utf-8").replace("USER appuser", "# USER appuser"), encoding="utf-8")
    rep3 = scan_devsecops_repository(repo3)
    ids3 = {f.rule_id for f in rep3.findings}
    assert rep3.passed is False
    assert {"CI-001", "OCI-001"}.issubset(ids3)


def test_rollback_snapshots_worm_crlf_normalization_and_multiprocess_lock(
    tmp_path: Path,
) -> None:
    import subprocess
    import sys
    import time

    # 1. CRLF vs LF no provoca falso drift en compute_environment_manifest
    repo = _copy_repo(tmp_path / "crlf_repo")
    _, sha_lf = compute_environment_manifest(repo, "dev")
    dev_main = repo / "terraform" / "environments" / "dev" / "main.tf"
    dev_main.write_bytes(dev_main.read_text(encoding="utf-8").replace("\n", "\r\n").encode("utf-8"))
    _, sha_crlf = compute_environment_manifest(repo, "dev")
    assert sha_lf == sha_crlf

    # 2. rollback_snapshots protegida por WORM + integridad verificada en generate_rollback_plan
    cfg = _make_cfg(repo, tmp_path / "worm_snap", env="dev")
    rep, _ = run_devsecops_cycle(cfg, action="apply")
    assert rep.rollback_snapshot_id is not None
    rb = generate_rollback_plan(cfg, rep.rollback_snapshot_id)
    assert rb["integrity_verified"] is True
    with closing(sqlite3.connect(str(cfg.audit_db_path))) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="WORM"):
            conn.execute("UPDATE rollback_snapshots SET manifest_json = '{}' WHERE snapshot_id = ?", (rep.rollback_snapshot_id,))
        with pytest.raises(sqlite3.IntegrityError, match="WORM"):
            conn.execute("DELETE FROM rollback_snapshots WHERE snapshot_id = ?", (rep.rollback_snapshot_id,))

    # 3. Lock exclusivo SO entre dos procesos reales
    db_path = tmp_path / "mp_audit" / "audit.db"
    ev_log = tmp_path / "mp_14.log"
    worker = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "from devsecops_iac.drift_engine import _devsecops_commit_lock\n"
        "db, logf, tag, hold = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], float(sys.argv[4])\n"
        "with _devsecops_commit_lock(db, timeout_seconds=10.0):\n"
        "    with logf.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'{tag}:enter\\n')\n"
        "    time.sleep(hold)\n"
        "    with logf.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'{tag}:exit\\n')\n"
    )
    pa = subprocess.Popen([sys.executable, "-c", worker, str(db_path), str(ev_log), "A", "0.3"])
    pb: subprocess.Popen[bytes] | None = None
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if ev_log.exists() and "A:enter" in ev_log.read_text(encoding="utf-8"):
                break
            time.sleep(0.01)
        time.sleep(0.06)
        pb = subprocess.Popen([sys.executable, "-c", worker, str(db_path), str(ev_log), "B", "0.05"])
        assert pa.wait(timeout=10) == 0
        assert pb.wait(timeout=10) == 0
    finally:
        if pa.poll() is None:
            pa.kill()
            pa.wait(timeout=5)
        if pb is not None and pb.poll() is None:
            pb.kill()
            pb.wait(timeout=5)
    assert [ln.strip() for ln in ev_log.read_text(encoding="utf-8").splitlines() if ln.strip()] == [
        "A:enter",
        "A:exit",
        "B:enter",
        "B:exit",
    ]

