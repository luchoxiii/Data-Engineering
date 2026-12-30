"""Escáner Policy-as-Code estricto para Terraform HCL, Kubernetes/Kustomize, Containerfile, GitHub Actions y secretos."""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from .security import scan_for_secrets

OPEN_CIDR_RE = re.compile(
    r"""(?:ipv6_)?cidr_blocks\s*=\s*\[[^\]]*(?:["']0\.0\.0\.0/0["']|["']::/0["'])[^\]]*\]""",
    re.DOTALL,
)
MUTABLE_LATEST_RE = re.compile(r"""^\s*(?:-\s*)?image\s*:\s*[^\s#]+:latest\b""", re.MULTILINE)
TF_ENCRYPT_TRUE_RE = re.compile(r"""\bencrypt\s*=\s*true\b""")
TF_DYNAMO_RE = re.compile(r"""\bdynamodb_table\s*=\s*"[^"]+" """)
TF_DYNAMO_TABLE_RE = re.compile(r"""\bdynamodb_table\s*=\s*"[^"]+"\s*""")
TF_KEY_ROTATION_TRUE_RE = re.compile(r"""\benable_key_rotation\s*=\s*true\b""")
TF_PROVIDER_AWS_RE = re.compile(r"""\bprovider\s+"aws"\s*\{""")
OCI_NONROOT_USER_RE = re.compile(r"""^\s*USER\s+(?!root\b|0\b)[A-Za-z0-9_.-]+\s*$""", re.MULTILINE)
OCI_FQDN_PYTHON_RE = re.compile(r"""^\s*FROM\s+docker\.io/library/python:[0-9]+(?:\.[0-9]+)*[^\s]*""", re.MULTILINE)

WORKLOAD_KINDS = frozenset({"Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob"})


@dataclass(frozen=True)
class PolicyFinding:
    rule_id: str
    severity: str  # CRITICAL | HIGH | MEDIUM
    artifact: str
    message: str


@dataclass(frozen=True)
class IaCScanReport:
    passed: bool
    checks_passed: list[str]
    findings: list[PolicyFinding] = field(default_factory=list)
    environments_scanned: list[str] = field(default_factory=list)


def _strip_hcl_comments(text: str) -> str:
    """Elimina comentarios HCL (# y //) para impedir bypass de reglas mediante texto comentado."""
    cleaned_lines: list[str] = []
    for line in text.splitlines():
        out: list[str] = []
        in_str = False
        i = 0
        while i < len(line):
            ch = line[i]
            if ch == '"' and (i == 0 or line[i - 1] != "\\"):
                in_str = not in_str
                out.append(ch)
            elif not in_str and ch == "#":
                break
            elif not in_str and ch == "/" and i + 1 < len(line) and line[i + 1] == "/":
                break
            else:
                out.append(ch)
            i += 1
        cleaned_lines.append("".join(out))
    return "\n".join(cleaned_lines)


def _check_pod_spec_hardened(pod_spec: dict[str, Any]) -> bool:
    if not isinstance(pod_spec, dict):
        return False
    if pod_spec.get("hostNetwork") is True or pod_spec.get("hostPID") is True or pod_spec.get("hostIPC") is True:
        return False
    if pod_spec.get("automountServiceAccountToken") is not False:
        return False
    pod_sc = pod_spec.get("securityContext") or {}
    if pod_sc.get("runAsNonRoot") is not True:
        return False
    seccomp = pod_sc.get("seccompProfile") or {}
    if seccomp.get("type") != "RuntimeDefault":
        return False

    containers = list(pod_spec.get("containers") or [])
    init_containers = list(pod_spec.get("initContainers") or [])
    all_containers = containers + init_containers
    if not containers:
        return False
    for c in all_containers:
        if not isinstance(c, dict):
            return False
        csc = c.get("securityContext") or {}
        if csc.get("allowPrivilegeEscalation") is not False:
            return False
        if csc.get("readOnlyRootFilesystem") is not True:
            return False
        if csc.get("privileged") is True:
            return False
        drop_caps = (csc.get("capabilities") or {}).get("drop") or []
        if "ALL" not in drop_caps:
            return False
    return True


def _extract_pod_spec(doc: dict[str, Any]) -> dict[str, Any]:
    kind = doc.get("kind")
    if kind == "CronJob":
        return (
            doc.get("spec", {})
            .get("jobTemplate", {})
            .get("spec", {})
            .get("template", {})
            .get("spec", {})
        )
    return doc.get("spec", {}).get("template", {}).get("spec", {})


def scan_devsecops_repository(project_root: Path) -> IaCScanReport:
    """Ejecuta auditoría integral DevSecOps/Policy-as-Code sobre IaC, K8s/Kustomize, CI/CD, Containerfile y código."""
    root = project_root.resolve()
    checks: list[str] = []
    findings: list[PolicyFinding] = []
    envs_found: list[str] = []
    fail_severities: set[str] = {"CRITICAL", "HIGH"}

    # 1. Reglas declarativas YAML presentes y parseables
    rules_path = root / "policies" / "iac_security_rules.yaml"
    if not rules_path.exists():
        findings.append(PolicyFinding("POL-000", "CRITICAL", "policies/iac_security_rules.yaml", "Falta catálogo de reglas Policy-as-Code."))
    else:
        try:
            rules_doc = yaml.safe_load(rules_path.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            rules_doc = None
            findings.append(PolicyFinding("POL-000", "CRITICAL", "policies/iac_security_rules.yaml", f"YAML de reglas inválido: {exc}"))
        if isinstance(rules_doc, dict) and len(rules_doc.get("rules", [])) >= 8:
            cfg_sevs = rules_doc.get("fail_on_severities")
            if isinstance(cfg_sevs, list) and cfg_sevs:
                fail_severities = {str(s).strip().upper() for s in cfg_sevs}
            checks.append("policy_as_code_catalog_loaded")
        elif rules_doc is not None:
            findings.append(PolicyFinding("POL-000", "HIGH", "policies/iac_security_rules.yaml", "Catálogo de reglas incompleto."))

    # 2. Terraform multi-ambiente: backend S3 cifrado (encrypt=true) + DynamoDB state locking + provider aws (TF-001)
    for env in ("dev", "staging", "prod"):
        env_dir = root / "terraform" / "environments" / env
        backend_tf = env_dir / "backend.tf"
        main_tf = env_dir / "main.tf"
        if backend_tf.exists() and main_tf.exists():
            envs_found.append(env)
            btxt = _strip_hcl_comments(backend_tf.read_text(encoding="utf-8"))
            mtxt = _strip_hcl_comments(main_tf.read_text(encoding="utf-8"))
            if (
                'backend "s3"' not in btxt
                or not TF_DYNAMO_TABLE_RE.search(btxt)
                or not TF_ENCRYPT_TRUE_RE.search(btxt)
            ):
                findings.append(
                    PolicyFinding(
                        "TF-001",
                        "CRITICAL",
                        f"terraform/environments/{env}/backend.tf",
                        "Falta backend remoto S3 con encrypt = true y dynamodb_table configurada.",
                    )
                )
            if not TF_PROVIDER_AWS_RE.search(mtxt):
                findings.append(
                    PolicyFinding(
                        "TF-001",
                        "HIGH",
                        f"terraform/environments/{env}/main.tf",
                        "Falta bloque provider \"aws\" explícito en el ambiente Terraform.",
                    )
                )
        else:
            findings.append(
                PolicyFinding(
                    "TF-001",
                    "CRITICAL",
                    f"terraform/environments/{env}",
                    f"Ambiente Terraform '{env}' incompleto (requiere backend.tf y main.tf).",
                )
            )
    if len(envs_found) == 3 and not any(f.rule_id == "TF-001" for f in findings):
        checks.append("terraform_multi_env_remote_state_lock")

    # 3. Módulos Terraform Storage (TF-002), KMS/Secrets (TF-003) y Red sin 0.0.0.0/0 ni ::/0 (TF-004)
    storage_tf = root / "terraform" / "modules" / "data_lake_storage" / "main.tf"
    if storage_tf.exists():
        stxt = _strip_hcl_comments(storage_tf.read_text(encoding="utf-8"))
        storage_patterns = (
            r"\bblock_public_acls\s*=\s*true\b",
            r"\bblock_public_policy\s*=\s*true\b",
            r"\bignore_public_acls\s*=\s*true\b",
            r"\brestrict_public_buckets\s*=\s*true\b",
            r'\bstatus\s*=\s*"Enabled"',
            r'\bsse_algorithm\s*=\s*"aws:kms"',
            r'\beffect\s*=\s*"Deny"',
            r'"aws:SecureTransport"',
            r'values\s*=\s*\[\s*"false"\s*\]',
        )
        if all(re.search(pat, stxt) for pat in storage_patterns):
            checks.append("terraform_storage_kms_tls_hardened")
        else:
            findings.append(
                PolicyFinding(
                    "TF-002",
                    "CRITICAL",
                    "terraform/modules/data_lake_storage/main.tf",
                    "Faltan controles activos (= true / Enabled / aws:kms / Deny SecureTransport=false) en S3.",
                )
            )
    else:
        findings.append(PolicyFinding("TF-002", "CRITICAL", "terraform/modules/data_lake_storage/main.tf", "Módulo de almacenamiento ausente."))

    kms_tf = root / "terraform" / "modules" / "secrets_and_kms" / "main.tf"
    if kms_tf.exists():
        ktxt = _strip_hcl_comments(kms_tf.read_text(encoding="utf-8"))
        if TF_KEY_ROTATION_TRUE_RE.search(ktxt) and "aws_secretsmanager_secret" in ktxt and '"*"' not in ktxt:
            checks.append("terraform_kms_rotation_and_least_privilege")
        else:
            findings.append(
                PolicyFinding(
                    "TF-003",
                    "HIGH",
                    "terraform/modules/secrets_and_kms/main.tf",
                    "Falta enable_key_rotation = true, recurso secretsmanager o existe wildcard IAM \"*\".",
                )
            )
    else:
        findings.append(PolicyFinding("TF-003", "HIGH", "terraform/modules/secrets_and_kms/main.tf", "Módulo secrets_and_kms ausente."))

    tf_root = root / "terraform"
    if tf_root.exists():
        for tf_file in sorted(tf_root.rglob("*.tf")):
            tf_clean = _strip_hcl_comments(tf_file.read_text(encoding="utf-8"))
            if OPEN_CIDR_RE.search(tf_clean):
                findings.append(
                    PolicyFinding(
                        "TF-004",
                        "CRITICAL",
                        tf_file.relative_to(root).as_posix(),
                        "Exposición de red 0.0.0.0/0 o ::/0 prohibida en Terraform.",
                    )
                )
        if not any(f.rule_id == "TF-004" for f in findings):
            checks.append("terraform_zero_open_cidr")

    # 4. Kubernetes Security (K8S-001 todos los workloads, K8S-002 NetPol+PSA, K8S-003 sin :latest en base ni overlays)
    k8s_base = root / "k8s" / "base" / "platform-stack.yaml"
    if k8s_base.exists():
        kraw = k8s_base.read_text(encoding="utf-8")
        try:
            docs = [d for d in yaml.safe_load_all(kraw) if isinstance(d, dict)]
        except yaml.YAMLError as exc:
            docs = []
            findings.append(PolicyFinding("K8S-001", "CRITICAL", "k8s/base/platform-stack.yaml", f"YAML Kubernetes inválido: {exc}"))

        if docs:
            netpols = [d for d in docs if d.get("kind") == "NetworkPolicy"]
            has_valid_netpol = False
            for np_doc in netpols:
                spec = np_doc.get("spec") or {}
                ptypes = set(spec.get("policyTypes") or [])
                ingress_rules = spec.get("ingress")
                has_open_ingress = isinstance(ingress_rules, list) and any(r == {} for r in ingress_rules)
                if spec.get("podSelector") == {} and {"Ingress", "Egress"}.issubset(ptypes) and not has_open_ingress:
                    has_valid_netpol = True

            has_ns_restricted = any(
                d.get("kind") == "Namespace"
                and (d.get("metadata", {}).get("labels", {}).get("pod-security.kubernetes.io/enforce") == "restricted")
                for d in docs
            )
            workloads = [d for d in docs if d.get("kind") in WORKLOAD_KINDS]
            all_workloads_hardened = bool(workloads) and all(_check_pod_spec_hardened(_extract_pod_spec(w)) for w in workloads)

            if all_workloads_hardened:
                checks.append("k8s_pod_security_restricted_hardened")
            else:
                findings.append(
                    PolicyFinding(
                        "K8S-001",
                        "CRITICAL",
                        "k8s/base/platform-stack.yaml",
                        "Uno o más workloads/contenedores/initContainers incumplen PodSecurity restricted (non-root, readOnlyRootFS, drop ALL, seccomp, sin host*).",
                    )
                )
            if has_valid_netpol and has_ns_restricted:
                checks.append("k8s_network_policy_default_deny")
            else:
                findings.append(
                    PolicyFinding(
                        "K8S-002",
                        "HIGH",
                        "k8s/base/platform-stack.yaml",
                        "Falta NetworkPolicy default-deny (Ingress+Egress sin ingress abierto) o Namespace PodSecurity restricted.",
                    )
                )

        # Escanear TODOS los YAML bajo k8s/ (base + overlays) contra :latest y sintaxis YAML
        k8s_dir = root / "k8s"
        for kfile in sorted(k8s_dir.rglob("*.y*ml")):
            ktext = kfile.read_text(encoding="utf-8")
            try:
                list(yaml.safe_load_all(ktext))
            except yaml.YAMLError as exc:
                findings.append(PolicyFinding("K8S-001", "CRITICAL", kfile.relative_to(root).as_posix(), f"YAML inválido: {exc}"))
            if MUTABLE_LATEST_RE.search(ktext):
                findings.append(
                    PolicyFinding("K8S-003", "HIGH", kfile.relative_to(root).as_posix(), "Imagen mutable :latest prohibida en Kubernetes.")
                )
        if not any(f.rule_id == "K8S-003" for f in findings):
            checks.append("k8s_pinned_container_images")
    else:
        findings.append(PolicyFinding("K8S-001", "CRITICAL", "k8s/base/platform-stack.yaml", "Faltan manifiestos Kubernetes base."))

    # 5. GitHub Actions DevSecOps workflow parseado con YAML (CI-001: sin id-token global, OIDC y gate en apply prod)
    wf_path = root / ".github" / "workflows" / "devsecops-iac.yml"
    if wf_path.exists():
        try:
            wf_doc = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            wf_doc = None
            findings.append(PolicyFinding("CI-001", "CRITICAL", ".github/workflows/devsecops-iac.yml", f"Workflow YAML inválido: {exc}"))

        if isinstance(wf_doc, dict):
            top_perms = wf_doc.get("permissions")
            overbroad_top = (
                top_perms == "write-all"
                or (isinstance(top_perms, dict) and top_perms.get("id-token") == "write")
            )
            jobs = wf_doc.get("jobs") or {}
            has_trivy = False
            has_tf_validate = False
            apply_jobs_ok = True
            has_apply_job = False

            for _jname, job in jobs.items():
                if not isinstance(job, dict):
                    continue
                steps = job.get("steps") or []
                job_runs_apply = False
                for st in steps:
                    if not isinstance(st, dict):
                        continue
                    uses = str(st.get("uses", ""))
                    run_cmd = str(st.get("run", ""))
                    if "trivy-action" in uses:
                        has_trivy = True
                    if "terraform validate" in run_cmd:
                        has_tf_validate = True
                    if "terraform apply" in run_cmd:
                        job_runs_apply = True
                if job_runs_apply:
                    has_apply_job = True
                    jperms = job.get("permissions") or {}
                    if job.get("environment") != "prod" or not (isinstance(jperms, dict) and jperms.get("id-token") == "write"):
                        apply_jobs_ok = False

            if not overbroad_top and has_trivy and has_tf_validate and has_apply_job and apply_jobs_ok:
                checks.append("github_actions_oidc_sast_prod_gate")
            else:
                findings.append(
                    PolicyFinding(
                        "CI-001",
                        "CRITICAL",
                        ".github/workflows/devsecops-iac.yml",
                        "Workflow CI/CD con permisos globales excesivos o sin Trivy, terraform validate, OIDC por job y gate environment: prod.",
                    )
                )
    else:
        findings.append(PolicyFinding("CI-001", "CRITICAL", ".github/workflows/devsecops-iac.yml", "Workflow DevSecOps faltante."))

    # 6. Containerfile rootless (regex anclado, sin comentarios falsos ni -e editable) + Deploy script CWE-78
    cf = root / "Containerfile"
    if cf.exists():
        cftxt = cf.read_text(encoding="utf-8")
        if (
            OCI_NONROOT_USER_RE.search(cftxt)
            and OCI_FQDN_PYTHON_RE.search(cftxt)
            and "pip install --no-cache-dir -e" not in cftxt
        ):
            checks.append("containerfile_oci_rootless")
        else:
            findings.append(
                PolicyFinding(
                    "OCI-001",
                    "HIGH",
                    "Containerfile",
                    "Containerfile sin USER no-root activo, sin imagen FQDN Python o con instalación editable (-e).",
                )
            )
    else:
        findings.append(PolicyFinding("OCI-001", "HIGH", "Containerfile", "Containerfile ausente."))

    ps1 = root / "scripts" / "deploy_iac.ps1"
    if ps1.exists():
        ptxt = ps1.read_text(encoding="utf-8")
        if "[ValidatePattern" in ptxt and "Set-StrictMode" in ptxt:
            checks.append("deploy_script_cwe78_hardened")
        else:
            findings.append(PolicyFinding("CWE-78", "HIGH", "scripts/deploy_iac.ps1", "Script PowerShell sin ValidatePattern/Set-StrictMode."))
    else:
        findings.append(PolicyFinding("CWE-78", "HIGH", "scripts/deploy_iac.ps1", "Script PowerShell ausente."))

    # 7. AST Python + Cero secretos en código, IaC, K8s, scripts, docs y .env.example (SEC-001)
    scan_exts = {".py", ".tf", ".tfvars", ".yaml", ".yml", ".json", ".ps1", ".sh", ".md"}
    scan_targets: list[Path] = []
    for folder in ("src", "terraform", "k8s", "policies", ".github", "scripts", "docs"):
        base = root / folder
        if base.exists():
            scan_targets.extend(sorted(p for p in base.rglob("*") if p.is_file() and p.suffix.lower() in scan_exts))
    env_ex = root / ".env.example"
    if env_ex.is_file():
        scan_targets.append(env_ex)

    for fpath in scan_targets:
        try:
            txt = fpath.read_text(encoding="utf-8")
        except UnicodeDecodeError as exc:
            findings.append(PolicyFinding("SEC-001", "HIGH", fpath.relative_to(root).as_posix(), f"Archivo no UTF-8: {exc}"))
            continue
        if fpath.suffix.lower() == ".py":
            try:
                ast.parse(txt, filename=str(fpath))
            except SyntaxError as exc:
                findings.append(PolicyFinding("AST-001", "CRITICAL", fpath.relative_to(root).as_posix(), f"Error de sintaxis: {exc}"))
        secret_hits = scan_for_secrets(txt)
        if secret_hits:
            findings.append(
                PolicyFinding("SEC-001", "CRITICAL", fpath.relative_to(root).as_posix(), f"Posible secreto hardcodeado en {secret_hits}")
            )

    if not any(f.rule_id in {"SEC-001", "AST-001"} for f in findings):
        checks.append("zero_hardcoded_secrets_and_ast_clean")

    blocking = [f for f in findings if f.severity.upper() in fail_severities]
    return IaCScanReport(
        passed=len(blocking) == 0,
        checks_passed=checks,
        findings=findings,
        environments_scanned=envs_found,
    )
