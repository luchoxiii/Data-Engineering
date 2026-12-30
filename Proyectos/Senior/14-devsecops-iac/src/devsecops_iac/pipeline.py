"""CLI `devsecops-iac` para auditoría Policy-as-Code, plan/apply con gate prod, drift y rollback."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys

from .config import load_config
from .drift_engine import generate_rollback_plan, run_devsecops_cycle
from .iac_scanner import scan_devsecops_repository
from .logger import configure_logging, get_logger


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="devsecops-iac",
        description="DevSecOps & GitOps IaC Multi-Ambiente (Terraform, Kubernetes, Policy-as-Code, Drift y Rollback).",
    )
    parser.add_argument("--validate-devsecops", action="store_true", help="Ejecuta auditoría completa Policy-as-Code IaC/K8s/CI.")
    parser.add_argument("--env", choices=("dev", "staging", "prod"), default=None, help="Ambiente objetivo.")
    parser.add_argument("--action", choices=("plan", "apply"), default="plan", help="Acción de despliegue local auditable.")
    parser.add_argument("--approval-ticket", type=str, default=None, help="Ticket de aprobación obligatorio para prod apply (ej. CHG-202601).")
    parser.add_argument("--rollback-snapshot", type=str, default=None, help="Genera plan de rollback hacia snapshot_id.")
    parser.add_argument("--json-summary", action="store_true", help="Imprime salida estructurada en JSON.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        cfg = load_config()
        configure_logging(cfg.log_level)
        log = get_logger("devsecops_iac.pipeline")
        if args.env:
            cfg = dataclasses.replace(cfg, target_env=args.env)

        if args.validate_devsecops:
            scan = scan_devsecops_repository(cfg.project_root)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(scan), indent=2, ensure_ascii=False))
            else:
                log.info("DevSecOps IaC validado | passed=%s | checks=%d | findings=%d", scan.passed, len(scan.checks_passed), len(scan.findings))
            return 0 if scan.passed else 1

        if args.rollback_snapshot:
            plan = generate_rollback_plan(cfg, args.rollback_snapshot)
            print(json.dumps(plan, indent=2, ensure_ascii=False))
            return 0

        report, _scan = run_devsecops_cycle(cfg, action=args.action, approval_ticket=args.approval_ticket)
        if args.json_summary:
            print(json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False))
        else:
            log.info(
                "Run %s | env=%s | action=%s | status=%s | drift=%d | findings=%d",
                report.run_id,
                report.environment,
                report.action,
                report.status,
                len(report.drift_items),
                report.findings_count,
            )
        return 0 if report.status in {"PLANNED", "APPLIED"} else 1
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
