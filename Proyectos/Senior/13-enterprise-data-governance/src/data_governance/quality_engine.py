"""Motor de calidad de datos compatible con Great Expectations (suites, dimensiones y retención)."""

from __future__ import annotations

import csv
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from .security import check_file_size, validate_iso_date


@dataclass(frozen=True)
class ExpectationOutcome:
    expectation_type: str
    dimension: str
    column: str
    passed: bool
    unexpected_count: int
    details: str
    unexpected_pct: float = 0.0
    critical: bool = False


@dataclass(frozen=True)
class DatasetQualityReport:
    dataset_id: str
    suite_name: str
    row_count: int
    expectations_total: int
    expectations_passed: int
    dq_score_pct: float
    retention_violations: int
    sla_met: bool
    freshness_sla_met: bool = True
    affected_row_rate_pct: float = 0.0
    row_weighted_dq_score_pct: float = 100.0
    critical_failures: int = 0
    outcomes: list[ExpectationOutcome] = field(default_factory=list)


def load_csv_checked(csv_path: Path, max_mb: int) -> tuple[list[str], list[dict[str, str]]]:
    """Lee CSV validando tamaño (CWE-400) y rechazando encabezados duplicados tras normalizar."""
    check_file_size(csv_path, max_mb)
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        raw_hdr = next(reader, None)
        if not raw_hdr:
            raise ValueError(f"CSV vacío sin encabezados: {csv_path.name}")
        headers = [h.strip().lower() for h in raw_hdr]
        seen: set[str] = set()
        dups = sorted({h for h in headers if h in seen or seen.add(h)})
        if dups:
            raise ValueError(f"Encabezados CSV duplicados en '{csv_path.name}': {dups}")
        rows: list[dict[str, str]] = []
        for row_idx, vals in enumerate(reader, start=2):
            if not vals or all(v.strip() == "" for v in vals):
                continue
            if len(vals) > len(headers):
                raise ValueError(
                    f"Fila {row_idx} en '{csv_path.name}' contiene columnas extra ({len(vals)} > {len(headers)})."
                )
            rows.append({col: (vals[i].strip() if i < len(vals) else "") for i, col in enumerate(headers)})
    return headers, rows


def _eval_single_expectation(
    exp: dict[str, Any],
    headers: list[str],
    rows: list[dict[str, str]],
) -> ExpectationOutcome:
    etype = str(exp["expectation_type"])
    dim = str(exp.get("dimension", "validity"))
    kw: dict[str, Any] = exp.get("kwargs", {})
    col = str(kw.get("column", "*"))
    is_crit = bool(exp.get("critical", False))
    n_rows = len(rows)

    def _pct(bad_cnt: int) -> float:
        return round((100.0 * bad_cnt / n_rows), 2) if n_rows > 0 else (0.0 if bad_cnt == 0 else 100.0)

    if etype == "expect_table_row_count_to_be_between":
        min_v = int(kw.get("min_value", 0))
        max_v = int(kw.get("max_value", 10_000_000))
        ok = min_v <= n_rows <= max_v
        return ExpectationOutcome(etype, dim, "*", ok, 0 if ok else 1, f"rows={n_rows} expected=[{min_v},{max_v}]", 0.0 if ok else 100.0, is_crit)

    if col not in headers:
        return ExpectationOutcome(etype, dim, col, False, max(1, n_rows), f"Columna faltante: '{col}'", 100.0, is_crit)

    vals = [r.get(col, "") for r in rows]

    if etype == "expect_column_values_to_not_be_null":
        bad = sum(1 for v in vals if v == "" or v.lower() in {"null", "none", "nan", "n/a"})
        return ExpectationOutcome(etype, dim, col, bad == 0, bad, f"nulls={bad}", _pct(bad), is_crit)

    if etype == "expect_column_values_to_be_unique":
        seen: set[str] = set()
        dups = 0
        for v in vals:
            if v in seen:
                dups += 1
            else:
                seen.add(v)
        return ExpectationOutcome(etype, dim, col, dups == 0, dups, f"duplicates={dups}", _pct(dups), is_crit)

    if etype == "expect_column_values_to_be_in_set":
        allowed = {str(x) for x in kw.get("value_set", [])}
        bad = sum(1 for v in vals if v not in allowed)
        return ExpectationOutcome(etype, dim, col, bad == 0, bad, f"out_of_set={bad}", _pct(bad), is_crit)

    if etype == "expect_column_values_to_be_between":
        min_v = float(kw.get("min_value", float("-inf")))
        max_v = float(kw.get("max_value", float("inf")))
        bad = 0
        for v in vals:
            try:
                f = float(v)
                if not math.isfinite(f) or f < min_v or f > max_v:
                    bad += 1
            except ValueError:
                bad += 1
        return ExpectationOutcome(etype, dim, col, bad == 0, bad, f"out_of_range={bad}", _pct(bad), is_crit)

    if etype == "expect_column_values_to_match_regex":
        pat = re.compile(str(kw["regex"]))
        bad = sum(1 for v in vals if not pat.fullmatch(v))
        return ExpectationOutcome(etype, dim, col, bad == 0, bad, f"regex_mismatch={bad}", _pct(bad), is_crit)

    if etype == "expect_column_values_to_not_match_regex":
        pat = re.compile(str(kw["regex"]))
        bad = sum(1 for v in vals if pat.search(v))
        return ExpectationOutcome(etype, dim, col, bad == 0, bad, f"forbidden_regex_hits={bad}", _pct(bad), is_crit)

    raise ValueError(f"Expectation no soportada: '{etype}'")


def parse_utc_timestamp_or_date(raw: str) -> datetime:
    """Parsea timestamp ISO-8601 UTC con precisión sub-horaria o fecha YYYY-MM-DD (00:00:00Z)."""
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError("Fecha/timestamp vacío.")
    if "T" in cleaned or " " in cleaned:
        iso = cleaned.replace(" ", "T").replace("Z", "+00:00")
        dt = datetime.fromisoformat(iso)
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    d = validate_iso_date(cleaned)
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)


def _normalize_reference_utc(reference_date: date | datetime) -> tuple[datetime, date, bool]:
    """Normaliza la fecha o timestamp de referencia estrictamente a UTC."""
    if isinstance(reference_date, datetime):
        ref_utc = (
            reference_date.replace(tzinfo=timezone.utc)
            if reference_date.tzinfo is None
            else reference_date.astimezone(timezone.utc)
        )
        return ref_utc, ref_utc.date(), True
    return datetime(reference_date.year, reference_date.month, reference_date.day, tzinfo=timezone.utc), reference_date, False


def count_retention_violations(
    rows: list[dict[str, str]],
    date_column: str,
    retention_days: int,
    reference_date: date | datetime,
) -> int:
    """Cuenta registros cuya antigüedad excede `retention_days` o con fecha vacía/inválida/futura en UTC estricto (GDPR/SOX)."""
    if not date_column or retention_days <= 0:
        return 0
    ref_utc, ref_d, ref_has_time = _normalize_reference_utc(reference_date)
    col_key = date_column.strip().lower()
    violations = 0
    for r in rows:
        raw_d = r.get(col_key, "").strip()
        if not raw_d:
            violations += 1
            continue
        try:
            rec_dt = parse_utc_timestamp_or_date(raw_d)
        except ValueError:
            violations += 1
            continue
        row_has_time = ("T" in raw_d) or (" " in raw_d)
        if ref_has_time and row_has_time:
            delta_s = (ref_utc - rec_dt).total_seconds()
            if delta_s > float(retention_days) * 86400.0 or delta_s < 0.0:
                violations += 1
        else:
            age_days = (ref_d - rec_dt.date()).days
            if age_days > retention_days or age_days < 0:
                violations += 1
    return violations


def check_freshness_sla(
    rows: list[dict[str, str]],
    date_column: str,
    sla_freshness_hours: int,
    reference_date: date | datetime,
) -> bool:
    """Verifica el SLA de frescura usando precisión horaria/timestamp UTC real contra `reference_date`."""
    if not date_column or sla_freshness_hours <= 0:
        return True
    col_key = date_column.strip().lower()
    valid_dts: list[datetime] = []
    for r in rows:
        raw_d = r.get(col_key, "").strip()
        if not raw_d:
            continue
        try:
            valid_dts.append(parse_utc_timestamp_or_date(raw_d))
        except ValueError:
            continue
    if not valid_dts:
        return False
    latest = max(valid_dts)
    ref_utc, _, _ = _normalize_reference_utc(reference_date)
    age_hours = (ref_utc - latest).total_seconds() / 3600.0
    return 0.0 <= age_hours <= float(sla_freshness_hours)


def evaluate_dataset_suite(
    dataset_id: str,
    csv_path: Path,
    suite_spec: dict[str, Any],
    date_column: str,
    retention_days: int,
    min_dq_score_pct: float,
    max_input_file_mb: int,
    reference_date: date | datetime | None = None,
    sla_freshness_hours: int = 0,
    min_row_count: int = 1,
) -> tuple[DatasetQualityReport, list[dict[str, str]]]:
    """Ejecuta la suite Great Expectations completa, volumen mínimo obligatorio, frescura SLA horaria UTC y retención."""
    headers, rows = load_csv_checked(csv_path, max_input_file_mb)
    expectations = list(suite_spec.get("expectations", []))
    allows_empty = any(
        e.get("expectation_type") == "expect_table_row_count_to_be_between"
        and int(e.get("kwargs", {}).get("min_value", 1)) == 0
        for e in expectations
    )
    outcomes = [_eval_single_expectation(e, headers, rows) for e in expectations]
    volume_failed = (min_row_count > 0 and not allows_empty and len(rows) < min_row_count)
    if volume_failed:
        outcomes.append(
            ExpectationOutcome(
                expectation_type="expect_table_row_count_to_be_between",
                dimension="completeness",
                column="*",
                passed=False,
                unexpected_count=1,
                details=f"rows={len(rows)} expected>={min_row_count}",
                unexpected_pct=100.0,
                critical=True,
            )
        )
    passed_cnt = sum(1 for o in outcomes if o.passed)
    total_cnt = len(outcomes)
    if volume_failed:
        score = 0.0
        affected_rate = 100.0
        row_weighted_score = 0.0
    else:
        score = round((100.0 * passed_cnt / total_cnt), 2) if total_cnt > 0 else 0.0
        affected_rate = round(sum(o.unexpected_pct for o in outcomes) / total_cnt, 2) if total_cnt > 0 else 0.0
        row_weighted_score = round(max(0.0, 100.0 - affected_rate), 2) if total_cnt > 0 else 0.0
    crit_failures = sum(1 for o in outcomes if o.critical and not o.passed)

    ref_val: date | datetime = reference_date if reference_date is not None else datetime.now(timezone.utc)
    ret_violations = count_retention_violations(rows, date_column, retention_days, ref_val)
    fresh_ok = check_freshness_sla(rows, date_column, sla_freshness_hours, ref_val)

    report = DatasetQualityReport(
        dataset_id=dataset_id,
        suite_name=str(suite_spec.get("expectation_suite_name", f"suite_{dataset_id}")),
        row_count=len(rows),
        expectations_total=total_cnt,
        expectations_passed=passed_cnt,
        dq_score_pct=score,
        retention_violations=ret_violations,
        sla_met=(score >= min_dq_score_pct and row_weighted_score >= min_dq_score_pct and crit_failures == 0 and fresh_ok),
        freshness_sla_met=fresh_ok,
        affected_row_rate_pct=affected_rate,
        row_weighted_dq_score_pct=row_weighted_score,
        critical_failures=crit_failures,
        outcomes=outcomes,
    )
    return report, rows


def load_expectation_suites(suites_yaml: Path) -> dict[str, dict[str, Any]]:
    raw = yaml.safe_load(suites_yaml.read_text(encoding="utf-8")) or {}
    return dict(raw.get("suites", {}))
