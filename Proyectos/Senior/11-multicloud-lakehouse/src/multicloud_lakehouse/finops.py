"""Modelo FinOps parametrizado por región/tarifario distinguiendo estimaciones de costos observados."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping


@dataclass(frozen=True)
class CloudRateCard:
    storage_usd_per_tb: float
    compute_usd_per_node_hr: float
    catalog_flat_usd: float
    egress_usd_per_tb: float
    lock_in_profile: str


DEFAULT_REGIONAL_MULTIPLIERS: dict[str, float] = {
    "us-east-1": 1.00,
    "eu-west-1": 1.07,
    "sa-east-1": 1.28,
    "ap-southeast-1": 1.12,
}

DEFAULT_RATE_CARDS: dict[str, CloudRateCard] = {
    "aws_single_cloud": CloudRateCard(23.0, 1.80, 50.0, 90.0, "high_aws_lock_in"),
    "azure_single_cloud": CloudRateCard(20.8, 1.90, 90.0, 87.0, "high_azure_lock_in"),
    "gcp_single_cloud": CloudRateCard(20.0, 1.63, 60.0, 85.0, "high_gcp_lock_in"),
    "multicloud_naive_raw_replication": CloudRateCard(22.5, 1.85, 120.0, 90.0, "low_high_egress_penalty"),
    "multicloud_optimized_compute_to_data": CloudRateCard(22.5, 1.77, 120.0, 90.0, "minimal_recommended"),
}


@dataclass(frozen=True)
class CloudCostScenario:
    scenario: str
    storage_usd: float
    compute_usd: float
    catalog_governance_usd: float
    egress_usd: float
    total_monthly_usd: float
    lock_in_profile: str
    region: str = "us-east-1"
    effective_date: str = "2026-01-01"
    cost_basis: str = "ESTIMATED_MODEL"  # ESTIMATED_MODEL | OBSERVED_BILLING
    observed_monthly_usd: float | None = None
    variance_vs_observed_usd: float | None = None


def estimate_multicloud_tco(
    storage_tb: float = 10.0,
    compute_node_hours: float = 600.0,
    naive_egress_tb: float = 5.0,
    optimized_egress_tb: float = 0.5,
    *,
    region: str = "us-east-1",
    effective_date: str = "2026-01-01",
    rate_cards: Mapping[str, CloudRateCard] | None = None,
    observed_costs_usd: Mapping[str, float] | None = None,
) -> list[CloudCostScenario]:
    """Calcula costos mensuales estimados (USD) parametrizados por región/fecha y opcionalmente contrasta contra facturación observada."""
    if storage_tb < 0 or compute_node_hours < 0 or naive_egress_tb < 0 or optimized_egress_tb < 0:
        raise ValueError("Los parámetros FinOps deben ser >= 0.")

    region_norm = region.strip().lower()
    if region_norm not in DEFAULT_REGIONAL_MULTIPLIERS:
        raise ValueError(
            f"Región FinOps no soportada: '{region}'. Use una de {sorted(DEFAULT_REGIONAL_MULTIPLIERS)}."
        )
    mult = DEFAULT_REGIONAL_MULTIPLIERS[region_norm]
    cards = dict(DEFAULT_RATE_CARDS)
    if rate_cards:
        cards.update(rate_cards)

    egress_by_scenario = {
        "aws_single_cloud": 0.0,
        "azure_single_cloud": 0.0,
        "gcp_single_cloud": 0.0,
        "multicloud_naive_raw_replication": naive_egress_tb,
        "multicloud_optimized_compute_to_data": optimized_egress_tb,
    }

    scenarios: list[CloudCostScenario] = []
    for name, rc in cards.items():
        eg_tb = egress_by_scenario.get(name, optimized_egress_tb)
        st = round(storage_tb * rc.storage_usd_per_tb * mult, 2)
        cp = round(compute_node_hours * rc.compute_usd_per_node_hr * mult, 2)
        cg = round(rc.catalog_flat_usd, 2)
        eg = round(eg_tb * rc.egress_usd_per_tb * mult, 2)
        est_total = round(st + cp + cg + eg, 2)

        obs = None if not observed_costs_usd or name not in observed_costs_usd else round(float(observed_costs_usd[name]), 2)
        basis = "OBSERVED_BILLING" if obs is not None else "ESTIMATED_MODEL"
        variance = round(obs - est_total, 2) if obs is not None else None
        scenarios.append(
            CloudCostScenario(
                scenario=name,
                storage_usd=st,
                compute_usd=cp,
                catalog_governance_usd=cg,
                egress_usd=eg,
                total_monthly_usd=obs if obs is not None else est_total,
                lock_in_profile=rc.lock_in_profile,
                region=region_norm,
                effective_date=effective_date,
                cost_basis=basis,
                observed_monthly_usd=obs,
                variance_vs_observed_usd=variance,
            )
        )
    return scenarios
