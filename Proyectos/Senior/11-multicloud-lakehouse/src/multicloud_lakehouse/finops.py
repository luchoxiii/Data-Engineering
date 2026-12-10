"""Modelo FinOps de estimación de costos mensuales y trade-offs de egress multi-cloud."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class CloudCostScenario:
    scenario: str
    storage_usd: float
    compute_usd: float
    catalog_governance_usd: float
    egress_usd: float
    total_monthly_usd: float
    lock_in_profile: str


def estimate_multicloud_tco(
    storage_tb: float = 10.0,
    compute_node_hours: float = 600.0,
    naive_egress_tb: float = 5.0,
    optimized_egress_tb: float = 0.5,
) -> list[CloudCostScenario]:
    """Calcula costos mensuales estimados (USD) comparando single-cloud vs multi-cloud optimizado."""
    if storage_tb < 0 or compute_node_hours < 0 or naive_egress_tb < 0 or optimized_egress_tb < 0:
        raise ValueError("Los parámetros FinOps deben ser >= 0.")

    def _build(
        name: str,
        storage_rate_tb: float,
        compute_rate_hr: float,
        catalog_flat: float,
        egress_tb: float,
        egress_rate_tb: float,
        lock_in: str,
    ) -> CloudCostScenario:
        st = round(storage_tb * storage_rate_tb, 2)
        cp = round(compute_node_hours * compute_rate_hr, 2)
        cg = round(catalog_flat, 2)
        eg = round(egress_tb * egress_rate_tb, 2)
        return CloudCostScenario(name, st, cp, cg, eg, round(st + cp + cg + eg, 2), lock_in)

    return [
        _build("aws_single_cloud", 23.0, 1.80, 50.0, 0.0, 90.0, "high_aws_lock_in"),
        _build("azure_single_cloud", 20.8, 1.90, 90.0, 0.0, 87.0, "high_azure_lock_in"),
        _build("gcp_single_cloud", 20.0, 1.63, 60.0, 0.0, 85.0, "high_gcp_lock_in"),
        _build("multicloud_naive_raw_replication", 22.5, 1.85, 120.0, naive_egress_tb, 90.0, "low_high_egress_penalty"),
        _build("multicloud_optimized_compute_to_data", 22.5, 1.77, 120.0, optimized_egress_tb, 90.0, "minimal_recommended"),
    ]
