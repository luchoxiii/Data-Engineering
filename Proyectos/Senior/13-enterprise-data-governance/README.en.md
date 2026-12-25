# 13. Enterprise Data Governance & Quality Platform (Unity Catalog + Purview + Dataplex + dbt + Great Expectations)

> **Idioma / Language:** [Español](README.md) | **English**

**Senior-level** **Enterprise Data Governance & Quality Platform** centralizing dataset inventory and ownership, business glossary, PII sensitivity classification, **Great Expectations**-compatible quality suites, dataset- and column-level lineage, **Deny-by-Default RBAC/ABAC** access control with dynamic PII masking, retention compliance auditing (GDPR/LGPD/SOX), and automated compliance reporting.

---

## Architecture Pattern

**Multi-Catalog Enterprise Data Governance & Quality Platform (Unity Catalog + Microsoft Purview + GCP Dataplex + Great Expectations + dbt Quality Gates + Column-Level Lineage + RBAC/ABAC)**

```text
Corporate Datasets (`crm_customers_raw`, `orders_silver`, `payments_ledger_gold`, `executive_revenue_mart`)
        │
        ▼
  Catalog & Glossary (`catalog/datasets_inventory.yaml` + `business_glossary.yaml`)
        │
        ├──▶ Great Expectations Quality Engine (`expectations/enterprise_suites.yaml`)
        │          └──▶ DQ Score (Completeness · Uniqueness · Validity · Consistency · Retention)
        ├──▶ Acyclic Lineage Graph (`catalog/lineage_graph.yaml` — dataset & column level)
        │          └──▶ Upstream Root-Cause + Downstream Impact Analysis
        └──▶ RBAC/ABAC Policy Engine (`policies/access_matrix.yaml` + `governance_policies.yaml`)
                   └──▶ Dynamic PII Masking + Immutable Access Audit Log + Compliance Reports
                               │
                               ▼
          Cloud Blueprints: Unity Catalog SQL · Microsoft Purview JSON · GCP Dataplex YAML · dbt
```

---

## Key Deliverables

- **Catalog, Glossary & Lineage (`catalog/`):** 4 fully owned datasets mapped to Unity Catalog, Purview, and Dataplex; 6 corporate glossary terms; acyclic DAG lineage with column transformations (`customer_email → customer_email_sha`).
- **Data Quality Engine (`expectations/` + `src/data_governance/quality_engine.py`):** Great Expectations suites, GDPR/SOX retention-violation auditing, and Rust-accelerated `CWE-1236` report sanitization (`portfolio_fast_core` + pure-Python fallback).
- **Access Control & Policies (`policies/` + `docs/GOVERNANCE_POLICIES.md`):** Deny-by-Default RBAC/ABAC across 5 enterprise roles with dynamic PII masking and immutable SQLite audit logging.
- **Multi-Cloud Blueprints (`platforms/` + `dbt/`):** Unity Catalog SQL (`SET MASK`, `SET TAGS`, `GRANT`), Microsoft Purview sensitivity/classification JSON, GCP Dataplex AutoDQ YAML, and dbt governance metadata.

---

## Local Reproducible Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Audit 13 governance, catalog, Great Expectations, cloud, and OWASP controls
governance-platform --validate-governance

# 2. Run full quality/retention audit and generate compliance reports
governance-platform --json-summary

# 3. Inspect upstream lineage, downstream impact, and column mappings
governance-platform --lineage orders_silver

# 4. Run functional and OWASP security test suite
pytest -q
```

---

## Cloud Deployment & Data Loading

```powershell
.\scripts\deploy_governance.ps1 -Platform unity-catalog -TargetName enterprise_prod_catalog
.\scripts\deploy_governance.ps1 -Platform purview -TargetName purview-enterprise-prod
.\scripts\deploy_governance.ps1 -Platform dataplex -TargetName enterprise-governance-lake

podman build -t enterprise-data-governance:latest -f Containerfile .
podman run --rm enterprise-data-governance:latest --validate-governance
```
Cloud authentication uses federated identities exclusively (`databricks auth login`, `az login`, `gcloud auth application-default login`) with zero static credentials stored in Git.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
