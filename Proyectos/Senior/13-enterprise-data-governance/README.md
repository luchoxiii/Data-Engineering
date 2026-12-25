# 13. Gobierno y Calidad de Datos Empresarial (Unity Catalog + Purview + Dataplex + dbt + Great Expectations)

> **Idioma / Language:** **Español** | [English](README.en.md)

Plataforma **Nivel Senior** de **Gobierno y Calidad de Datos Empresarial** que centraliza el inventario de datasets y propietarios, glosario de negocio, clasificación de sensibilidad PII, suites de calidad **Great Expectations**, linaje de datos a nivel dataset y columna, control de acceso **RBAC/ABAC Deny-by-Default** con enmascaramiento dinámico, auditoría de retención (GDPR/LGPD/SOX) y reportes automatizados de cumplimiento.

---

## Tipo de arquitectura

**Plataforma de Gobierno y Calidad de Datos Multi-Catálogo (Unity Catalog + Microsoft Purview + GCP Dataplex + Great Expectations + dbt Quality Gates + Linaje Columna-a-Columna + RBAC/ABAC)**

```text
Fuentes / Datasets Corporativos (`crm_customers_raw`, `orders_silver`, `payments_ledger_gold`, `executive_revenue_mart`)
        │
        ▼
  Catálogo & Glosario (`catalog/datasets_inventory.yaml` + `business_glossary.yaml`)
        │
        ├──▶ Motor de Calidad Great Expectations (`expectations/enterprise_suites.yaml`)
        │          └──▶ Puntaje DQ (Completitud · Unicidad · Validez · Consistencia · Retención)
        ├──▶ Grafo de Linaje Acíclico (`catalog/lineage_graph.yaml` — dataset y columna)
        │          └──▶ Root-Cause Upstream + Impact Analysis Downstream
        └──▶ Motor de Políticas RBAC/ABAC (`policies/access_matrix.yaml` + `governance_policies.yaml`)
                   └──▶ Dynamic PII Masking + Bitácora Inmutable + Reportes de Cumplimiento
                               │
                               ▼
          Blueprints Cloud: Unity Catalog SQL · Microsoft Purview JSON · GCP Dataplex YAML · dbt
```

---

## Entregables implementados

- **Catálogo, Glosario y Linaje (`catalog/`):**
  - `datasets_inventory.yaml`: 4 datasets con propietario, steward, descripción, clasificación (`RESTRICTED_PII`, `CONFIDENTIAL`, `INTERNAL`), retención, SLA y mapeo a Unity Catalog, Purview y Dataplex.
  - `business_glossary.yaml`: 6 términos corporativos con fórmulas, stewards y datasets vinculados.
  - `lineage_graph.yaml`: linaje acíclico con transformaciones y mapeos columna-a-columna (`customer_email → customer_email_sha`).
- **Calidad de Datos (`expectations/enterprise_suites.yaml` + `src/data_governance/quality_engine.py`):** suites compatibles con Great Expectations (`not_null`, `unique`, `in_set`, `between`, `match_regex`, `not_match_regex`, `row_count`), detección de violaciones de retención GDPR/SOX y sanitización `CWE-1236` acelerada con Rust `portfolio_fast_core` (+ fallback Python puro).
- **Gobierno, Accesos y Políticas (`policies/` + `docs/GOVERNANCE_POLICIES.md`):**
  - `access_matrix.yaml`: matriz RBAC/ABAC `Deny-by-Default` (`data_steward`, `data_engineer`, `privacy_officer`, `bi_analyst`, `compliance_auditor`) + enmascaramiento dinámico de PII y auditoría inmutable (`audit_access_log`).
- **Blueprints Multi-Plataforma (`platforms/` + `dbt/`):**
  - `platforms/unity_catalog_grants.sql` (`CREATE FUNCTION mask_pii_email`, `SET MASK`, `SET TAGS`, `GRANT`).
  - `platforms/purview_classification.json` (etiquetas de sensibilidad, clasificadores regex y colecciones RBAC).
  - `platforms/dataplex_dq_spec.yaml` (Google Cloud Dataplex Auto Data Quality ruleset).
  - `dbt/models/schema.yml` (metadatos de owner/classification/retention + tests dbt).

---

## Ejecución local reproducible

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Auditar 13 controles de gobierno, catálogo, Great Expectations, cloud y OWASP
governance-platform --validate-governance

# 2. Ejecutar auditoría completa de calidad, retención y generar reportes de cumplimiento
governance-platform --json-summary

# 3. Consultar linaje upstream, impacto downstream y columnas de un dataset
governance-platform --lineage orders_silver

# 4. Ejecutar pruebas funcionales y seguridad OWASP
pytest -q
```

---

## Despliegue y carga en la nube

```powershell
# Despliegue validado (CWE-78) hacia Unity Catalog, Microsoft Purview o GCP Dataplex
.\scripts\deploy_governance.ps1 -Platform unity-catalog -TargetName enterprise_prod_catalog
.\scripts\deploy_governance.ps1 -Platform purview -TargetName purview-enterprise-prod
.\scripts\deploy_governance.ps1 -Platform dataplex -TargetName enterprise-governance-lake

# Contenedor rootless (Podman / Docker)
podman build -t enterprise-data-governance:latest -f Containerfile .
podman run --rm enterprise-data-governance:latest --validate-governance
```
La autenticación en nube se realiza exclusivamente mediante identidades federadas (`databricks auth login`, `az login`, `gcloud auth application-default login`); cero credenciales estáticas en el repositorio.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
