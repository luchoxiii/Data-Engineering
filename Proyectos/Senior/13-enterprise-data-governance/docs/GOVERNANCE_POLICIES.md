# Políticas Empresariales de Gobierno, Retención, Privacidad y Auditoría

## 1. Modelo de Responsabilidad (Data Ownership & Stewardship)
Cada activo de datos productivo debe registrar obligatoriamente en `catalog/datasets_inventory.yaml`:
- **Data Owner:** ejecutivo responsable del dominio y aprobación de accesos.
- **Data Steward:** responsable técnico-funcional de calidad, glosario de negocio y remediación de incidentes.
- **Clasificación de sensibilidad, política de retención, linaje y suite de calidad Great Expectations / dbt.**

## 2. Clasificación de Datos y Controles Obligatorios

| Nivel | Cifrado en reposo | Enmascaramiento / Pseudonimización | Retención máxima | Ejemplos |
|---|---|---|---|---|
| `PUBLIC` | AES-256 | No requerido | 10 años (`3650d`) | Catálogos públicos de regiones/monedas |
| `INTERNAL` | KMS | No requerido | 5 años (`1825d`) | `executive_revenue_mart` (KPIs agregados) |
| `CONFIDENTIAL` | CMEK | Obligatorio (`SHA-256` en claves sensibles) | 7 años (`2555d`) | `orders_silver`, `payments_ledger_gold` |
| `RESTRICTED_PII` | CMEK + Column Mask | Obligatorio (Dynamic Masking + RBAC) | 1 año (`365d`) | `crm_customers_raw` (emails, teléfonos) |

## 3. Retención, Purga y Cumplimiento (GDPR / LGPD / SOX)
- **PII cruda (`RESTRICTED_PII`):** retención máxima de **365 días**. Todo registro cuya fecha supere `retention_days` se marca automáticamente en el reporte de cumplimiento (`retention_violations`) para purga o anonimización verificable por `privacy_officer`.
- **Registros contables (`payments_ledger_gold`):** retención regulatoria de **7 años (`2555d`)** en formato inmutable y tokenizado (`payment_token_sha`).
- **Auditoría de accesos (`audit_access_log`):** toda decisión `ALLOW`/`DENY` del motor RBAC/ABAC se registra de forma inmutable con timestamp UTC y se retiene 7 años.

## 4. Ciclo de Calidad y Remediación (Data Quality SLA)
- El SLA corporativo exige un puntaje mínimo de **`>= 90.0%`** en cada suite de expectativas.
- Cualquier dataset por debajo del SLA o con violaciones de retención aparece marcado como `NON_COMPLIANT` / `ATTENTION_REQUIRED` en el reporte de cumplimiento para acción del `Data Steward`.
