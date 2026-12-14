# 25 - NLP Ticket Classification & Governed Triage (Spanish)

> **🌐 Idioma:** Español (este archivo) · [English version](README.en.md)  
> **Autor:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **Licencia:** MIT License (ver [LICENSE](../LICENSE))

Pipeline productivo de **clasificación NLP y triage automático de tickets de soporte en español** con **enmascaramiento PII previo al modelo**, **verificación criptográfica SHA-256 de modelos `joblib` (OWASP A08 / CWE-502)**, **compuerta dual Human-in-the-Loop** (confianza calibrada + margen entre clases), **aceleración opcional en Rust (`portfolio_fast_core`)** y **auditoría inmutable SQLite WAL**.

---

## Arquitectura

**Patrón:** *Governed NLP Inference & Triage Pipeline (Pre-Model PII Masking → Calibrated TF-IDF + Logistic Regression → Dual Confidence/Margin Gate → Immutable WORM Audit)*

```mermaid
flowchart LR
    A["Tickets en Español<br/>(JSON Schema v1)"] --> B["Validación + Dedup<br/>(ticket_id + content_sha256)"]
    B -->|Inválido / Fórmula CWE-1236| Q["Cuarentena Sanitizada<br/>tickets_quarantine.csv"]
    B --> C["Enmascaramiento PII Pre-ML<br/>(Email, Tel, DNI/CUIT, PAN Luhn, Secretos)"]
    C --> D["TF-IDF Español (1-2 gramas)<br/>+ Calibrated Logistic Regression"]
    D --> E["Auditoría Vocabulario 0-PII<br/>+ joblib + SHA-256 Manifest"]
    E -->|Verificación CWE-502| F["Inferencia + Compuerta Dual<br/>Confianza ≥ 0.62 y Margen ≥ 0.15"]
    F -->|Aprobado| G["Auto-Routing<br/>triage_predictions.csv"]
    F -->|Ambiguo / Baja Confianza| H["Human-in-the-Loop<br/>manual_review_queue.csv"]
    G & H --> I["Auditoría Inmutable<br/>SQLite WAL (WORM Triggers)"]
```

### ¿Por qué esta arquitectura?
- **Cero PII dentro del modelo serializado:** todo email, teléfono, DNI/CUIT, tarjeta Luhn o token secreto se reemplaza por placeholders (`[MASKED_*]`) **antes** de `TfidfVectorizer.fit` y se audita el vocabulario resultante (`audit_vocabulary_zero_pii`).
- **Probabilidades calibradas reales:** `CalibratedClassifierCV(LogisticRegression, method="sigmoid")` permite aplicar umbrales de negocio confiables (`confidence_threshold` + `min_class_margin`) para derivar tickets ambiguos a operadores humanos sin degradar la precisión del enrutamiento automático.
- **Defensa contra deserialización insegura (CWE-502):** `load_verified_model` verifica el digest `SHA-256` contra `model_manifest.json` antes de invocar `joblib.load`.

---

## Categorías de Triage (5 Colas)

| Categoría | Ejemplos de incidencias | Prioridad automática |
| :--- | :--- | :--- |
| `facturacion_pagos` | Cobros duplicados, comprobantes fiscales, rechazos de pago, devoluciones | `medium` / `high` / `critical` |
| `soporte_tecnico` | Errores 500/502, caídas de API, bugs en app móvil, webhooks desconectados | `medium` / `high` / `critical` |
| `acceso_seguridad` | Bloqueos 2FA/MFA, alertas de phishing, permisos RBAC, claves expiradas | `high` / `critical` |
| `logistica_envios` | Pedidos demorados, paquetes dañados, cambios de domicilio, aduana | `low` / `high` / `critical` |
| `cuenta_plan` | Upgrades de plan, bajas de membresía, licencias de equipo, pausas | `low` / `medium` |

---

## Estructura del Proyecto

- `src/nlp_triage/config.py`: configuración tipada con validación estricta de rangos (CWE-20 / CWE-400).
- `src/nlp_triage/security.py`: enmascaramiento PII español (incluye Luhn PAN y secretos), SHA-256, `safe_subpath` (CWE-22) y sanitización CSV CWE-1236 con aceleración Rust (`portfolio_fast_core`) + fallback Python.
- `src/nlp_triage/dataset.py`: generador sintético en español (casos claros, ambiguos, PII, duplicados e inyecciones de fórmula) y validador ETL con deduplicación dual (`ticket_id` + `content_sha256`).
- `src/nlp_triage/nlp_model.py`: pipeline `sklearn` sin data leakage, auditoría de vocabulario 0-PII, persistencia verificada `joblib + SHA-256` y compuerta Human-in-the-Loop.
- `src/nlp_triage/pipeline.py`: orquestador E2E, exportadores CSV/JSON sanitizados, SQLite WAL con triggers WORM (`BEFORE UPDATE` / `BEFORE DELETE`) y CLI `nlp-ticket-triage`.
- `src/nlp_triage/validator.py`: auditoría estática de 10 controles de arquitectura, seguridad y gobernanza.
- `schemas/ticket_event_v1.schema.json`: contrato JSON Schema estricto (`additionalProperties: false`).
- `docs/NLP_GOVERNANCE_AND_TRIAGE.md`: política de gobernanza NLP, PII y umbrales Human-in-the-Loop.
- `Containerfile` & `scripts/deploy_nlp.ps1`: imagen OCI rootless (`USER appuser`, UID 10001) compatible con Docker y Podman + script endurecido (CWE-78).

---

## Ejecución Local

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
# Opcional: aceleración Rust del portafolio
pip install ..\..\..\..\rust_core\dist\portfolio_fast_core-0.1.0-py3-none-any.whl

# 1. Auditoría estática (10/10 checks)
nlp-ticket-triage --validate-nlp

# 2. Entrenamiento, verificación SHA-256 e inferencia batch gobernada
nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary

# 3. Predicción interactiva sobre un ticket puntual (con enmascaramiento PII automático)
nlp-ticket-triage --predict "Me cobraron dos veces la factura mensual y necesito reembolso urgente" --json-summary

# 4. Suite de pruebas estricta
pytest -v -W error
```

## Ejecución Reproducible en Docker y Podman

```powershell
# Con Podman (por defecto) o Docker (-ContainerCli docker)
.\scripts\deploy_nlp.ps1 -Target build -ContainerCli podman
.\scripts\deploy_nlp.ps1 -Target validate -ContainerCli podman
.\scripts\deploy_nlp.ps1 -Target run-triage -ContainerCli podman -TrainSize 600 -InferSize 150
```

---

## Licencia y Autoría

Desarrollado y mantenido por **Lucho (`@luchoxiii`)** bajo licencia **MIT** dentro de [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering).
