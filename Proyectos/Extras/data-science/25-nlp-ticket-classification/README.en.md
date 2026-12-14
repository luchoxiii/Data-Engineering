# 25 - NLP Ticket Classification & Governed Triage (Spanish)

> **🌐 Language:** English (this file) · [Versión en Español](README.md)  
> **Author:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **License:** MIT License (see [LICENSE](../LICENSE))

Production-grade **Spanish support ticket NLP classification and automated triage pipeline** featuring **pre-model PII masking**, **cryptographic SHA-256 verification before `joblib.load()` (OWASP A08 / CWE-502)**, a **dual Human-in-the-Loop confidence & margin gate**, **optional Rust acceleration (`portfolio_fast_core`)**, and an **immutable SQLite WAL audit trail**.

---

## Architecture

**Pattern:** *Governed NLP Inference & Triage Pipeline (Pre-Model PII Masking → Calibrated TF-IDF + Logistic Regression → Dual Confidence/Margin Gate → Immutable WORM Audit)*

```mermaid
flowchart LR
    A["Spanish Support Tickets<br/>(JSON Schema v1)"] --> B["Validation + Dedup<br/>(ticket_id + content_sha256)"]
    B -->|Invalid / CWE-1236 Formula| Q["Sanitized Quarantine<br/>tickets_quarantine.csv"]
    B --> C["Pre-ML PII Masking<br/>(Email, Phone, DNI/CUIT, Luhn PAN, Secrets)"]
    C --> D["Spanish TF-IDF (1-2 grams)<br/>+ Calibrated Logistic Regression"]
    D --> E["0-PII Vocabulary Audit<br/>+ joblib + SHA-256 Manifest"]
    E -->|CWE-502 Verification| F["Inference + Dual Gate<br/>Confidence ≥ 0.62 & Margin ≥ 0.15"]
    F -->|Approved| G["Auto-Routing<br/>triage_predictions.csv"]
    F -->|Ambiguous / Low Confidence| H["Human-in-the-Loop<br/>manual_review_queue.csv"]
    G & H --> I["Immutable Audit<br/>SQLite WAL (WORM Triggers)"]
```

### Why This Architecture?
- **Zero PII inside the serialized model:** emails, phone numbers, national IDs (DNI/CUIT), Luhn-valid payment cards, and API/Bearer secrets are masked (`[MASKED_*]`) **before** `TfidfVectorizer.fit`, followed by a post-fit vocabulary audit (`audit_vocabulary_zero_pii`).
- **Well-calibrated probabilities:** `CalibratedClassifierCV(LogisticRegression, method="sigmoid")` enables reliable dual gating (`confidence_threshold` + `min_class_margin`) so vague or mixed-intent tickets are safely routed to human review without sacrificing auto-routing precision.
- **Safe model deserialization (CWE-502):** `load_verified_model` checks the `SHA-256` digest against `model_manifest.json` before invoking `joblib.load`.

---

## Triage Queues (5 Categories)

| Category | Example Issues | Automatic Priority |
| :--- | :--- | :--- |
| `facturacion_pagos` | Duplicate charges, tax invoices, rejected payments, refunds | `medium` / `high` / `critical` |
| `soporte_tecnico` | HTTP 500/502 errors, API outages, mobile crashes, broken webhooks | `medium` / `high` / `critical` |
| `acceso_seguridad` | MFA/2FA lockouts, phishing alerts, RBAC permissions, expired passwords | `high` / `critical` |
| `logistica_envios` | Delayed shipments, damaged parcels, address updates, customs holds | `low` / `high` / `critical` |
| `cuenta_plan` | Plan upgrades, cancellations, team seats, subscription pauses | `low` / `medium` |

---

## Project Layout

- `src/nlp_triage/config.py`: typed configuration with strict range validation (CWE-20 / CWE-400).
- `src/nlp_triage/security.py`: Spanish PII masking (including Luhn PAN and secrets), SHA-256, `safe_subpath` (CWE-22), and CWE-1236 CSV sanitization with Rust acceleration (`portfolio_fast_core`) + pure-Python fallback.
- `src/nlp_triage/dataset.py`: Spanish synthetic ticket generator (clear, ambiguous, PII, duplicates, formula injections) and ETL validator with dual deduplication (`ticket_id` + `content_sha256`).
- `src/nlp_triage/nlp_model.py`: leak-free `sklearn` pipeline, 0-PII vocabulary audit, SHA-256-verified `joblib` persistence, and Human-in-the-Loop triage gate.
- `src/nlp_triage/pipeline.py`: E2E orchestrator, sanitized CSV/JSON exporters, WORM SQLite WAL audit (`BEFORE UPDATE` / `BEFORE DELETE`), and `nlp-ticket-triage` CLI.
- `src/nlp_triage/validator.py`: 10-check static architecture, security, and governance validator.
- `schemas/ticket_event_v1.schema.json`: strict JSON Schema contract (`additionalProperties: false`).
- `docs/NLP_GOVERNANCE_AND_TRIAGE.md`: NLP governance, PII masking, and Human-in-the-Loop triage policy.
- `Containerfile` & `scripts/deploy_nlp.ps1`: rootless OCI image (`USER appuser`, UID 10001) compatible with Docker & Podman + hardened deploy script (CWE-78).

---

## Local Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
# Optional: portfolio Rust acceleration
pip install ..\..\..\..\rust_core\dist\portfolio_fast_core-0.1.0-py3-none-any.whl

# 1. Static audit (10/10 checks)
nlp-ticket-triage --validate-nlp

# 2. Train, SHA-256 verify, and run governed batch triage
nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary

# 3. Predict a single ticket interactively (with automatic PII masking)
nlp-ticket-triage --predict "Me cobraron dos veces la factura mensual y necesito reembolso urgente" --json-summary

# 4. Strict test suite
pytest -v -W error
```

## Reproducible Execution with Docker & Podman

```powershell
# Using Podman (default) or Docker (-ContainerCli docker)
.\scripts\deploy_nlp.ps1 -Target build -ContainerCli podman
.\scripts\deploy_nlp.ps1 -Target validate -ContainerCli podman
.\scripts\deploy_nlp.ps1 -Target run-triage -ContainerCli podman -TrainSize 600 -InferSize 150
```

---

## License & Authorship

Authored and maintained by **Lucho (`@luchoxiii`)** under the **MIT License** in [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering).
