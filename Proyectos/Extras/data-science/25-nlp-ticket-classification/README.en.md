# 25 - NLP Ticket Classification & Governed Triage (Spanish)

> **🌐 Language:** English (this file) · [Versión en Español](README.md)  
> **Author:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **License:** MIT License (see [LICENSE](../LICENSE))

Production-grade **Spanish support ticket NLP classification and automated triage pipeline** featuring **pre-model PII masking** (emails, phones, DNI/CUIT IDs, Luhn PANs, and secrets), **global atomic `group_stratified` splitting with an explicit pre-training data-leakage guard**, **zero-pickle pure-JSON model serialization verified via `SHA-256` and optional `HMAC-SHA256` (OWASP A08 / CWE-502)**, a **dual Human-in-the-Loop confidence & margin gate**, **optional Rust acceleration (`portfolio_fast_core`)**, and an **immutable SQLite WAL WORM audit trail**.

---

## Architecture Pattern

**Pattern:** *Governed NLP Inference & Triage Pipeline (JSON Schema v1 + Pre-ML PII Masking + Dual Dedup → Global Atomic Group-Stratified Split & Zero-Leakage Guard → Calibrated Hybrid TF-IDF + Logistic Regression → Pure-JSON SHA-256/HMAC Artifact → Dual Confidence/Margin HITL Gate → Immutable SQLite WAL WORM Audit)*

### Architecture & Trust Boundaries Diagram

```mermaid
flowchart LR
    subgraph TB1["Trust Boundary 1: Untrusted Source & Ticket Ingestion"]
        A["Spanish Support Tickets (JSON Schema v1)<br/>email · web_portal · chat · mobile_app · phone_transcript<br/>dataset.py · ticket_event_v1.schema.json"]
    end

    subgraph TB2["Trust Boundary 2: Validation, Quarantine, Pre-ML PII Masking & Training"]
        B["Schema Validation + Dual Dedup (dataset.py)<br/>ticket_id + Accent-Insensitive content_sha256<br/>Rejects Formula Prefixes (CWE-1236)"]
        Q["Redacted Quarantine Export (pipeline.py)<br/>tickets_quarantine.csv · Deduplicated & PII Masked"]
        C["Pre-ML Spanish PII Masking (security.py)<br/>Email · Phone · DNI/CUIT · Luhn PAN · Secrets<br/>+ customer_email_sha256"]
        D["Global Atomic Group Split + Leakage Guard (nlp_model.py)<br/>Union-Find Across All Classes · train_groups.isdisjoint(test_groups)<br/>FeatureUnion (Word 1-2 + char_wb 3-5) + Calibrated LR"]
    end

    subgraph TB3["Trust Boundary 3: Pure-JSON Verified Model Artifact & WORM Audit"]
        E["0-PII Vocab Audit + Atomic Pure-JSON Save (nlp_model.py)<br/>ticket_classifier.json (Zero Pickle) + model_manifest.json<br/>SHA-256 + Optional HMAC-SHA256 (CWE-502)"]
        F["Verified SafeJSONNLPClassifier Load (nlp_model.py)<br/>Rejects .joblib/.pkl · Constant-Time hmac.compare_digest"]
        W["Immutable WORM Audit Ledger (pipeline.py)<br/>SQLite WAL (nlp_pipeline_runs)<br/>BEFORE UPDATE / DELETE -> RAISE(ABORT)"]
    end

    subgraph TB4["Trust Boundary 4: HITL Triage Outputs & Cloud Serving"]
        G["Dual HITL Gate & Priority Escalation (nlp_model.py)<br/>Confidence >= 0.62 AND Margin >= 0.15 + Post-Inference PII Check"]
        H["Auto-Routed Queue<br/>triage_predictions.csv (routing_decision='auto_routed')"]
        I["Human-in-the-Loop Queue (EU AI Act Oversight)<br/>manual_review_queue.csv (routing_decision='manual_review')"]
        J["Cloud Registry & Rootless OCI Serving<br/>S3 / GCS / ADLS (MODEL_CLOUD_URI) · Docker / Podman"]
    end

    A --> B
    B -->|"Invalid / Formula Injection"| Q
    B -->|"Valid Tickets"| C
    C --> D
    D --> E
    E --> F
    F --> G
    G -->|"Approved"| H
    G -->|"Low Confidence / Low Margin"| I
    H --> W
    I --> W
    E --> J
    W --> J
```

### Component Responsibility Table

| Component / File | Layer / Boundary | Exact Technical Responsibility |
| :--- | :--- | :--- |
| `src/nlp_triage/__init__.py` | Package Root | Exposes `nlp_triage` package version metadata. |
| `src/nlp_triage/config.py` | Configuration (`CWE-20`/`CWE-400`) | Frozen `NLPTriageConfig` dataclass enforcing bounds on `train_tickets_count` (`[50, 200000]`), `infer_tickets_count` (`[10, 200000]`), `test_split_ratio` (`[0.10, 0.40]`), `confidence_threshold` (`[0.25, 0.99]`), `min_class_margin` (`[0.0, 0.80]`), `max_input_tickets`, `max_text_chars`, and strict `CLOUD_URI_RE` (`s3://`, `gs://`, `abfss://`). |
| `src/nlp_triage/security.py` | PII & OWASP Controls | `mask_pii_spanish()` (masks `SECRET_TOKEN_RE`, `EMAIL_RE`, `_luhn_valid` PANs, `CUIT_CUIL_RE`, `DNI_RE`, `PHONE_RE`), `contains_unmasked_pii()`, `hash_pii_email()` (SHA-256 + optional `portfolio_fast_core`), `file_sha256()`, `sanitize_csv_value()` / `sanitize_csv_values_batch()` (CWE-1236 preserving pure negatives), `safe_subpath()` (CWE-22), and `rust_acceleration_status()`. |
| `src/nlp_triage/dataset.py` | Ingestion, DQ & Generator | Compositional Spanish ticket generator (`generate_spanish_tickets()`), fixed 15-phrase `UNSEEN_GENERALIZATION_BENCHMARK`, `AMBIGUOUS_SAMPLES`, and `validate_and_mask_tickets()` with dual deduplication (`ticket_id` + accent/whitespace-insensitive `_dedup_fingerprint`), cross-split blocking (`exclude_ids`/`exclude_hashes`), and pre-ML PII masking. |
| `src/nlp_triage/nlp_model.py` | NLP Engine, Zero-Leakage & CWE-502 | `normalize_spanish_nlp_text()` (strips `[MASKED_*]`, NFKD accents, and standalone numbers while preserving `500`/`502`/`504`/`403`/`2fa`), `_build_global_atomic_groups()` + `_stratified_group_split_tickets()` (cross-class Union-Find atomic grouping with pre-training guard `train_groups.isdisjoint(test_groups)`), `build_nlp_pipeline()` (`FeatureUnion` word 1–2 + `char_wb` 3–5 + `CalibratedClassifierCV(LogisticRegression)`), `audit_vocabulary_zero_pii()`, `save_verified_model()` / `load_verified_model()` (pure-JSON `SafeJSONNLPClassifier`, zero `pickle`/`joblib`, SHA-256 + optional HMAC-SHA256), `predict_and_triage()`, and `_assign_priority()`. |
| `src/nlp_triage/pipeline.py` | CLI Orchestration & WORM | `nlp-ticket-triage` entrypoint running `run_nlp_triage_pipeline()` and `predict_single_text()`, enforcing post-inference `contains_unmasked_pii()`, exporting sanitized CSV/JSON artifacts, persisting immutable SQLite WAL audit (`nlp_pipeline_runs` with `BEFORE UPDATE`/`BEFORE DELETE -> RAISE(ABORT)` triggers), and exposing `--validate-nlp`, `--train-size`, `--infer-size`, `--threshold`, `--min-margin`, `--predict`, and `--json-summary`. |
| `src/nlp_triage/validator.py` | Static Audit | `validate_nlp_project()` executes 10 static checks: strict JSON Schema, calibrated TF-IDF pipeline, zero-pickle JSON + pre-load SHA-256/HMAC verification, pre-ML PII masking, HITL gate, WORM SQLite WAL triggers, rootless `Containerfile`, CWE-78 `deploy_nlp.ps1`, governance docs, and clean Python AST with zero leaked secrets/emails. |
| `src/nlp_triage/logger.py` | Observability | `get_logger()` formatting `ISO-8601 UTC` (`time.gmtime`, `Z` suffix) with configurable `LOG_LEVEL`. |
| `schemas/ticket_event_v1.schema.json` & `src/nlp_triage/resources/ticket_event_v1.schema.json` | Data Contract | Strict JSON Schema Draft 2020-12 contract (`additionalProperties: false`, 5 valid categories, 5 channels, `^TKT-[A-Za-z0-9_-]{3,40}$` pattern), also bundled inside the wheel. |
| `docs/NLP_GOVERNANCE_AND_TRIAGE.md` | Governance Policy | Documents NLP governance, PII masking, data leakage controls, and Human-in-the-Loop triage thresholds. |
| `scripts/deploy_nlp.ps1` | Hardened OCI Wrapper (`CWE-78`) | PowerShell automation with `Set-StrictMode`, `[ValidatePattern]`, and `[ValidateRange]` supporting `build`, `validate`, and `run-triage` on Podman or Docker. |
| `Containerfile` | Rootless OCI Runtime | `docker.io/library/python:3.11-slim`, non-editable compiled install, and non-root `USER appuser` (UID/GID `10001`). |

### Architecture Decision Records (ADRs) & Trade-offs

| ADR | Decision | Rejected Alternative | Rationale & Trade-offs |
| :--- | :--- | :--- | :--- |
| **ADR-01 · Pre-ML Spanish PII Masking + 0-PII Vocabulary Audit** | Run `mask_pii_spanish()` (secrets, emails, Luhn PANs, CUIT/CUIL, DNI, phones) **before** hashing or vectorizing, strip `[MASKED_*]` in `normalize_spanish_nlp_text()`, enforce `audit_vocabulary_zero_pii(model) == 0`, and re-verify every inference output with `contains_unmasked_pii()`. | Mask only at final CSV export or train on raw text relying on `min_df`. | Prevents personal data from ever entering TF-IDF vocabularies or model files; adds modest linear regex/Luhn overhead during ingestion in exchange for GDPR/PCI-DSS Privacy by Design. |
| **ADR-02 · Global Atomic `group_stratified` Split + Pre-Training Leakage Guard** | Build global Union-Find connected components across **all classes** by normalized subject/text (`_build_global_atomic_groups()`), assign every component atomically to train **or** test (`_stratified_group_split_tickets()`), and explicitly assert `train_groups.isdisjoint(test_groups)` and `train_norm_set.isdisjoint(test_norm_set)` prior to `model.fit()`. | Plain random `train_test_split` or per-class independent grouping (which leaks shared subjects across classes between train and test). | Eliminates inflated `macro_f1_pct` from template or shared-subject memorization; actual test proportion may shift slightly around `test_split_ratio` (falling back to `"stratified"` only on tiny degenerate datasets). |
| **ADR-03 · Zero-Pickle Pure-JSON Model Artifact (`SafeJSONNLPClassifier`) + SHA-256 / HMAC Verification (`CWE-502`)** | Persist only vocabularies, IDF arrays, and finite model weights/calibrators to `ticket_classifier.json` (`nlp_triage_safe_json_v1`) atomically (`os.replace`), enforce `.json` extension only, and verify constant-time `SHA-256` (plus `HMAC-SHA256` when `NLP_MODEL_SIGNING_KEY` is set) via `hmac.compare_digest` before reconstructing `SafeJSONNLPClassifier`. | Deserialize binary artifacts using `joblib.load()` or `pickle.load()`. | Structurally eliminates arbitrary code execution (`CWE-502`) while achieving `< 1e-6` numerical parity against `scikit-learn`'s `Pipeline`; scopes serialization to calibrated linear + TF-IDF models (ideal for low-latency deterministic triage). |
| **ADR-04 · Calibrated Probabilities + Dual Human-in-the-Loop (HITL) Gate** | Calibrate `LogisticRegression(class_weight="balanced")` with `CalibratedClassifierCV(..., method="sigmoid")` (adapting `cv=min(3, min_train_class)`) and require both `confidence >= 0.62` **and** `class_margin >= 0.15` for `auto_routed`, routing all other tickets to `manual_review_queue.csv`. | Uncalibrated `argmax` routing without confidence or top1-top2 margin gating. | Keeps automated queue accuracy high (`>= 95%`) and escalates vague or multi-topic tickets for human oversight (EU AI Act); requires operational staffing for the manual review queue. |

---

## Triage Queues (5 Categories)

| Category | Example Issues | Automatic Priority (`_assign_priority`) |
| :--- | :--- | :--- |
| `facturacion_pagos` | Duplicate charges, tax invoices, rejected payments, refunds | `medium` / `high` / `critical` |
| `soporte_tecnico` | HTTP 500/502/504 errors, production outages, mobile crashes, broken webhooks | `medium` / `high` / `critical` |
| `acceso_seguridad` | MFA/2FA lockouts, phishing/intrusion alerts, RBAC 403 permissions, expired passwords | `high` / `critical` |
| `logistica_envios` | Delayed shipments, damaged parcels, address updates, customs holds | `low` / `high` / `critical` |
| `cuenta_plan` | Plan upgrades, cancellations, team seats, subscription pauses | `low` / `medium` |

---

## Pipeline Outputs & Possible Scenarios

### a. Generated Artifacts Catalog

| Artifact | Default Real Path | Format | Key Columns / Fields | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **Zero-Pickle NLP Model** | `data/models/ticket_classifier.json` | Pure JSON (`nlp_triage_safe_json_v1`) | `format`, `classes`, `transformer_weights`, `vectorizers` (`vocabulary`, `idf`), `calibrated_folds` (`coef`, `intercept`, `calibrators`) | Pickle-free production classifier written atomically (`tmp -> os.replace`) and reconstructed by `SafeJSONNLPClassifier`. |
| **Cryptographic Model Manifest** | `data/models/model_manifest.json` | UTF-8 JSON | `model_file`, `serialization_format`, `sha256`, `hmac_sha256` (optional when `NLP_MODEL_SIGNING_KEY` is set), `saved_utc`, `classes`, `vocabulary_size`, `macro_f1_pct`, `unseen_benchmark_accuracy_pct`, `pii_leaked_in_vocab`, `cloud_artifact_uri` (optional) | Mandatory pre-load integrity check (`CWE-502` / `CWE-208`) and cloud MLOps artifact lineage. |
| **All Triage Predictions** | `data/exports/triage_predictions.csv` | UTF-8 CSV (`CWE-1236`, 11 columns) | `ticket_id`, `customer_email_sha256`, `channel`, `predicted_category`, `confidence`, `second_category`, `class_margin`, `priority`, `routing_decision`, `review_reason`, `masked_text` | Full batch inference log (`auto_routed` and `manual_review`) guaranteed free of unmasked PII and CSV formula injection. |
| **Human-in-the-Loop Queue** | `data/exports/manual_review_queue.csv` | UTF-8 CSV (`CWE-1236`, 11 columns) | Same 11 columns strictly filtered to `routing_decision == "manual_review"` | Subset of ambiguous, low-confidence, or low-margin tickets routed to human support agents. |
| **Evaluation Metrics Report** | `data/exports/model_evaluation.json` | UTF-8 JSON | Exact `ModelEvaluationMetrics` fields (`train_samples`, `test_samples`, `accuracy_pct`, `macro_f1_pct`, `unseen_benchmark_*`, `per_class_f1`, `pii_leaked_in_vocab`, `holdout_leakage_overlap_count`, `evaluation_split_mode`) | Quantitative holdout & 15-phrase unseen generalization benchmark evidence. |
| **Sanitized Quarantine** | `data/quarantine/tickets_quarantine.csv` | UTF-8 CSV (`CWE-1236`, 3 columns) | `ticket_id`, `error_reason`, `redacted_payload` | Deduplicated rejected tickets from train/infer batches with PII masked and formula prefixes neutralized. |
| **WORM Audit Ledger** | `data/warehouse/nlp_triage_audit.db` | SQLite 3 (`WAL`) | `nlp_pipeline_runs` table protected by `trg_nlp_runs_no_update` and `trg_nlp_runs_no_delete` (`RAISE(ABORT)`) | Immutable run history recording dataset counts, masked PII count, `model_sha256`, and HITL thresholds per `run_id`. |

### b. Real `--json-summary` Payload Structure

**1. Batch Pipeline (`nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary`) — `NLPTriageRunReport.to_dict()`:**

```json
{
  "run_id": "nlp-a1b2c3d4e5f6",
  "executed_utc": "2026-03-01T12:00:00Z",
  "train_valid_count": 570,
  "infer_valid_count": 139,
  "duplicates_skipped": 24,
  "quarantined_count": 16,
  "pii_entities_masked": 382,
  "metrics": {
    "train_samples": 456,
    "test_samples": 114,
    "accuracy_pct": 100.0,
    "macro_f1_pct": 100.0,
    "unseen_benchmark_accuracy_pct": 100.0,
    "unseen_benchmark_auto_routed_pct": 100.0,
    "auto_routed_test_pct": 100.0,
    "auto_routed_accuracy_pct": 100.0,
    "manual_review_test_pct": 0.0,
    "per_class_f1": {
      "acceso_seguridad": 100.0,
      "cuenta_plan": 100.0,
      "facturacion_pagos": 100.0,
      "logistica_envios": 100.0,
      "soporte_tecnico": 100.0
    },
    "vocabulary_size": 4820,
    "pii_leaked_in_vocab": 0,
    "unseen_benchmark_macro_f1_pct": 100.0,
    "holdout_leakage_overlap_count": 0,
    "evaluation_split_mode": "group_stratified"
  },
  "auto_routed_count": 118,
  "manual_review_count": 21,
  "model_path": "E:\\...\\data\\models\\ticket_classifier.json",
  "manifest_path": "E:\\...\\data\\models\\model_manifest.json",
  "model_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "predictions_csv": "E:\\...\\data\\exports\\triage_predictions.csv",
  "manual_review_csv": "E:\\...\\data\\exports\\manual_review_queue.csv",
  "quarantine_csv": "E:\\...\\data\\quarantine\\tickets_quarantine.csv",
  "evaluation_json": "E:\\...\\data\\exports\\model_evaluation.json",
  "audit_db_path": "E:\\...\\data\\warehouse\\nlp_triage_audit.db",
  "rust_acceleration": {
    "orjson": false,
    "portfolio_fast_core": false
  }
}
```

**2. Single-Ticket Prediction (`nlp-ticket-triage --predict "..." --json-summary`) — `TriagePrediction`:**

```json
{
  "ticket_id": "TKT-ADHOC-00001",
  "customer_email_sha256": "8c6976e5b5410415bde908bd4dee15dfb167a9c873fc4bb8a81f6f2ab448a918",
  "channel": "web_portal",
  "masked_text": "Me cobraron dos veces la factura mensual y necesito reembolso urgente",
  "predicted_category": "facturacion_pagos",
  "confidence": 0.9412,
  "second_category": "cuenta_plan",
  "class_margin": 0.9185,
  "priority": "critical",
  "routing_decision": "auto_routed",
  "review_reason": "confidence_and_margin_ok"
}
```

**3. Static Audit (`nlp-ticket-triage --validate-nlp --json-summary`):**

```json
{
  "passed": 10,
  "total": 10,
  "checks": [
    { "name": "ticket_json_schema_strict", "passed": true, "detail": "additionalProperties=false y 5 categorías válidas" }
  ]
}
```

| JSON Field | Type | Operational Interpretation |
| :--- | :--- | :--- |
| `run_id` / `executed_utc` | `str` | Unique audit identifier (`nlp-<12hex>`) and UTC timestamp recorded in `nlp_pipeline_runs`. |
| `train_valid_count` / `infer_valid_count` / `duplicates_skipped` / `quarantined_count` | `int` | ETL totals after schema checks, `ticket_id` + `content_sha256` deduplication (including cross-split train -> inference blocking), and deduplicated quarantine export. |
| `pii_entities_masked` / `metrics.pii_leaked_in_vocab` | `int` | Total PII/secret tokens masked pre-ML and mandatory `0`-leak verification across both TF-IDF vocabularies (`word_tfidf` + `char_tfidf`). |
| `metrics.evaluation_split_mode` / `metrics.holdout_leakage_overlap_count` | `str` / `int` | Active split strategy (`"group_stratified"` global atomic default, or `"stratified"` fallback for tiny degenerate datasets) and normalized text overlap between train and test (`0` in `group_stratified`). |
| `metrics.auto_routed_test_pct` / `metrics.auto_routed_accuracy_pct` / `metrics.manual_review_test_pct` | `float` | Honest auto-routing coverage and precision on holdout (reports `0.0`—never misleading `100.0`—when zero samples pass thresholds). |
| `auto_routed_count` / `manual_review_count` | `int` | Inference batch split between `triage_predictions.csv` (`auto_routed`) and `manual_review_queue.csv` (`manual_review`). |
| `model_path` / `manifest_path` / `model_sha256` | `str` | Paths to the pure-JSON model (`ticket_classifier.json`), manifest, and SHA-256 digest verified via round-trip reload before inference. |
| `rust_acceleration` | `object` | Runtime availability of `orjson` and `portfolio_fast_core` (pure-Python fallback active when `false`). |

### c. Possible Scenarios, States & Exit Codes

| Operational Scenario | Triggering Condition | Exact Pipeline Behavior | Exit Code |
| :--- | :--- | :--- | :--- |
| **Clean batch training & governed triage** | `nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary`. | Validates & masks PII, trains on leak-free `group_stratified` split (`holdout_leakage_overlap_count == 0`, `pii_leaked_in_vocab == 0`), saves `ticket_classifier.json` + `model_manifest.json`, reloads verifying SHA-256, triages inference tickets, writes CSV/JSON exports, and appends WORM audit row. | `0` |
| **High-confidence auto-routed ticket (`auto_routed`)** | `confidence >= confidence_threshold` (`0.62`) **and** `class_margin >= min_class_margin` (`0.15`). | Sets `routing_decision = "auto_routed"`, `review_reason = "confidence_and_margin_ok"`, and computes priority (`critical` for keywords like `phishing`/`error 500`/`caida`/`urgente`, `high` for `acceso_seguridad` or keywords like `duplicado`/`dañada`/`bloqueo`, else `medium`/`low`). | `0` |
| **Human-in-the-Loop escalation (`manual_review`)** | Ambiguous/vague ticket with `confidence < 0.62` **or** `class_margin < 0.15` (e.g., `AMBIGUOUS_SAMPLES`). | Sets `routing_decision = "manual_review"` with explicit `review_reason` (`low_confidence(...)`, `low_margin(...)`, or both joined by `;`) and writes it to `manual_review_queue.csv` for human oversight. | `0` |
| **Empty inference batch or repeated runs** | `infer_rows=[]` or back-to-back runs against the same audit DB. | Completes cleanly (`infer_valid_count=0`, `auto_routed_count=0`, `manual_review_count=0`), writes header-only prediction CSVs, and appends a fresh `run_id` into `nlp_pipeline_runs`. | `0` |
| **Pre-ML PII/PAN masking & DQ Quarantine** | Tickets containing emails, phones, DNI/CUIT, Luhn PANs, or secrets; or corrupt records with bad `ticket_id`, invalid channel/timestamp, empty/overlong text, or formula prefixes (`=`, `+`, `-`, `@`). | Valid tickets have PII masked pre-ML (`[MASKED_*]`); rejected rows are deduplicated, PII-redacted, and CWE-1236 sanitized into `tickets_quarantine.csv` without aborting valid tickets. | `0` |
| **Static audit (`--validate-nlp`)** | Executes 10 checks in `src/nlp_triage/validator.py`. | Returns `exit 0` only when `passed == 10` (`10/10`); returns `exit 1` if any check fails (e.g., hardcoded secret, `joblib.load` regression, or incomplete schema). | `0` (10/10) / `1` (<10) |
| **Tampered model, `.joblib` file, or HMAC mismatch (`CWE-502`)** | 1-byte tamper in `ticket_classifier.json`, `sha256` or `hmac_sha256` mismatch (`NLP_MODEL_SIGNING_KEY`), `.joblib`/`.pkl` extension, malformed JSON, or missing manifest. | `load_verified_model()` immediately raises `RuntimeError` (or `FileNotFoundError` when missing) **before loading**; CLI writes `ERROR: ...` to `stderr` and exits `1`. | `1` |
| **Pre-training group/text leakage or PII leak guard** | Group/text overlap in `group_stratified` mode (`train_groups & test_groups != ∅`), `pii_leaked_in_vocab > 0`, or `contains_unmasked_pii(pred.masked_text)` on inference output. | Aborts with `RuntimeError` before saving the model or exporting predictions, printing `ERROR:` to `stderr`. | `1` |
| **Invalid CLI params, tiny dataset, CWE-22, or WORM tamper** | `--threshold` outside `[0.25, 0.99]`, `--min-margin` outside `[0.0, 0.80]`, `--train-size < 50`, invalid `MODEL_CLOUD_URI`, `--predict` formula prefix or length `< 5`, `< 25` labeled tickets, `< 2` classes, Path Traversal in `safe_subpath()`, or `UPDATE`/`DELETE` on `nlp_pipeline_runs` (`sqlite3.DatabaseError`). | Fails closed immediately; CLI prints `ERROR: <reason>` to `sys.stderr` and returns exit code `1`. | `1` |

### d. Stream Separation (`stdout` vs `stderr`)

- **`stderr`:** receives all fatal CLI errors caught by `main()` (`ERROR: <exc>` in `src/nlp_triage/pipeline.py`), keeping error diagnostics separated on `exit 1`.
- **`stdout`:** emits the structured `--json-summary` output (`--validate-nlp`, `--predict`, and batch runs). Note that `src/nlp_triage/logger.py` writes `ISO-8601 UTC` (`time.gmtime`, `Z` suffix) INFO logs to `sys.stdout`; for batch runs piped straight into a JSON parser (`jq`), set `LOG_LEVEL=WARNING` (e.g., `LOG_LEVEL=WARNING nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary`) so `stdout` carries strictly the pure JSON document. Both `--validate-nlp --json-summary` and `--predict ... --json-summary` emit pure JSON directly to `stdout`.

---

## Data Governance & Regulatory Compliance

### Regulatory Alignment: GDPR, EU AI Act, PCI-DSS v4.0 & WORM Audit

- **GDPR (Art. 5 Data Minimization, Art. 25 Privacy by Design, Art. 32 Security):**
  - Mandatory pre-ML PII masking (`mask_pii_spanish()`), stripping of `[MASKED_*]` placeholders prior to TF-IDF, deterministic SHA-256 email pseudonymization (`customer_email_sha256`), mandatory `audit_vocabulary_zero_pii(model) == 0`, and post-inference `contains_unmasked_pii()` defense-in-depth check.
- **EU AI Act (Art. 14 Human Oversight & Art. 13 Transparency):**
  - Dual **Human-in-the-Loop** gate (`confidence_threshold >= 0.62` and `min_class_margin >= 0.15`) preventing silent automated routing on ambiguous tickets, explicitly logging `second_category`, `class_margin`, and `review_reason` into `manual_review_queue.csv`.
  - Honest evaluation guarantees: global atomic `group_stratified` splitting (`holdout_leakage_overlap_count == 0`), fixed 15-phrase unseen generalization benchmark (`UNSEEN_GENERALIZATION_BENCHMARK`), and `auto_routed_accuracy_pct = 0.0` whenever `auto_total == 0`.
- **PCI-DSS v4.0 (Req. 3 Protect Stored Account Data):**
  - Algorithmic **Luhn** PAN detection (`_luhn_valid` / `_mask_pan_match`) masks 13–19 digit valid card numbers to `[MASKED_PAN]` before hashing, vectorization, or quarantine persistence.
- **Immutable WORM Audit (`SQLite WAL`):**
  - `nlp_pipeline_runs` runs in `WAL` mode with `PRAGMA wal_checkpoint(TRUNCATE)` and triggers `trg_nlp_runs_no_update` / `trg_nlp_runs_no_delete` (`BEFORE UPDATE` / `BEFORE DELETE -> RAISE(ABORT)`), preserving tamper-evident lineage of `model_sha256` and triage thresholds.

### Data Classification & Retention Policy

| Classification | Data / Artifacts | Mandatory Controls | Retention & Quarantine Policy |
| :--- | :--- | :--- | :--- |
| **Restricted / PII & PCI** | Raw ticket text, `customer_email`, DNI/CUIT IDs, phone numbers, Luhn PANs, and secrets (`Bearer`/`sk_*`/`AKIA*`). | Pre-ML masking (`mask_pii_spanish`), SHA-256 pseudonymization (`hash_pii_email`), `0-PII` vocabulary audit, and post-inference PII guard. | Zero cleartext PII persisted in models, CSVs, or SQLite; rejected payloads are redacted in `tickets_quarantine.csv` for governed purge (30–90 days). |
| **Confidential** | `ticket_classifier.json`, `model_manifest.json`, optional `NLP_MODEL_SIGNING_KEY`, `nlp_triage_audit.db`. | Zero-pickle pure-JSON serialization, constant-time `SHA-256` + `HMAC-SHA256` verification (`hmac.compare_digest`), SQLite WAL WORM triggers. | Immutable SHA-256-versioned model registry; append-only audit ledger. |
| **Internal** | `triage_predictions.csv`, `manual_review_queue.csv`, `model_evaluation.json`. | CWE-1236 CSV neutralization (`sanitize_csv_values_batch`), `contains_unmasked_pii() == False` assertion. | Operational support queue and calibration tracking retention. |
| **Public** | `schemas/ticket_event_v1.schema.json`, `docs/NLP_GOVERNANCE_AND_TRIAGE.md`, and synthetic Spanish generator without real PII. | 10-check static validator (`validate_nlp_project()`: clean AST, `SECRET_SCAN_RE`, `EMAIL_SCAN_RE` limited to example domains). | MIT-licensed repo free of production secrets or real customer records. |

---

## OWASP Top 10 (2021) & CWE Security Matrix

> Strictly grounded in the real security controls implemented in `src/nlp_triage/`, `schemas/`, `scripts/`, and `Containerfile`.

| OWASP Category (2021) | CWE(s) | Implemented Control in `25-nlp-ticket-classification` | File / Function | Automated Verification |
| :--- | :--- | :--- | :--- | :--- |
| **A01 · Broken Access Control** | `CWE-22`, `CWE-250` | `safe_subpath()` enforces `SAFE_SEGMENT_RE`, rejects `..`, and checks `is_relative_to(base)` to block Path Traversal on models, CSVs, and quarantine; container runs as non-root `USER appuser` (UID `10001`). | `src/nlp_triage/security.py` (`safe_subpath`), `Containerfile` | `test_safe_subpath_blocks_path_traversal_cwe22`, check `containerfile_rootless_appuser` |
| **A02 · Cryptographic Failures** | `CWE-312`, `CWE-328`, `CWE-798` | Pre-ML masking of emails, phones, DNI/CUIT, Luhn PANs (`_luhn_valid`), and secrets (`SECRET_TOKEN_RE`), SHA-256 `hash_pii_email()`, `audit_vocabulary_zero_pii()`, and static `SECRET_SCAN_RE`/`EMAIL_SCAN_RE` scans. | `src/nlp_triage/security.py`, `src/nlp_triage/nlp_model.py`, `src/nlp_triage/validator.py` | `test_mask_pii_spanish_covers_all_entities`, `test_end_to_end_pipeline_metrics_triage_and_exports`, check `python_sources_ast_and_zero_secrets_clean` |
| **A03 · Injection** | `CWE-1236`, `CWE-89`, `CWE-78` | `sanitize_csv_value()` / `sanitize_csv_values_batch()` neutralize CSV formula prefixes while preserving pure negative numbers; `dataset.py` and `predict_single_text()` reject `=`, `+`, `-`, `@` prefixes; SQLite uses parameterized `?` queries; `scripts/deploy_nlp.ps1` enforces `[ValidatePattern]` and `[ValidateRange]`. | `src/nlp_triage/security.py`, `src/nlp_triage/dataset.py`, `src/nlp_triage/pipeline.py`, `scripts/deploy_nlp.ps1` | `test_csv_formula_injection_sanitization_cwe1236`, `test_etl_rejects_formula_prefixes_and_deduplicates_id_content_and_quarantine`, check `deploy_scripts_cwe78_validated` |
| **A04 · Insecure Design** | `CWE-20`, `CWE-400` | Strict bounds in `NLPTriageConfig.__post_init__` (`train_tickets_count`, `infer_tickets_count`, `confidence_threshold`, `min_class_margin`, `max_input_tickets`, `max_text_chars`), `additionalProperties: false` JSON Schema, pre-training leakage guard, and HITL gate. | `src/nlp_triage/config.py`, `schemas/ticket_event_v1.schema.json`, `src/nlp_triage/nlp_model.py` | `test_config_bounds_and_cli_rejects_invalid_threshold`, `test_group_stratified_split_zero_leakage_when_subjects_shared_across_classes` |
| **A05 · Security Misconfiguration** | `CWE-16`, `CWE-250` | Rootless `Containerfile` (`docker.io/library/python:3.11-slim`, `USER appuser`, `PIP_NO_CACHE_DIR=1`, non-editable install), `Set-StrictMode -Version Latest` in PowerShell, and `.dockerignore`. | `Containerfile`, `scripts/deploy_nlp.ps1`, `.dockerignore` | `nlp-ticket-triage --validate-nlp` (`10/10`), `check_compliance` |
| **A06 · Vulnerable & Outdated Components** | `CWE-1104` | Bounded dependencies in `pyproject.toml`/`requirements.txt`, `pip`/`setuptools>=77.0.0` upgrade in OCI build, and strict `pytest -v -W error` (zero warnings). | `pyproject.toml`, `requirements.txt`, `Containerfile` | `pytest -v -W error` |
| **A07 · Identification & Authentication Failures** | `CWE-345` | Offline batch/CLI runtime with zero session endpoints or hardcoded credentials; model authenticity optionally signed via environment-injected `HMAC-SHA256` (`NLP_MODEL_SIGNING_KEY`). | `src/nlp_triage/nlp_model.py` (`_compute_hmac_hex`, `load_verified_model`) | `test_model_sha256_integrity_blocks_tampered_joblib_cwe502` |
| **A08 · Software & Data Integrity Failures** | `CWE-502`, `CWE-208`, `CWE-353` | Complete removal of `pickle`/`joblib.load()`, explicit rejection of `.joblib`/`.pkl` files, pure-JSON `SafeJSONNLPClassifier` with finite-weight validation, atomic writes (`tmp -> os.replace`), constant-time `SHA-256` + `HMAC-SHA256` verification (`hmac.compare_digest`), and WORM SQLite WAL triggers. | `src/nlp_triage/nlp_model.py`, `src/nlp_triage/security.py` (`file_sha256`), `src/nlp_triage/pipeline.py` | `test_model_sha256_integrity_blocks_tampered_joblib_cwe502`, `test_honest_evaluation_metrics_zero_auto_routed_and_json_model_parity`, `test_sqlite_wal_audit_is_immutable` |
| **A09 · Security Logging & Monitoring Failures** | `CWE-532`, `CWE-778` | Structured `ISO-8601 UTC` logging (`time.gmtime`) emitting aggregate counts only (never raw ticket text or PII), plus immutable run audit rows in `nlp_pipeline_runs` (SQLite WAL WORM). | `src/nlp_triage/logger.py`, `src/nlp_triage/pipeline.py` | `test_logger_uses_utc_gmtime_and_z_suffix`, `test_sqlite_wal_audit_is_immutable` |
| **A10 · Server-Side Request Forgery (SSRF)** | `CWE-20`, `CWE-918` | 100% offline/local execution with zero outbound HTTP calls; `MODEL_CLOUD_URI` restricted by `CLOUD_URI_RE` strictly to allowed object-storage schemes (`s3://`, `gs://`, `abfss://`), rejecting `http://`, `file://`, or arbitrary URLs. | `src/nlp_triage/config.py` (`CLOUD_URI_RE`) | `test_config_bounds_and_cli_rejects_invalid_threshold` |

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

# 2. Train, verify pure-JSON SHA-256 artifact, and run governed batch triage
nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary

# 3. Predict a single ticket interactively (with automatic PII masking)
nlp-ticket-triage --predict "Me cobraron dos veces la factura mensual y necesito reembolso urgente" --json-summary

# 4. Strict test suite
pytest -v -W error
```

## Cloud Deployment & Data Loading (Docker, Podman · AWS · Azure · GCP)

### Rootless OCI Container & Wheel (Docker / Podman)

```powershell
# Build self-contained wheel (bundles resources/ticket_event_v1.schema.json)
python -m pip wheel --no-deps --no-build-isolation .

# Using Podman (default) or Docker (-ContainerCli docker)
.\scripts\deploy_nlp.ps1 -Target build -ContainerCli podman
.\scripts\deploy_nlp.ps1 -Target validate -ContainerCli podman
.\scripts\deploy_nlp.ps1 -Target run-triage -ContainerCli podman -TrainSize 600 -InferSize 150
```

### Multi-Cloud Service Mapping Table

| Capability / Layer | Amazon Web Services (AWS) | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Container Registry & Runtime** | Amazon ECR + Amazon ECS Fargate / AWS Lambda (Container Image) | Azure Container Registry (ACR) + Azure Container Apps Jobs | Artifact Registry + Cloud Run Jobs |
| **Zero-Pickle Model Registry (`MODEL_CLOUD_URI`)** | Amazon S3 (`s3://<BUCKET>/nlp/models/ticket_classifier.json` + `model_manifest.json`) with SSE-KMS | Azure ADLS Gen2 (`abfss://<CONTAINER>@<STORAGE_ACCOUNT>.dfs.core.windows.net/nlp/models/ticket_classifier.json`) | Google Cloud Storage (`gs://<BUCKET>/nlp/models/ticket_classifier.json` + `model_manifest.json`) |
| **Analytical Serving & HITL Queues** | AWS Glue + Amazon Athena (`triage_predictions.csv`, `manual_review_queue.csv`, `model_evaluation.json`) | Azure Synapse Analytics Serverless SQL (`OPENROWSET` over CSV/JSON queues) | BigQuery (`bq load` for `triage_predictions.csv` and `manual_review_queue.csv`) |
| **Signing Key & Secrets (`CWE-502`)** | AWS Secrets Manager (`NLP_MODEL_SIGNING_KEY` for HMAC-SHA256) + IAM Task Role | Azure Key Vault + User-Assigned Managed Identity | Secret Manager + Workload Identity / Service Account |
| **Scheduling / MLOps Orchestration** | Amazon EventBridge Scheduler / AWS Step Functions | Azure Container Apps Cron / Azure Machine Learning Pipelines | Cloud Scheduler / Vertex AI Pipelines |

> **Cloud-Native Guarantees:** `Containerfile` runs as non-root `USER appuser` (UID `10001`) and supports read-only root filesystems via `MODEL_DIR=/tmp/models`, `EXPORT_DIR=/tmp/exports`, `QUARANTINE_DIR=/tmp/quarantine`, and `AUDIT_DB_PATH=/tmp/nlp_triage_audit.db`. `MODEL_CLOUD_URI` strictly validates `s3://`, `gs://`, and `abfss://` schemes (`CLOUD_URI_RE`), recording the URI alongside the `SHA-256` digest and optional `HMAC-SHA256` signature (`NLP_MODEL_SIGNING_KEY`) in `model_manifest.json`.

### AWS Integration

1. **Push the OCI image to Amazon ECR and store the HMAC signing key (`NLP_MODEL_SIGNING_KEY`) in Secrets Manager:**
```bash
aws ecr create-repository --repository-name nlp-ticket-triage --region <AWS_REGION>
aws ecr get-login-password --region <AWS_REGION> | podman login --username AWS --password-stdin <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com

podman build -f Containerfile -t <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com/nlp-ticket-triage:latest .
podman push <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com/nlp-ticket-triage:latest

aws secretsmanager create-secret \
  --name nlp-triage/model-signing-key \
  --secret-string "<HMAC_SIGNING_KEY>" \
  --region <AWS_REGION>
```

2. **Run governed training & batch triage on Amazon ECS Fargate:**
```bash
aws ecs run-task \
  --cluster <ECS_CLUSTER> \
  --launch-type FARGATE \
  --task-definition nlp-triage-job:1 \
  --network-configuration "awsvpcConfiguration={subnets=[<PRIVATE_SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
  --overrides '{
    "containerOverrides": [{
      "name": "nlp-ticket-triage",
      "command": ["--train-size", "600", "--infer-size", "150", "--threshold", "0.62", "--min-margin", "0.15", "--json-summary"],
      "environment": [
        {"name": "MODEL_DIR", "value": "/tmp/models"},
        {"name": "EXPORT_DIR", "value": "/tmp/exports"},
        {"name": "QUARANTINE_DIR", "value": "/tmp/quarantine"},
        {"name": "AUDIT_DB_PATH", "value": "/tmp/nlp_triage_audit.db"},
        {"name": "MODEL_CLOUD_URI", "value": "s3://<BUCKET>/nlp/models/ticket_classifier.json"}
      ]
    }]
  }'
```

3. **Upload the pure-JSON model, manifest, and HITL queues to Amazon S3 and query via AWS Glue / Athena:**
```bash
aws s3 cp data/models/ticket_classifier.json s3://<BUCKET>/nlp/models/ticket_classifier.json --sse aws:kms
aws s3 cp data/models/model_manifest.json s3://<BUCKET>/nlp/models/model_manifest.json --sse aws:kms
aws s3 cp data/exports/triage_predictions.csv s3://<BUCKET>/nlp/predictions/triage_predictions.csv --sse aws:kms
aws s3 cp data/exports/manual_review_queue.csv s3://<BUCKET>/nlp/manual_review/manual_review_queue.csv --sse aws:kms
aws s3 cp data/exports/model_evaluation.json s3://<BUCKET>/nlp/evaluation/model_evaluation.json --sse aws:kms
aws s3 cp data/warehouse/nlp_triage_audit.db s3://<BUCKET>/nlp/audit/nlp_triage_audit.db --sse aws:kms

aws glue start-crawler --name nlp-triage-exports-crawler --region <AWS_REGION>
aws athena start-query-execution \
  --query-string "SELECT predicted_category, routing_decision, priority, COUNT(*) AS tickets FROM nlp_triage_db.predictions GROUP BY 1, 2, 3;" \
  --result-configuration "OutputLocation=s3://<BUCKET>/athena-results/"
```

### Microsoft Azure Integration

1. **Build the image in ACR and store `NLP_MODEL_SIGNING_KEY` in Azure Key Vault:**
```bash
az acr build --registry <ACR_NAME> --image nlp-ticket-triage:latest --file Containerfile .

az keyvault secret set \
  --vault-name <KEY_VAULT_NAME> \
  --name nlp-model-signing-key \
  --value "<HMAC_SIGNING_KEY>"
```

2. **Create and trigger an Azure Container Apps Job with HMAC signing injected from Key Vault:**
```bash
az containerapp job create \
  --name nlp-triage-job \
  --resource-group <RG> \
  --environment <ACA_ENV> \
  --trigger-type Schedule \
  --cron-expression "0 */6 * * *" \
  --image <ACR_NAME>.azurecr.io/nlp-ticket-triage:latest \
  --registry-server <ACR_NAME>.azurecr.io \
  --mi-user-assigned <MANAGED_IDENTITY_ID> \
  --secrets "signing-key=keyvaultref:https://<KEY_VAULT_NAME>.vault.azure.net/secrets/nlp-model-signing-key,identityref:<MANAGED_IDENTITY_ID>" \
  --env-vars \
    MODEL_DIR=/tmp/models EXPORT_DIR=/tmp/exports QUARANTINE_DIR=/tmp/quarantine AUDIT_DB_PATH=/tmp/nlp_triage_audit.db \
    CONFIDENCE_THRESHOLD=0.62 MIN_CLASS_MARGIN=0.15 \
    MODEL_CLOUD_URI=abfss://<CONTAINER>@<STORAGE_ACCOUNT>.dfs.core.windows.net/nlp/models/ticket_classifier.json \
    NLP_MODEL_SIGNING_KEY=secretref:signing-key \
  --args "--train-size" "600" "--infer-size" "150" "--json-summary"

az containerapp job start --name nlp-triage-job --resource-group <RG>
```

3. **Upload model, manifest, and queues to ADLS Gen2 and inspect the HITL queue in Azure Synapse:**
```bash
az storage fs file upload-batch --account-name <STORAGE_ACCOUNT> --destination <CONTAINER>/nlp/models --source data/models --auth-mode login
az storage fs file upload-batch --account-name <STORAGE_ACCOUNT> --destination <CONTAINER>/nlp/exports --source data/exports --auth-mode login

az synapse sql query \
  --workspace-name <SYNAPSE_WORKSPACE> \
  --sql "SELECT predicted_category, review_reason, COUNT(*) AS pending_hitl FROM OPENROWSET(BULK 'https://<STORAGE_ACCOUNT>.dfs.core.windows.net/<CONTAINER>/nlp/exports/manual_review_queue.csv', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) AS q GROUP BY predicted_category, review_reason;"
```

### Google Cloud Platform (GCP) Integration

1. **Push the image to Artifact Registry and create the `NLP_MODEL_SIGNING_KEY` secret in Secret Manager:**
```bash
gcloud artifacts repositories create nlp-triage \
  --repository-format=docker --location=<GCP_REGION> --project=<PROJECT_ID>

gcloud auth configure-docker <GCP_REGION>-docker.pkg.dev
podman build -f Containerfile -t <GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/nlp-triage/nlp-ticket-triage:latest .
podman push <GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/nlp-triage/nlp-ticket-triage:latest

printf "%s" "<HMAC_SIGNING_KEY>" | gcloud secrets create nlp-model-signing-key --data-file=- --project=<PROJECT_ID>
```

2. **Deploy and run a Cloud Run Job with `MODEL_CLOUD_URI` pointing to GCS:**
```bash
gcloud run jobs create nlp-triage-job \
  --image=<GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/nlp-triage/nlp-ticket-triage:latest \
  --region=<GCP_REGION> \
  --service-account=<SA_NAME>@<PROJECT_ID>.iam.gserviceaccount.com \
  --set-env-vars="MODEL_DIR=/tmp/models,EXPORT_DIR=/tmp/exports,QUARANTINE_DIR=/tmp/quarantine,AUDIT_DB_PATH=/tmp/nlp_triage_audit.db,CONFIDENCE_THRESHOLD=0.62,MIN_CLASS_MARGIN=0.15,MODEL_CLOUD_URI=gs://<BUCKET>/nlp/models/ticket_classifier.json" \
  --set-secrets="NLP_MODEL_SIGNING_KEY=nlp-model-signing-key:latest" \
  --args="--train-size,600,--infer-size,150,--json-summary"

gcloud run jobs execute nlp-triage-job --region=<GCP_REGION> --wait
```

3. **Upload model, manifest, and exports to GCS and load predictions & HITL queue into BigQuery:**
```bash
gcloud storage cp data/models/ticket_classifier.json data/models/model_manifest.json gs://<BUCKET>/nlp/models/
gcloud storage cp data/exports/triage_predictions.csv data/exports/manual_review_queue.csv data/exports/model_evaluation.json gs://<BUCKET>/nlp/exports/
gcloud storage cp data/warehouse/nlp_triage_audit.db gs://<BUCKET>/nlp/audit/

bq load --autodetect --replace --source_format=CSV --skip_leading_rows=1 \
  <PROJECT_ID>:nlp_triage.triage_predictions \
  gs://<BUCKET>/nlp/exports/triage_predictions.csv

bq load --autodetect --replace --source_format=CSV --skip_leading_rows=1 \
  <PROJECT_ID>:nlp_triage.manual_review_queue \
  gs://<BUCKET>/nlp/exports/manual_review_queue.csv
```

---

## License & Authorship

Authored and maintained by **Lucho (`@luchoxiii`)** under the **MIT License** in [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering).
