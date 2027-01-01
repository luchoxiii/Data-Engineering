# 25 - NLP Ticket Classification & Governed Triage (Spanish)

> **🌐 Idioma:** Español (este archivo) · [English version](README.en.md)  
> **Autor:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **Licencia:** MIT License (ver [LICENSE](../LICENSE))

Pipeline productivo de **clasificación NLP y triage automático de tickets de soporte en español** con **enmascaramiento PII previo al modelo** (emails, teléfonos, DNI/CUIT, tarjetas Luhn PAN y secretos), **split atómico global `group_stratified` con guardián pre-entrenamiento anti-fuga de datos**, **serialización JSON pura sin `pickle`/`joblib` verificada con `SHA-256` y firma `HMAC-SHA256` opcional (OWASP A08 / CWE-502)**, **compuerta dual Human-in-the-Loop** (confianza calibrada + margen entre clases), **aceleración opcional en Rust (`portfolio_fast_core`)** y **auditoría inmutable WORM en SQLite WAL**.

---

## Tipo de arquitectura

**Patrón:** *Governed NLP Inference & Triage Pipeline (JSON Schema v1 + Pre-ML PII Masking + Dual Dedup → Global Atomic Group-Stratified Split & Zero-Leakage Guard → Calibrated Hybrid TF-IDF + Logistic Regression → Pure-JSON SHA-256/HMAC Artifact → Dual Confidence/Margin HITL Gate → Immutable SQLite WAL WORM Audit)*

### Diagrama de Arquitectura y Fronteras de Confianza (*Trust Boundaries*)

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

### Tabla de Responsabilidades por Componente

| Componente / Archivo | Capa / Frontera | Responsabilidad Técnica Exacta |
| :--- | :--- | :--- |
| `src/nlp_triage/__init__.py` | Paquete raíz | Expone metadatos de versión del paquete `nlp_triage`. |
| `src/nlp_triage/config.py` | Configuración (`CWE-20`/`CWE-400`) | Dataclass inmutable `NLPTriageConfig` que valida cotas de `train_tickets_count` (`[50, 200000]`), `infer_tickets_count` (`[10, 200000]`), `test_split_ratio` (`[0.10, 0.40]`), `confidence_threshold` (`[0.25, 0.99]`), `min_class_margin` (`[0.0, 0.80]`), `max_input_tickets`, `max_text_chars` y regex estricto `CLOUD_URI_RE` (`s3://`, `gs://`, `abfss://`). |
| `src/nlp_triage/security.py` | Seguridad PII & OWASP | `mask_pii_spanish()` (enmascara `SECRET_TOKEN_RE`, `EMAIL_RE`, tarjetas válidas por `_luhn_valid`, `CUIT_CUIL_RE`, `DNI_RE`, `PHONE_RE`), `contains_unmasked_pii()`, `hash_pii_email()` (SHA-256 + `portfolio_fast_core` opcional), `file_sha256()`, `sanitize_csv_value()` / `sanitize_csv_values_batch()` (CWE-1236 preservando negativos puros), `safe_subpath()` (CWE-22) y `rust_acceleration_status()`. |
| `src/nlp_triage/dataset.py` | Ingesta, DQ & Generador | Generador composicional `generate_spanish_tickets()`, benchmark fijo `UNSEEN_GENERALIZATION_BENCHMARK` (15 frases reales no vistas), muestras ambiguas `AMBIGUOUS_SAMPLES` y `validate_and_mask_tickets()` con deduplicación dual (`ticket_id` + `_dedup_fingerprint` insensible a tildes/espacios), bloqueo cross-split (`exclude_ids`/`exclude_hashes`) y enmascaramiento PII previo a ML. |
| `src/nlp_triage/nlp_model.py` | Motor NLP, Zero-Leakage & CWE-502 | `normalize_spanish_nlp_text()` (remueve `[MASKED_*]`, acentos NFKD y números aislados preservando `500`/`502`/`504`/`403`/`2fa`), `_build_global_atomic_groups()` + `_stratified_group_split_tickets()` (agrupamiento atómico global entre clases con guardián pre-entrenamiento `train_groups.isdisjoint(test_groups)`), `build_nlp_pipeline()` (`FeatureUnion` palabras 1–2 + `char_wb` 3–5 + `CalibratedClassifierCV(LogisticRegression)`), `audit_vocabulary_zero_pii()`, `save_verified_model()` / `load_verified_model()` (JSON puro `SafeJSONNLPClassifier`, cero `pickle`/`joblib`, SHA-256 + HMAC-SHA256 opcional), `predict_and_triage()` y `_assign_priority()`. |
| `src/nlp_triage/pipeline.py` | Orquestación CLI & WORM | Entrypoint `nlp-ticket-triage`: ejecuta `run_nlp_triage_pipeline()` y `predict_single_text()`, impone guardia post-inferencia `contains_unmasked_pii()`, exporta CSV/JSON sanitizados, persiste auditoría inmutable SQLite WAL (`nlp_pipeline_runs` con triggers WORM `BEFORE UPDATE`/`BEFORE DELETE -> RAISE(ABORT)`) y expone flags `--validate-nlp`, `--train-size`, `--infer-size`, `--threshold`, `--min-margin`, `--predict` y `--json-summary`. |
| `src/nlp_triage/validator.py` | Auditoría Estática | `validate_nlp_project()` ejecuta 10 verificaciones estáticas: JSON Schema, pipeline TF-IDF calibrado, serialización JSON sin pickle + SHA-256 previo a carga, enmascaramiento PII pre-ML, compuerta HITL, triggers WORM SQLite WAL, `Containerfile` rootless, `deploy_nlp.ps1` CWE-78, documentación de gobernanza y AST Python limpio sin secretos/emails filtrados. |
| `src/nlp_triage/logger.py` | Observabilidad | `get_logger()` con formato `ISO-8601 UTC` (`time.gmtime`, sufijo `Z`), nivel configurable mediante `LOG_LEVEL`. |
| `schemas/ticket_event_v1.schema.json` y `src/nlp_triage/resources/ticket_event_v1.schema.json` | Contrato de Datos | Contrato JSON Schema Draft 2020-12 estricto (`additionalProperties: false`, 5 categorías válidas, 5 canales, regex `^TKT-[A-Za-z0-9_-]{3,40}$`), empaquetado también dentro del wheel. |
| `docs/NLP_GOVERNANCE_AND_TRIAGE.md` | Documentación de Gobernanza | Política de gobernanza NLP, prevención de fuga PII/data leakage y criterios de derivación manual Human-in-the-Loop. |
| `scripts/deploy_nlp.ps1` | Automatización OCI (`CWE-78`) | Wrapper PowerShell endurecido con `Set-StrictMode`, `[ValidatePattern]` y `[ValidateRange]` para `build`, `validate` y `run-triage` con Podman o Docker. |
| `Containerfile` | Empaquetado OCI Rootless | Imagen `docker.io/library/python:3.11-slim`, instalación compilada no-editable y usuario sin privilegios `USER appuser` (UID/GID `10001`). |

### Registros de Decisión Arquitectónica (ADRs) y Trade-offs

| ADR | Decisión adoptada | Alternativa rechazada | Justificación y trade-offs |
| :--- | :--- | :--- | :--- |
| **ADR-01 · Enmascaramiento PII Pre-ML + Auditoría Vocabulario 0-PII** | Ejecutar `mask_pii_spanish()` (secretos, emails, PAN Luhn, CUIT/CUIL, DNI, teléfonos) **antes** de deduplicar o vectorizar, eliminar `[MASKED_*]` en `normalize_spanish_nlp_text()`, verificar `audit_vocabulary_zero_pii(model) == 0` y re-validar cada texto inferido con `contains_unmasked_pii()`. | Enmascarar solo en la exportación final o entrenar sobre texto crudo confiando en `min_df`. | Impide que datos personales queden memorizados dentro del vocabulario TF-IDF del modelo; introduce sobrecosto lineal de regex/Luhn en ingesta pero garantiza cumplimiento GDPR/PCI-DSS por diseño. |
| **ADR-02 · Split Global Atómico `group_stratified` + Guardián Pre-Entrenamiento Anti-Fuga** | Construir componentes conexos globales por asunto/texto normalizado entre **todas las clases** (`_build_global_atomic_groups()` vía Union-Find), asignar cada grupo entero a train **o** test (`_stratified_group_split_tickets()`) y validar explícitamente `train_groups.isdisjoint(test_groups)` y `train_norm_set.isdisjoint(test_norm_set)` antes de `model.fit()`. | Usar `train_test_split` aleatorio simple o agrupar por clase de forma independiente (que filtra asuntos compartidos entre train y test). | Evita inflación artificial de `macro_f1_pct` por memorización de plantillas o asuntos compartidos entre clases; puede desplazar ligeramente la proporción real del test respecto a `test_split_ratio` (o caer a `"stratified"` solo en datasets mínimos degenerados). |
| **ADR-03 · Artefacto JSON Puro Sin Pickle (`SafeJSONNLPClassifier`) + Verificación SHA-256 / HMAC (`CWE-502`)** | Exportar únicamente vocabularios, vectores IDF y pesos/calibradores finitos a `ticket_classifier.json` (`nlp_triage_safe_json_v1`) de forma atómica (`os.replace`), exigir extensión `.json` y verificar `SHA-256` (y `HMAC-SHA256` si `NLP_MODEL_SIGNING_KEY` está definido) con `hmac.compare_digest` antes de instanciar `SafeJSONNLPClassifier`. | Deserializar archivos binarios con `joblib.load()` o `pickle.load()` directamente. | Elimina estructuralmente la ejecución arbitraria de código (`CWE-502`) con paridad numérica `< 1e-6` frente al `Pipeline` de `scikit-learn`; limita la serialización a modelos lineales calibrados + TF-IDF (suficiente y óptimo para triage determinista de baja latencia). |
| **ADR-04 · Probabilidades Calibradas + Compuerta Dual Human-in-the-Loop (HITL)** | Calibrar `LogisticRegression(class_weight="balanced")` mediante `CalibratedClassifierCV(..., method="sigmoid")` (adaptando `cv=min(3, min_train_class)`) y exigir simultáneamente `confidence >= 0.62` **y** `class_margin >= 0.15` para `auto_routed`, derivando el resto a `manual_review_queue.csv`. | Enrutar siempre por `argmax` sin calibración ni umbral de margen entre las dos clases principales. | Maximiza la precisión efectiva en colas automatizadas (`>= 95%`) y aísla tickets vagos o multi-tema para supervisión humana (EU AI Act); implica mantener una cola operativa de revisión manual. |

---

## Categorías de Triage (5 Colas)

| Categoría | Ejemplos de incidencias | Prioridad automática (`_assign_priority`) |
| :--- | :--- | :--- |
| `facturacion_pagos` | Cobros duplicados, comprobantes fiscales, rechazos de pago, devoluciones | `medium` / `high` / `critical` |
| `soporte_tecnico` | Errores 500/502/504, caídas en producción, bugs en app móvil, webhooks desconectados | `medium` / `high` / `critical` |
| `acceso_seguridad` | Bloqueos 2FA/MFA, alertas de phishing/intrusión, permisos RBAC 403, claves expiradas | `high` / `critical` |
| `logistica_envios` | Pedidos demorados, cajas dañadas, cambios de domicilio, envíos retenidos en aduana | `low` / `high` / `critical` |
| `cuenta_plan` | Upgrades de plan, bajas de membresía, licencias de equipo, pausas temporales | `low` / `medium` |

---

## Salidas del Pipeline y Posibles Escenarios

### a. Catálogo de artefactos generados

| Artefacto | Ruta real por defecto | Formato | Columnas / Campos clave | Propósito |
| :--- | :--- | :--- | :--- | :--- |
| **Modelo NLP Serializado Sin Pickle** | `data/models/ticket_classifier.json` | JSON puro (`nlp_triage_safe_json_v1`) | `format`, `classes`, `transformer_weights`, `vectorizers` (`vocabulary`, `idf`), `calibrated_folds` (`coef`, `intercept`, `calibrators`) | Artefacto productivo libre de `pickle`/`joblib` escrito atómicamente (`tmp -> os.replace`) y reconstruido por `SafeJSONNLPClassifier`. |
| **Manifiesto Criptográfico del Modelo** | `data/models/model_manifest.json` | JSON UTF-8 | `model_file`, `serialization_format`, `sha256`, `hmac_sha256` (opcional si existe `NLP_MODEL_SIGNING_KEY`), `saved_utc`, `classes`, `vocabulary_size`, `macro_f1_pct`, `unseen_benchmark_accuracy_pct`, `pii_leaked_in_vocab`, `cloud_artifact_uri` (opcional) | Verificación obligatoria de integridad antes de cargar el modelo (`CWE-502` / `CWE-208`) y trazabilidad MLOps en Object Storage. |
| **Predicciones de Triage (Todas)** | `data/exports/triage_predictions.csv` | CSV UTF-8 (`CWE-1236`, 11 columnas) | `ticket_id`, `customer_email_sha256`, `channel`, `predicted_category`, `confidence`, `second_category`, `class_margin`, `priority`, `routing_decision`, `review_reason`, `masked_text` | Registro completo de inferencia batch (`auto_routed` y `manual_review`) con cero PII sin enmascarar y fórmulas neutralizadas. |
| **Cola Human-in-the-Loop** | `data/exports/manual_review_queue.csv` | CSV UTF-8 (`CWE-1236`, 11 columnas) | Mismas 11 columnas filtradas estrictamente a `routing_decision == "manual_review"` | Subconjunto de tickets ambiguos o de baja confianza/margen destinados a agentes humanos para revisión supervisada. |
| **Métricas de Evaluación** | `data/exports/model_evaluation.json` | JSON UTF-8 | Campos exactos de `ModelEvaluationMetrics` (`train_samples`, `test_samples`, `accuracy_pct`, `macro_f1_pct`, `unseen_benchmark_*`, `per_class_f1`, `pii_leaked_in_vocab`, `holdout_leakage_overlap_count`, `evaluation_split_mode`) | Evidencia cuantitativa de calidad holdout sin fuga y generalización sobre las 15 frases no vistas. |
| **Cuarentena Sanitizada** | `data/quarantine/tickets_quarantine.csv` | CSV UTF-8 (`CWE-1236`, 3 columnas) | `ticket_id`, `error_reason`, `redacted_payload` | Tickets rechazados de train e inferencia deduplicados, con PII enmascarado y prefijos de fórmula neutralizados. |
| **Ledger de Auditoría WORM** | `data/warehouse/nlp_triage_audit.db` | SQLite 3 (`WAL`) | Tabla `nlp_pipeline_runs` con triggers `trg_nlp_runs_no_update` y `trg_nlp_runs_no_delete` (`RAISE(ABORT)`) | Registro histórico inmutable por `run_id` con conteos de entrenamiento, inferencia, PII enmascarado, `model_sha256` y umbrales HITL. |

### b. Estructura real de `--json-summary`

**1. Pipeline batch (`nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary`) — `NLPTriageRunReport.to_dict()`:**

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

**2. Predicción puntual (`nlp-ticket-triage --predict "..." --json-summary`) — `TriagePrediction`:**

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

**3. Auditoría estática (`nlp-ticket-triage --validate-nlp --json-summary`):**

```json
{
  "passed": 10,
  "total": 10,
  "checks": [
    { "name": "ticket_json_schema_strict", "passed": true, "detail": "additionalProperties=false y 5 categorías válidas" }
  ]
}
```

| Campo JSON | Tipo | Interpretación operativa |
| :--- | :--- | :--- |
| `run_id` / `executed_utc` | `str` | Identificador único (`nlp-<12hex>`) y timestamp UTC registrados en `nlp_pipeline_runs`. |
| `train_valid_count` / `infer_valid_count` / `duplicates_skipped` / `quarantined_count` | `int` | Conteos ETL tras validación de contrato, deduplicación por `ticket_id` + `content_sha256` (incluyendo bloqueo cross-split train -> inferencia) y cuarentena deduplicada. |
| `pii_entities_masked` / `metrics.pii_leaked_in_vocab` | `int` | Total de entidades PII/secretos enmascaradas antes del modelo y verificación obligatoria de `0` fugas en los vocabularios TF-IDF (`word_tfidf` + `char_tfidf`). |
| `metrics.evaluation_split_mode` / `metrics.holdout_leakage_overlap_count` | `str` / `int` | Modo del split (`"group_stratified"` atómico global por defecto, o `"stratified"` solo en datasets mínimos degenerados) y conteo de textos normalizados solapados entre train y test (`0` en modo `group_stratified`). |
| `metrics.auto_routed_test_pct` / `metrics.auto_routed_accuracy_pct` / `metrics.manual_review_test_pct` | `float` | Cobertura y precisión honesta sobre el subconjunto auto-enrutado (reporta `0.0` —nunca `100.0`— si ningún ticket supera los umbrales). |
| `auto_routed_count` / `manual_review_count` | `int` | Distribución del lote de inferencia entre `triage_predictions.csv` (`auto_routed`) y `manual_review_queue.csv` (`manual_review`). |
| `model_path` / `manifest_path` / `model_sha256` | `str` | Rutas del artefacto JSON puro (`ticket_classifier.json`), su manifiesto y el digest SHA-256 verificado en *round-trip* antes de inferir. |
| `rust_acceleration` | `object` | Indica si `orjson` y `portfolio_fast_core` están activos o ejecutándose en fallback Python puro. |

### c. Posibles escenarios, estados y códigos de salida

| Escenario operativo | Condición disparadora | Comportamiento exacto del pipeline | Código de salida |
| :--- | :--- | :--- | :--- |
| **Corrida batch completa limpia** | `nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary`. | Valida y enmascara PII, entrena sobre split `group_stratified` sin fugas (`holdout_leakage_overlap_count == 0`, `pii_leaked_in_vocab == 0`), guarda `ticket_classifier.json` + `model_manifest.json`, recarga verificando SHA-256, clasifica el lote de inferencia, exporta CSVs/JSON y registra auditoría WORM. | `0` |
| **Ticket auto-enrutado de alta confianza (`auto_routed`)** | `confidence >= confidence_threshold` (`0.62`) **y** `class_margin >= min_class_margin` (`0.15`). | Emite `routing_decision = "auto_routed"`, `review_reason = "confidence_and_margin_ok"` y asigna prioridad (`critical` ante keywords como `phishing`/`error 500`/`caida`/`urgente`, `high` en `acceso_seguridad` o keywords como `duplicado`/`dañada`/`bloqueo`, `medium` o `low`). | `0` |
| **Escalación Human-in-the-Loop (`manual_review`)** | Ticket ambiguo/vago con `confidence < 0.62` **o** `class_margin < 0.15` (p. ej. `AMBIGUOUS_SAMPLES`). | Emite `routing_decision = "manual_review"` con `review_reason` explícito (`low_confidence(...)`, `low_margin(...)` o ambos separados por `;`) y lo escribe en `manual_review_queue.csv` para revisión humana. | `0` |
| **Lote de inferencia vacío o re-ejecuciones sucesivas** | `infer_rows=[]` o múltiples corridas sobre la misma base de auditoría. | Completa limpiamente con `infer_valid_count=0`, `auto_routed_count=0`, `manual_review_count=0`, CSVs con encabezados válidos y cada corrida genera un nuevo `run_id` agregado (*append-only*) a `nlp_pipeline_runs`. | `0` |
| **Enmascaramiento PII/PAN pre-ML y cuarentena DQ** | Tickets con emails, teléfonos, DNI/CUIT, tarjetas Luhn o Bearer/API tokens; o registros con `ticket_id` inválido, canal fuera de catálogo, fecha inválida, `subject`/`body` vacío o con prefijo de fórmula (`=`, `+`, `-`, `@`). | Los PII válidos se enmascaran antes de vectorizar (`[MASKED_*]`); los registros corruptos o con fórmula se envían deduplicados y redactados a `tickets_quarantine.csv` con sanitización CWE-1236 sin detener el lote. | `0` |
| **Validación estática (`--validate-nlp`)** | Ejecución de los 10 controles de `src/nlp_triage/validator.py`. | Devuelve `exit 0` cuando `passed == 10` (`10/10`), o `exit 1` si algún check falla (p. ej. secreto detectado, `joblib.load` presente o schema incompleto). | `0` (10/10) / `1` (<10) |
| **Rechazo de modelo manipulado o `.joblib` (`CWE-502`)** | Alteración de 1 byte en `ticket_classifier.json`, discrepancia en `sha256` o `hmac_sha256` (`NLP_MODEL_SIGNING_KEY`), extensión `.joblib`/`.pkl`, JSON corrupto o manifiesto ausente. | `load_verified_model()` aborta inmediatamente con `RuntimeError` (o `FileNotFoundError` si falta el modelo/manifiesto) **sin deserializar**; el CLI escribe `ERROR: ...` en `stderr` y sale con `1`. | `1` |
| **Fuga de grupos/texto en entrenamiento o fuga PII** | Solapamiento de grupos/textos en modo `group_stratified` (`train_groups & test_groups != ∅`), `pii_leaked_in_vocab > 0`, o `contains_unmasked_pii(pred.masked_text)` en salida. | Aborta con `RuntimeError` antes de persistir el modelo o exportar predicciones, reportando `ERROR:` en `stderr`. | `1` |
| **Parámetros CLI inválidos, dataset insuficiente, CWE-22 o mutación WORM** | `--threshold` fuera de `[0.25, 0.99]`, `--min-margin` fuera de `[0.0, 0.80]`, `--train-size < 50`, `MODEL_CLOUD_URI` sin `s3://`/`gs://`/`abfss://`, `--predict` con prefijo de fórmula (`=`, `+`, `-`, `@`) o longitud `< 5`, `< 25` tickets etiquetados, `< 2` clases, Path Traversal en `safe_subpath()`, o `UPDATE`/`DELETE` en `nlp_pipeline_runs` (`sqlite3.DatabaseError`). | Fallo inmediato (*fail-closed*); el CLI imprime `ERROR: <motivo>` en `sys.stderr` y retorna código `1`. | `1` |

### d. Separación de streams (`stdout` vs `stderr`)

- **`stderr`:** recibe todos los errores fatales capturados por `main()` (`ERROR: <exc>` en `src/nlp_triage/pipeline.py`), garantizando diagnóstico limpio ante códigos de salida `1`.
- **`stdout`:** recibe la salida estructurada de `--json-summary` (`--validate-nlp`, `--predict` y corrida batch). Ten en cuenta que `src/nlp_triage/logger.py` dirige los logs `ISO-8601 UTC` (`time.gmtime`, sufijo `Z`) a `sys.stdout`; en modo batch, si querés encadenar la salida directamente a un parser JSON (`jq`), ejecutá con `LOG_LEVEL=WARNING` (p. ej. `LOG_LEVEL=WARNING nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary`) para que `stdout` contenga exclusivamente el documento JSON puro. En `--validate-nlp --json-summary` y `--predict ... --json-summary`, `stdout` ya emite JSON puro directamente.

---

## Gobernanza de Datos y Cumplimiento (Compliance)

### Marco Regulatorio: GDPR, EU AI Act, PCI-DSS v4.0 y Auditoría WORM

- **GDPR (Art. 5 Minimización, Art. 25 Privacidad desde el Diseño, Art. 32 Seguridad):**
  - Enmascaramiento PII obligatorio antes de cualquier vectorización (`mask_pii_spanish()`), eliminación de placeholders `[MASKED_*]` antes de TF-IDF, pseudonimización determinista de correos (`customer_email_sha256` con SHA-256), auditoría obligatoria `audit_vocabulary_zero_pii(model) == 0` y guardia post-inferencia `contains_unmasked_pii()`.
- **EU AI Act (Supervisión Humana Art. 14 y Transparencia Art. 13):**
  - Compuerta dual **Human-in-the-Loop** (`confidence_threshold >= 0.62` y `min_class_margin >= 0.15`) que evita decisiones automatizadas opacas sobre tickets ambiguos, registrando explícitamente `second_category`, `class_margin` y `review_reason` en `manual_review_queue.csv`.
  - Métricas honestas sin sesgo: split atómico global `group_stratified` (`holdout_leakage_overlap_count == 0`), benchmark independiente de 15 frases no vistas (`UNSEEN_GENERALIZATION_BENCHMARK`) y precisión `auto_routed_accuracy_pct = 0.0` cuando `auto_total == 0`.
- **PCI-DSS v4.0 (Req. 3 Protección de Datos de Titular de Tarjeta):**
  - Detección algorítmica de números PAN (13–19 dígitos válidos por **Luhn** en `_luhn_valid` / `_mask_pan_match`) sustituidos por `[MASKED_PAN]` antes de persistir predicciones, cuarentena o construir el vocabulario del modelo.
- **Auditoría Inmutable WORM (`SQLite WAL`):**
  - `nlp_pipeline_runs` opera en modo `WAL` con `PRAGMA wal_checkpoint(TRUNCATE)` y triggers `trg_nlp_runs_no_update` / `trg_nlp_runs_no_delete` (`BEFORE UPDATE` / `BEFORE DELETE -> RAISE(ABORT)`), preservando linaje completo del `model_sha256` y los umbrales de triage de cada corrida.

### Clasificación de Datos y Política de Retención

| Clasificación | Datos / Artefactos | Controles Obligatorios | Retención y Cuarentena |
| :--- | :--- | :--- | :--- |
| **Restricted / PII & PCI** | Texto crudo de tickets entrantes, `customer_email`, DNI/CUIT, teléfonos, tarjetas PAN Luhn y secretos (`Bearer`/`sk_*`/`AKIA*`). | Enmascaramiento pre-ML (`mask_pii_spanish`), pseudonimización SHA-256 (`hash_pii_email`), verificación `0-PII` en vocabulario y en predicciones exportadas. | Nunca se persiste PII en claro en modelo, CSVs ni SQLite; las filas rechazadas quedan redactadas en `tickets_quarantine.csv` para purga controlada (30–90 días). |
| **Confidential** | `ticket_classifier.json`, `model_manifest.json`, clave opcional `NLP_MODEL_SIGNING_KEY`, `nlp_triage_audit.db`. | Serialización JSON pura sin pickle, verificación `SHA-256` + `HMAC-SHA256` en tiempo constante (`hmac.compare_digest`), triggers WORM SQLite WAL. | Versionado de artefactos con digest SHA-256 inmutable; auditoría *append-only* para trazabilidad regulatoria. |
| **Internal** | `triage_predictions.csv`, `manual_review_queue.csv`, `model_evaluation.json`. | Sanitización CSV `CWE-1236` (`sanitize_csv_values_batch`), validación `contains_unmasked_pii() == False`. | Retención operativa de colas de soporte y seguimiento de SLA/calibración. |
| **Public** | Contrato `schemas/ticket_event_v1.schema.json`, documentación `docs/NLP_GOVERNANCE_AND_TRIAGE.md` y generador sintético sin PII real. | Auditoría estática `validate_nlp_project()` (10 checks: AST limpio, `SECRET_SCAN_RE`, `EMAIL_SCAN_RE` restringido a dominios de ejemplo). | Repositorio MIT libre de secretos o datos reales de clientes. |

---

## Seguridad OWASP Top 10 (2021) y Matriz CWE

> Matriz estrictamente fundamentada en los controles implementados en `src/nlp_triage/`, `schemas/`, `scripts/` y `Containerfile`.

| Categoría OWASP (2021) | CWE(s) | Control real implementado en `25-nlp-ticket-classification` | Archivo / Función | Verificación automatizada |
| :--- | :--- | :--- | :--- | :--- |
| **A01 · Broken Access Control** | `CWE-22`, `CWE-250` | `safe_subpath()` valida segmentos contra `SAFE_SEGMENT_RE`, rechaza `..` y verifica `is_relative_to(base)` para bloquear Path Traversal en modelos, CSVs y cuarentena; contenedor ejecutado como usuario no-root `USER appuser` (UID `10001`). | `src/nlp_triage/security.py` (`safe_subpath`), `Containerfile` | `test_safe_subpath_blocks_path_traversal_cwe22`, check `containerfile_rootless_appuser` |
| **A02 · Cryptographic Failures** | `CWE-312`, `CWE-328`, `CWE-798` | Enmascaramiento pre-ML de emails, teléfonos, DNI/CUIT, PAN Luhn (`_luhn_valid`) y tokens secretos (`SECRET_TOKEN_RE`), pseudonimización `hash_pii_email()` (SHA-256), auditoría `audit_vocabulary_zero_pii()` y escáner estático `SECRET_SCAN_RE`/`EMAIL_SCAN_RE`. | `src/nlp_triage/security.py`, `src/nlp_triage/nlp_model.py`, `src/nlp_triage/validator.py` | `test_mask_pii_spanish_covers_all_entities`, `test_end_to_end_pipeline_metrics_triage_and_exports`, check `python_sources_ast_and_zero_secrets_clean` |
| **A03 · Injection** | `CWE-1236`, `CWE-89`, `CWE-78` | `sanitize_csv_value()` / `sanitize_csv_values_batch()` neutralizan fórmulas CSV preservando negativos puros; `dataset.py` y `predict_single_text()` rechazan prefijos `=`, `+`, `-`, `@`; SQLite usa consultas parametrizadas `?`; `scripts/deploy_nlp.ps1` valida argumentos con `[ValidatePattern]` y `[ValidateRange]`. | `src/nlp_triage/security.py`, `src/nlp_triage/dataset.py`, `src/nlp_triage/pipeline.py`, `scripts/deploy_nlp.ps1` | `test_csv_formula_injection_sanitization_cwe1236`, `test_etl_rejects_formula_prefixes_and_deduplicates_id_content_and_quarantine`, check `deploy_scripts_cwe78_validated` |
| **A04 · Insecure Design** | `CWE-20`, `CWE-400` | Cotas estrictas en `NLPTriageConfig.__post_init__` (`train_tickets_count`, `infer_tickets_count`, `confidence_threshold`, `min_class_margin`, `max_input_tickets`, `max_text_chars`), JSON Schema con `additionalProperties: false`, guardián anti-fuga pre-entrenamiento y compuerta HITL. | `src/nlp_triage/config.py`, `schemas/ticket_event_v1.schema.json`, `src/nlp_triage/nlp_model.py` | `test_config_bounds_and_cli_rejects_invalid_threshold`, `test_group_stratified_split_zero_leakage_when_subjects_shared_across_classes` |
| **A05 · Security Misconfiguration** | `CWE-16`, `CWE-250` | `Containerfile` rootless (`docker.io/library/python:3.11-slim`, `USER appuser`, `PIP_NO_CACHE_DIR=1`, instalación no-editable), `Set-StrictMode -Version Latest` en PowerShell y `.dockerignore`. | `Containerfile`, `scripts/deploy_nlp.ps1`, `.dockerignore` | `nlp-ticket-triage --validate-nlp` (`10/10`), `check_compliance` |
| **A06 · Vulnerable & Outdated Components** | `CWE-1104` | Dependencias acotadas en `pyproject.toml`/`requirements.txt`, actualización de `pip`/`setuptools>=77.0.0` en build OCI y suite `pytest -v -W error` (cero advertencias). | `pyproject.toml`, `requirements.txt`, `Containerfile` | `pytest -v -W error` |
| **A07 · Identification & Authentication Failures** | `CWE-345` | Pipeline batch/CLI offline sin servidor de sesiones ni credenciales hardcodeadas; autenticidad del artefacto ML reforzable mediante firma criptográfica `HMAC-SHA256` (`NLP_MODEL_SIGNING_KEY` inyectada por entorno). | `src/nlp_triage/nlp_model.py` (`_compute_hmac_hex`, `load_verified_model`) | `test_model_sha256_integrity_blocks_tampered_joblib_cwe502` |
| **A08 · Software & Data Integrity Failures** | `CWE-502`, `CWE-208`, `CWE-353` | Eliminación total de `pickle`/`joblib.load()`, rechazo explícito de extensiones `.joblib`/`.pkl`, deserialización JSON pura (`SafeJSONNLPClassifier`) con validación de pesos finitos, escritura atómica (`tmp -> os.replace`), verificación `SHA-256` + `HMAC-SHA256` en tiempo constante (`hmac.compare_digest`) y triggers WORM en SQLite WAL. | `src/nlp_triage/nlp_model.py`, `src/nlp_triage/security.py` (`file_sha256`), `src/nlp_triage/pipeline.py` | `test_model_sha256_integrity_blocks_tampered_joblib_cwe502`, `test_honest_evaluation_metrics_zero_auto_routed_and_json_model_parity`, `test_sqlite_wal_audit_is_immutable` |
| **A09 · Security Logging & Monitoring Failures** | `CWE-532`, `CWE-778` | Logging estructurado `ISO-8601 UTC` (`time.gmtime`) sin imprimir textos crudos de tickets ni PII en logs, trazabilidad inmutable de cada corrida en `nlp_pipeline_runs` (SQLite WAL WORM). | `src/nlp_triage/logger.py`, `src/nlp_triage/pipeline.py` | `test_logger_uses_utc_gmtime_and_z_suffix`, `test_sqlite_wal_audit_is_immutable` |
| **A10 · Server-Side Request Forgery (SSRF)** | `CWE-20`, `CWE-918` | Ejecución 100% offline/local sin llamadas HTTP salientes; `MODEL_CLOUD_URI` restringido por `CLOUD_URI_RE` únicamente a esquemas de almacenamiento objeto autorizados (`s3://`, `gs://`, `abfss://`), bloqueando `http://`, `file://` o URLs arbitrarias. | `src/nlp_triage/config.py` (`CLOUD_URI_RE`) | `test_config_bounds_and_cli_rejects_invalid_threshold` |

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

# 2. Entrenamiento, verificación SHA-256/JSON puro e inferencia batch gobernada
nlp-ticket-triage --train-size 600 --infer-size 150 --json-summary

# 3. Predicción interactiva sobre un ticket puntual (con enmascaramiento PII automático)
nlp-ticket-triage --predict "Me cobraron dos veces la factura mensual y necesito reembolso urgente" --json-summary

# 4. Suite de pruebas estricta
pytest -v -W error
```

## Despliegue y carga en la nube (Docker, Podman · AWS · Azure · GCP)

### Contenedor OCI Rootless y Wheel (Docker / Podman)

```powershell
# Compilar wheel autocontenido (empaqueta resources/ticket_event_v1.schema.json)
python -m pip wheel --no-deps --no-build-isolation .

# Con Podman (por defecto) o Docker (-ContainerCli docker)
.\scripts\deploy_nlp.ps1 -Target build -ContainerCli podman
.\scripts\deploy_nlp.ps1 -Target validate -ContainerCli podman
.\scripts\deploy_nlp.ps1 -Target run-triage -ContainerCli podman -TrainSize 600 -InferSize 150
```

### Matriz de equivalencias Multi-Cloud

| Capacidad / Capa | Amazon Web Services (AWS) | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Container Registry & Runtime** | Amazon ECR + Amazon ECS Fargate / AWS Lambda (Container Image) | Azure Container Registry (ACR) + Azure Container Apps Jobs | Artifact Registry + Cloud Run Jobs |
| **Model Registry sin Pickle (`MODEL_CLOUD_URI`)** | Amazon S3 (`s3://<BUCKET>/nlp/models/ticket_classifier.json` + `model_manifest.json`) con SSE-KMS | Azure ADLS Gen2 (`abfss://<CONTAINER>@<STORAGE_ACCOUNT>.dfs.core.windows.net/nlp/models/ticket_classifier.json`) | Google Cloud Storage (`gs://<BUCKET>/nlp/models/ticket_classifier.json` + `model_manifest.json`) |
| **Analytical Serving & Colas HITL** | AWS Glue + Amazon Athena (`triage_predictions.csv`, `manual_review_queue.csv`, `model_evaluation.json`) | Azure Synapse Analytics Serverless SQL (`OPENROWSET` sobre colas CSV/JSON) | BigQuery (`bq load` de `triage_predictions.csv` y `manual_review_queue.csv`) |
| **Signing Key & Secrets (`CWE-502`)** | AWS Secrets Manager (`NLP_MODEL_SIGNING_KEY` para HMAC-SHA256) + IAM Task Role | Azure Key Vault + User-Assigned Managed Identity | Secret Manager + Workload Identity / Service Account |
| **Scheduling / Orquestación MLOps** | Amazon EventBridge Scheduler / AWS Step Functions | Azure Container Apps Cron / Azure Machine Learning Pipelines | Cloud Scheduler / Vertex AI Pipelines |

> **Garantías Cloud-Native:** `Containerfile` ejecuta bajo `USER appuser` (UID `10001`), soporta filesystems raíz de solo lectura usando `MODEL_DIR=/tmp/models`, `EXPORT_DIR=/tmp/exports`, `QUARANTINE_DIR=/tmp/quarantine` y `AUDIT_DB_PATH=/tmp/nlp_triage_audit.db`. `MODEL_CLOUD_URI` valida estrictamente los esquemas `s3://`, `gs://` y `abfss://` (`CLOUD_URI_RE`), registrando el URI junto al digest `SHA-256` y firma `HMAC-SHA256` (`NLP_MODEL_SIGNING_KEY`) en `model_manifest.json`.

### Integración en AWS

1. **Subir imagen OCI a Amazon ECR y crear la clave de firma HMAC (`NLP_MODEL_SIGNING_KEY`) en Secrets Manager:**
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

2. **Ejecutar entrenamiento e inferencia gobernada en Amazon ECS Fargate:**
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

3. **Publicar modelo JSON puro, manifiesto y colas HITL en Amazon S3 y consultar en AWS Glue / Athena:**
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

### Integración en Microsoft Azure

1. **Construir imagen en ACR y almacenar `NLP_MODEL_SIGNING_KEY` en Azure Key Vault:**
```bash
az acr build --registry <ACR_NAME> --image nlp-ticket-triage:latest --file Containerfile .

az keyvault secret set \
  --vault-name <KEY_VAULT_NAME> \
  --name nlp-model-signing-key \
  --value "<HMAC_SIGNING_KEY>"
```

2. **Desplegar y ejecutar un Azure Container Apps Job con firma HMAC inyectada desde Key Vault:**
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

3. **Subir modelo JSON, manifiesto y colas a ADLS Gen2 y analizar la cola HITL en Azure Synapse:**
```bash
az storage fs file upload-batch --account-name <STORAGE_ACCOUNT> --destination <CONTAINER>/nlp/models --source data/models --auth-mode login
az storage fs file upload-batch --account-name <STORAGE_ACCOUNT> --destination <CONTAINER>/nlp/exports --source data/exports --auth-mode login

az synapse sql query \
  --workspace-name <SYNAPSE_WORKSPACE> \
  --sql "SELECT predicted_category, review_reason, COUNT(*) AS pending_hitl FROM OPENROWSET(BULK 'https://<STORAGE_ACCOUNT>.dfs.core.windows.net/<CONTAINER>/nlp/exports/manual_review_queue.csv', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) AS q GROUP BY predicted_category, review_reason;"
```

### Integración en Google Cloud Platform (GCP)

1. **Subir imagen a Artifact Registry y crear el secreto `NLP_MODEL_SIGNING_KEY` en Secret Manager:**
```bash
gcloud artifacts repositories create nlp-triage \
  --repository-format=docker --location=<GCP_REGION> --project=<PROJECT_ID>

gcloud auth configure-docker <GCP_REGION>-docker.pkg.dev
podman build -f Containerfile -t <GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/nlp-triage/nlp-ticket-triage:latest .
podman push <GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/nlp-triage/nlp-ticket-triage:latest

printf "%s" "<HMAC_SIGNING_KEY>" | gcloud secrets create nlp-model-signing-key --data-file=- --project=<PROJECT_ID>
```

2. **Crear y ejecutar Cloud Run Job con `MODEL_CLOUD_URI` apuntando a GCS:**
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

3. **Subir modelo/manifiesto/exports a GCS y cargar predicciones y cola HITL en BigQuery:**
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

## Licencia y Autoría

Desarrollado y mantenido por **Lucho (`@luchoxiii`)** bajo licencia **MIT** dentro de [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering).
