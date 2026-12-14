# Gobernanza, Privacidad PII y Triage NLP (`25-nlp-ticket-classification`)

## 1. Arquitectura de Triage Gobernado

```mermaid
flowchart LR
    RAW["Tickets en Español (Email/Chat/Portal)"] --> VAL["Validación de Contrato + Dedup<br/>(ticket_id + content_sha256)"]
    VAL -->|Inválidos| Q["Cuarentena Sanitizada<br/>(PII Masked + CWE-1236)"]
    VAL -->|Válidos| PII["Enmascaramiento PII Pre-Modelo<br/>(Email · Tel · DNI/CUIT · PAN · Secretos)"]
    PII --> ML["TF-IDF (1-2 gramas) + Regresión Logística Calibrada<br/>(joblib + Manifiesto SHA-256 CWE-502)"]
    ML --> GATE{"Confianza >= 0.62 y Margen >= 0.15?"}
    GATE -->|Sí| AUTO["Enrutamiento Automático a Cola + Prioridad"]
    GATE -->|No| HITL["Derivación Manual (Human-in-the-Loop)<br/>manual_review_queue.csv"]
    AUTO --> AUD["Auditoría Inmutable SQLite WAL<br/>(BEFORE UPDATE/DELETE ABORT)"]
    HITL --> AUD
```

## 2. Prevención de Fuga de PII y Data Leakage

- **Enmascaramiento estricto antes del modelo:** ningún correo, teléfono, DNI/CUIT, tarjeta (PAN Luhn) ni token/secreto entra al vocabulario de `TfidfVectorizer` ni al artefacto `ticket_classifier.joblib`.
- **Pseudonimización de clientes:** `customer_email` se transforma con `SHA-256` determinístico (`customer_email_sha256`, acelerado con `portfolio_fast_core` en Rust).
- **Cero *data leakage* en entrenamiento:** la vectorización TF-IDF y la calibración sigmoide se ajustan exclusivamente sobre el split estratificado de entrenamiento dentro de un `sklearn.pipeline.Pipeline`.
- **Integridad de deserialización (OWASP A08 / CWE-502):** antes de invocar `joblib.load()`, el cargador verifica el hash `SHA-256` del archivo contra `model_manifest.json` y rechaza cualquier artefacto manipulado.

## 3. Derivación Manual por Baja Confianza (Human-in-the-Loop)

- Todo ticket cuya probabilidad calibrada máxima sea `< CONFIDENCE_THRESHOLD` (`0.62` por defecto) **o** cuya diferencia entre la 1.ª y 2.ª categoría sea `< MIN_CLASS_MARGIN` (`0.15`) se deriva automáticamente a `manual_review_queue.csv` con `routing_decision = "manual_review"` y `review_reason` explícito.
- Esto maximiza la precisión efectiva de las colas automatizadas y evita enrutar erróneamente tickets ambiguos o multi-tema.
