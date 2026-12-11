# Garantías de Entrega, Consistencia, Estado y Re-procesamiento (Plataforma Fintech)

## 1. Semántica de entrega (End-to-End Exactly-Once Efectivo)

| Tramo del flujo | Garantía nativa | Mecanismo de consistencia aplicado |
|---|---|---|
| Productor → Kafka (`fintech.transactions.raw`) | `At-Least-Once` / `enable.idempotence=true` | Particionamiento determinístico por `account_id` (CRC32) preservando orden estricto por cuenta |
| Kafka → Apache Flink (Stateful Engine) | `Exactly-Once` interno | Checkpoints Chandy-Lamport cada 30s en **RocksDB** + estado particionado por `account_id` con TTL |
| Flink → Delta Lake (`delta_ledger/`) | `ACID` + idempotencia | Clave primaria lógica `tx_id` (`ON CONFLICT DO NOTHING` / `Delta MERGE`) + hash de contenido |
| Delta Lake → BigQuery / Redshift (`serving`) | `Exactly-Once` efectivo | Deduplicación estricta por `tx_id` en ledger y `UNIQUE(tx_id)` en tabla de alertas antifraude |
| Mensajes inválidos / fuera de watermark → DLQ | `At-Least-Once` auditable | Publicación al topic `fintech.transactions.dlq` + tabla `dlq_events` + CSV sanitizado `CWE-1236` sin PII |

## 2. Manejo de duplicados, eventos fuera de orden y Watermarks

- **Duplicados:** toda transacción se indexa por `tx_id` (clave de idempotencia generada en origen). Antes de evaluar reglas stateful o actualizar ventanas de velocidad, el procesador verifica si `tx_id` ya existe en el ledger/estado. Si es duplicada, se descarta de las ventanas (evitando falsos positivos de `CARD_VELOCITY_BURST`) y se contabiliza en `duplicates_skipped`.
- **Eventos fuera de orden (Event-Time):** cada partición de Kafka mantiene su propio **Watermark** (`partition_max_ts[partition]`).
  - Si `lag <= allowed_lateness_seconds` (30s por defecto): el evento tardío **se acepta**, se evalúa en su ventana real de `event_ts` y se marca `is_late = 1`.
  - Si `lag > allowed_lateness_seconds`: se descarta del estado caliente y se enruta a **DLQ** con motivo `late_event_beyond_watermark` para auditoría y posible reprocesamiento batch.

## 3. Reglas antifraude en tiempo real

1. **`HIGH_AMOUNT_ANOMALY` (+45 pts):** monto convertido a USD `>= \$5,000` o `>= 5×` el promedio móvil histórico de la cuenta (cuando la cuenta ya tiene ≥ 3 transacciones previas).
2. **`CARD_VELOCITY_BURST` (+40 pts):** `>= 4` transacciones únicas en la misma cuenta dentro de una ventana deslizante de `60s` en event-time.
3. **`IMPOSSIBLE_TRAVEL` (+55 pts):** la misma cuenta opera en dos países distintos con menos de `180s` de diferencia en event-time.
4. **`HIGH_RISK_MCC_SPIKE` (+35 pts):** transacción en categoría de alto riesgo (`crypto_exchange`, `online_gaming`, `wire_transfer`) por un monto `>= \$1,500 USD`.

Umbral de alerta: `risk_score >= 35` (`MEDIUM` 35–49, `HIGH` 50–74, `CRITICAL` ≥ 75).

## 4. Estrategia de re-procesamiento y recuperación ante fallos

- **Recuperación tras caída de worker Flink:** Flink reinicia desde el último checkpoint consistente en RocksDB + offsets de Kafka confirmados.
- **Re-procesamiento tras cambio de reglas antifraude (Backfill/Replay):**
  1. Se leen las transacciones históricas inmutables desde **Delta Lake** (`delta_ledger/transactions_hist`, preservando el `event_ts` original ordenado).
  2. Se reconstruye el estado por `account_id` en memoria/RocksDB desde cero (sin re-ingestar desde Kafka).
  3. Se re-evalúan las nuevas reglas antifraude y se hace `UPSERT` idempotente en `fraud_alerts` (`UNIQUE(tx_id)`), sin duplicar jamás registros del ledger histórico ni alertas existentes.
  4. Comando local verificable: `fintech-platform --reprocess --json-summary`.

## 5. Cumplimiento PCI-DSS y Seguridad OWASP
- **Cero datos financieros reales:** solo cuentas sintéticas (`ACC-SYN-...`) y tokens (`TOK-...`) pseudonimizados con `SHA-256` antes de persistir en Delta Lake y Warehouse.
- **Enmascaramiento en DLQ:** cuentas y tokens se enmascaran (`ACC-***0012`) y sanitizan contra `CWE-1236` antes de escribir CSVs de auditoría.
