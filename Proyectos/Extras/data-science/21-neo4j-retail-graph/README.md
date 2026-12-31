# 21. Neo4j Retail Graph Analytics (Cypher + GDS Jaccard, Louvain & PageRank)

> **Idioma / Language:** **Español** | [English](README.en.md)

Proyecto de especialización en **Grafos y Graph Data Science (`projects/extras/data-science/`)** que modela transacciones de retail en un **Property Graph Neo4j 5** con ingesta idempotente (`MERGE`), detección de comunidades **Louvain** sobre afinidad de co-compra (`CO_PURCHASED`), similitud colaborativa de **Jaccard** (`SIMILAR_TO`), centralidad **PageRank** de productos ancla y motor de recomendaciones **Top-N explicables**.

Incluye **motor local determinístico sin costo (`GRAPH_MODE=memory`)** con paridad algorítmica completa, **adaptador productivo Neo4j 5 + GDS (`GRAPH_MODE=neo4j`)** sin fallback silencioso a memoria, validación estricta de divisas **ISO-4217 (`VALID_CURRENCIES`)** y parámetros del generador (`num_customers >= 1`), aceleración opcional en **Rust** (`portfolio_fast_core` / `orjson`), controles **OWASP Top 10 / CWE-943 / CWE-1236 / PII SHA-256** y reproducibilidad en **Docker y Podman**.

---

## Tipo de arquitectura

Arquitectura **Graph Analytics Pipeline Dual-Engine (`memory` / `neo4j`) con Fronteras de Confianza (*Trust Boundaries*), Cuarentena PII-Redactada, Neo4j 5 + GDS 2.x, Cascada Híbrida Top-N Explicable y Auditoría WORM**:

```mermaid
flowchart LR
    subgraph TB1["Trust Boundary 1 · Entrada No Confiable y ETL"]
        GEN["Generador / Feed Retail (data_generator.py)<br/>Valida num_customers >= 1 · total_orders [20..250k]"]
        ETL["Validación y Limpieza (graph_engine.py)<br/>ISO-4217 VALID_CURRENCIES · SAFE_*_RE (CWE-943)<br/>SHA-256 PII · Dedup (order_id, product_id) · Consistencia Cabecera"]
        Q["Cuarentena Deduplicada (CWE-1236)<br/>data/quarantine/retail_graph_quarantine.csv<br/>([REDACTED_EMAIL] · [REDACTED_PAN] · [REDACTED_PHONE] · [REDACTED_SECRET])"]
        GEN --> ETL
        ETL -- "USDX / CWE-943 / qty<=0 / fórmula" --> Q
    end

    subgraph TB2["Trust Boundary 2 · Motor de Grafo y Algoritmos GDS"]
        MEM["InMemoryRetailGraph (GRAPH_MODE=memory)<br/>MERGE · CO_PURCHASED · Bitmask Jaccard<br/>Louvain Q · Weighted PageRank"]
        N4J["Neo4jGraphAdapter (GRAPH_MODE=neo4j)<br/>Bolt/TLS · UNWIND $rows MERGE · $run_token<br/>GDS 2.x (o Fallback Cypher Jaccard)"]
        ETL --> MEM
        ETL -- "Solo modo neo4j (fail-fast)" --> N4J
    end

    subgraph TB3["Trust Boundary 3 · Almacenamiento de Grafo y Auditoría WORM"]
        PG["Neo4j 5.26 Property Graph<br/>:Customer · :Order · :Product · :Category · :Store<br/>:PLACED · :AT_STORE · :CONTAINS · :IN_CATEGORY · :CO_PURCHASED · :SIMILAR_TO"]
        WORM["Bitácora WORM (data/warehouse/graph_audit.db)<br/>graph_pipeline_runs (SQLite WAL)<br/>Triggers BEFORE UPDATE / DELETE -> ABORT"]
        N4J --> PG
        MEM --> WORM
        N4J --> WORM
    end

    subgraph TB4["Trust Boundary 4 · Recomendaciones Top-N, Exports y Cloud"]
        REC["Cascada Híbrida Top-N Explicable<br/>1) collaborative_jaccard -> 2) copurchase_cross_sell<br/>-> 3) pagerank_popular_hub (Cold-Start)"]
        OUT["Exports Sanitizados (CWE-1236) y JSON<br/>recommendations.csv · product_communities.csv<br/>copurchase_pairs.csv · graph_metrics.json"]
        CLD["Despliegue Cloud y OCI Rootless<br/>Neo4j AuraDB (neo4j+s://) · ECS / Cloud Run / ACA<br/>compose.yaml (127.0.0.1) · Containerfile (USER appuser)"]
        MEM --> REC
        PG --> REC
        REC --> OUT
        OUT --> CLD
    end
```

### Mapa de responsabilidades por componente

| Componente / Artefacto | Capa | Responsabilidad técnica exacta |
| :--- | :--- | :--- |
| `src/retail_graph/config.py` | Configuración (CWE-20 / CWE-943) | Dataclass inmutable `RetailGraphConfig` que valida `GRAPH_MODE`, `NEO4J_URI` (`bolt`/`neo4j` + TLS), `NEO4J_DATABASE`, `NEO4J_USER`, rangos de `default_orders_count`, `min_jaccard_similarity`, `top_k_recommendations`, `min_copurchase_support`, `louvain_resolution`, `pagerank_damping` y `max_input_rows`. |
| `src/retail_graph/data_generator.py` | Generador Determinístico | `generate_retail_order_lines()` valida de forma anticipada `num_customers >= 1` (rechazando `bool`/no enteros), `total_orders` en `[20, 250000]` y catálogo no vacío; genera 4 clústeres de afinidad (`coffee_bakery`, `tech_office`, `fitness_nutrition`, `gourmet_wine`) con puentes cross-cluster (12%), duplicados e inyecciones controladas. |
| `src/retail_graph/graph_engine.py` | ETL + Motor Grafo Local | `validate_and_clean_order_lines()` aplica lista blanca ISO-4217 completa `VALID_CURRENCIES` (`USD`, `EUR`, `GBP`, `ARS`, `MXN`, `BRL`, `CLP`, `COP` — rechaza `"USDX"` sin truncamiento), regex `SAFE_*_RE`, bloqueo de prefijos de fórmula, consistencia de cabecera por `order_id` y deduplicación; `InMemoryRetailGraph` implementa `MERGE`, `CO_PURCHASED` (soporte/confianza/lift), Jaccard por bitmask `bit_count()`, Louvain con modularidad $Q$, PageRank ponderado y cascada híbrida Top-N. |
| `src/retail_graph/neo4j_adapter.py` | Adaptador Neo4j 5 + GDS | `Neo4jGraphAdapter` gestiona el driver Bolt/TLS con *fail-fast* si falta el paquete `neo4j`, credenciales o conectividad; carga lotes de hasta `500` filas (`UNWIND $rows MERGE` dentro de `execute_write()`), reconstruye `CO_PURCHASED` en dos fases con `$run_token`, ejecuta GDS 2.x (con fallback Cypher puro de Jaccard si GDS no está cargado) y consulta recomendaciones reales en 3 etapas. |
| `src/retail_graph/pipeline.py` | Orquestador & CLI | Entrypoint `retail-graph`, ejecuta ETL -> cuarentena -> grafo (`memory`/`neo4j`) -> CSVs sanitizados (`recommendations.csv`, `product_communities.csv`, `copurchase_pairs.csv`) -> `graph_metrics.json` -> registro inmutable WORM en `graph_audit.db` y soporte `--validate-graph` / `--json-summary`. |
| `src/retail_graph/security.py` | Controles OWASP & PII | `hash_pii_email()` (SHA-256 con aceleración Rust `portfolio_fast_core` opcional), `redact_pii_for_quarantine()` (emails, teléfonos, PANs Luhn y tokens secretos), `sanitize_csv_value()` / `sanitize_csv_values_batch()` (CWE-1236 preservando negativos puros), `validate_cypher_identifier()` (CWE-943), `safe_subpath()` (CWE-22) y `rust_acceleration_status()`. |
| `src/retail_graph/validator.py` | Auditoría Estática | `validate_graph_artifacts()` ejecuta 10 controles sobre `cypher/*.cypher`, `compose.yaml` (OWASP A05), `Containerfile` (`USER appuser`), `scripts/*.ps1` (`ValidatePattern`), `docs/GRAPH_DATA_MODEL.md`, AST Python y ausencia de secretos/emails reales. |
| `src/retail_graph/logger.py` | Observabilidad | Logging estructurado `ISO-8601 UTC` (`time.gmtime`) con nivel configurable vía `LOG_LEVEL`. |
| `cypher/01_constraints_and_indexes.cypher` | Esquema Neo4j 5 | Constraints `UNIQUE` sobre `Customer`, `Order`, `Product`, `Category`, `Store` e índices en `order_ts`, `louvain_community` y `segment` (empaquetados también en `src/retail_graph/resources/`). |
| `cypher/02_load_retail_graph.cypher` | Ingesta Cypher | Carga parametrizada `UNWIND $rows AS row MERGE` (cero concatenación) y reconstrucción de `CO_PURCHASED` con `$min_support` y poda segura por `$run_token`. |
| `cypher/03_gds_similarity_louvain.cypher` | Neo4j GDS 2.x | Proyecciones modernas `gds.graph.project()`, `gds.nodeSimilarity.write` (Jaccard), `gds.louvain.write`, `gds.pageRank.write` y limpieza de relaciones `SIMILAR_TO` obsoletas. |
| `cypher/04_recommendations_and_bi.cypher` | Serving & BI Cypher | 3 consultas parametrizadas de la cascada híbrida (`$customer_id`, `$top_k`, `$exclude_product_ids`, `$remaining_k`) más analítica de comunidades y cross-sell. |
| `compose.yaml`, `Containerfile`, `scripts/deploy_graph.ps1` | Runtime & Ops | Neo4j `5.26.0-community` + APOC/GDS en `127.0.0.1` (`cap_drop: ALL`, `no-new-privileges:true`, `${NEO4J_AUTH:?}`); contenedor Python OCI rootless (`USER appuser`); script PowerShell con `[ValidatePattern]` anti-CWE-78. |

### Registros de Decisión Arquitectónica (ADRs) y Trade-offs

| ADR | Decisión adoptada | Alternativa rechazada | Justificación y trade-offs |
| :--- | :--- | :--- | :--- |
| **ADR-01 · Motor Dual (`memory` / `neo4j`) sin Fallback Silencioso** | Mantener paridad algorítmica completa en `InMemoryRetailGraph` para desarrollo/CI sin costo y exigir *fail-fast* (`RuntimeError`) cuando `GRAPH_MODE=neo4j` carece de driver, credenciales o conectividad; dentro de Neo4j, activar fallback Cypher puro solo si el plugin GDS no está instalado. | Simular silenciosamente el modo `neo4j` en memoria cuando falla Bolt o exigir un cluster Neo4j vivo para ejecutar pruebas unitarias. | Impide falsos éxitos en despliegues productivos mal configurados, mientras habilita pruebas locales rápidas y reproducibles; en fallback Cypher puro (sin GDS), Louvain/PageRank reportan `community_count=0`/`modularity=0.0`. |
| **ADR-02 · Lista Blanca Completa ISO-4217 (`VALID_CURRENCIES`) y Validación Anticipada** | Validar divisas contra `VALID_CURRENCIES` (`USD`, `EUR`, `GBP`, `ARS`, `MXN`, `BRL`, `CLP`, `COP`) enviando valores como `"USDX"` a cuarentena sin truncarlos a 3 letras, y validar `num_customers >= 1` y rangos de `total_orders` antes de generar datos. | Truncar `currency[:3]` silenciosamente (convirtiendo `"USDX"` en `"USD"`) o fallar más tarde con `ValueError`/`ZeroDivisionError` interno durante el muestreo. | Preserva integridad financiera y contratos de dominio desde el borde de entrada; requiere ampliar `VALID_CURRENCIES` explícitamente si se incorporan nuevas monedas. |
| **ADR-03 · Cascada Híbrida de 3 Etapas Explicables (100% Cobertura)** | Recomendar secuencialmente mediante (1) `collaborative_jaccard` normalizado, (2) `copurchase_cross_sell` desde la canasta propia y (3) `pagerank_popular_hub` para clientes sin historial (*cold-start*), excluyendo siempre productos ya comprados. | Usar únicamente filtrado colaborativo Jaccard puro (que devuelve lista vacía ante clientes nuevos o sin vecinos). | Garantiza cobertura Top-K para todos los clientes y trazabilidad de negocio mediante `recommendation_reason`; los scores de cada etapa siguen escalas distintas (normalizado por pares vs peso de co-compra vs centralidad PageRank). |
| **ADR-04 · Carga Parametrizada `UNWIND MERGE` + Poda con `$run_token` + Auditoría WORM** | Agrupar escrituras en lotes de 500 dentro de `execute_write()`, etiquetar `CO_PURCHASED` y `SIMILAR_TO` con un UUID `$run_token` antes de podar aristas antiguas y registrar cada corrida en `graph_pipeline_runs` protegida con triggers `BEFORE UPDATE/DELETE -> ABORT`. | Borrar todo el grafo antes de recargar o concatenar strings en Cypher y guardar métricas en una tabla mutable. | Elimina ventanas de grafo vacío, previene CWE-943 (Cypher Injection) y protege el historial de ejecuciones ante alteraciones. |

---

## Salidas del Pipeline y Posibles Escenarios

### 1. Catálogo de artefactos generados

| Artefacto / Recurso | Ruta / Objeto | Formato | Columnas / Propiedades clave | Propósito |
| :--- | :--- | :--- | :--- | :--- |
| **Recomendaciones Top-N** | `data/exports/recommendations.csv` | CSV UTF-8 (CWE-1236) | `customer_id`, `product_id`, `product_name`, `category`, `recommendation_score`, `supporting_peers`, `community_id`, `pagerank_score`, `recommendation_reason` | Recomendaciones explicables Top-K para todos los clientes del grafo. |
| **Comunidades y PageRank** | `data/exports/product_communities.csv` | CSV UTF-8 (CWE-1236) | `product_id`, `product_name`, `category`, `unit_price_usd`, `louvain_community`, `pagerank_score` | Clasificación Louvain y centralidad de productos ancla ordenada por comunidad y score. |
| **Pares de Co-Compra** | `data/exports/copurchase_pairs.csv` | CSV UTF-8 (CWE-1236) | `product_a`, `product_b`, `weight`, `support_pct`, `confidence_a_to_b`, `lift` | Reglas de afinidad de canasta (`weight >= min_copurchase_support`). |
| **Resumen JSON Persistido** | `data/exports/graph_metrics.json` | JSON UTF-8 | Estructura completa de `GraphPipelineReport` | Artefacto autocontenido de métricas, top PageRank y muestra de recomendaciones. |
| **Cuarentena Deduplicada** | `data/quarantine/retail_graph_quarantine.csv` | CSV UTF-8 (CWE-1236) | `order_id`, `error_reason`, `redacted_payload` | Filas rechazadas con PII/PAN/teléfonos/secretos redactados (se elimina el archivo si `quarantined_rows == 0`). |
| **Auditoría WORM SQLite** | `data/warehouse/graph_audit.db` -> `graph_pipeline_runs` | SQLite 3 (WAL + WORM) | `run_id`, `started_utc`, `graph_mode`, `raw_rows`, `valid_lines`, `duplicates_skipped`, `quarantined_rows`, `customers_count`, `orders_count`, `products_count`, `copurchase_edges`, `similarity_edges`, `communities_count`, `modularity_q`, `recommendations_exported`, `elapsed_ms` | Registro inmutable *append-only* protegido por triggers `trg_graph_pipeline_runs_immutable_update` y `trg_graph_pipeline_runs_immutable_delete`. |
| **Neo4j 5 Property Graph** *(en `--mode neo4j`)* | Base `NEO4J_DATABASE` (por defecto `neo4j`) | Neo4j 5.26 + GDS 2.x | Nodos `:Customer`, `:Order`, `:Product`, `:Category`, `:Store`; relaciones `:PLACED`, `:AT_STORE`, `:IN_CATEGORY`, `:CONTAINS`, `:CO_PURCHASED`, `:SIMILAR_TO`; propiedades `louvain_community`, `pagerank_score` | Grafo transaccional y analítico consultable vía Bolt/Browser con constraints `UNIQUE` e índices. |

### 2. Estructura real de `--json-summary`

Salida real de `retail-graph --orders 1200 --recommend CUST-0001 --top-k 5 --json-summary` (`GraphPipelineReport`, idéntica a `data/exports/graph_metrics.json`):

```json
{
  "run_id": "1a0567ec-6537-4b21-bb33-b5a5a55e09bf",
  "graph_mode": "memory",
  "raw_rows": 3410,
  "valid_lines": 3346,
  "duplicates_skipped": 37,
  "quarantined_rows": 27,
  "graph_counts": {
    "customers": 120,
    "orders": 1200,
    "products": 24,
    "categories": 12,
    "stores": 4,
    "contains_edges": 3346,
    "copurchase_edges": 120,
    "similarity_edges": 600
  },
  "communities_count": 4,
  "modularity_q": 0.705,
  "top_pagerank_products": [
    {
      "product_id": "PRD-401",
      "product_name": "Malbec Reserva Mendoza",
      "category": "Wine",
      "community_id": 3,
      "pagerank_score": 0.0451
    },
    {
      "product_id": "PRD-105",
      "product_name": "Paper V60 Filters 100pk",
      "category": "Coffee",
      "community_id": 0,
      "pagerank_score": 0.0451
    }
  ],
  "recommendations_exported": 600,
  "sample_recommendations": [
    {
      "customer_id": "CUST-0001",
      "product_id": "PRD-103",
      "product_name": "Artisan Butter Croissant",
      "category": "Bakery",
      "recommendation_score": 1.0,
      "supporting_peers": 10,
      "community_id": 0,
      "pagerank_score": 0.0416,
      "recommendation_reason": "collaborative_jaccard"
    },
    {
      "customer_id": "CUST-0001",
      "product_id": "PRD-203",
      "product_name": "USB-C 8-in-1 Docking Hub",
      "category": "Accessories",
      "recommendation_score": 0.8667,
      "supporting_peers": 3,
      "community_id": 1,
      "pagerank_score": 0.0418,
      "recommendation_reason": "copurchase_cross_sell"
    }
  ],
  "elapsed_ms": 389.07,
  "rust_acceleration": {
    "orjson": true,
    "portfolio_fast_core": true
  }
}
```

> Con `--validate-graph --json-summary`, el payload emitido corresponde a `GraphValidationReport`: `{"passed": true, "checks_passed": [...], "errors": []}`.

| Campo / KPI | Interpretación operativa |
| :--- | :--- |
| `raw_rows` / `valid_lines` / `duplicates_skipped` / `quarantined_rows` | Balance exacto de ingesta: `raw_rows == valid_lines + duplicates_skipped + quarantined_rows`. |
| `graph_counts` | Cardinalidad verificada de nodos (`customers`, `orders`, `products`, `categories`, `stores`) y aristas (`contains_edges`, `copurchase_edges`, `similarity_edges`). |
| `communities_count` y `modularity_q` | Cantidad de comunidades Louvain y calidad de partición $Q \in [-0.5, 1.0]$ (valores $> 0.4$ reflejan clústeres de afinidad bien definidos; `~0.705` en el dataset sintético). |
| `sample_recommendations[].recommendation_reason` | Origen auditable de cada ítem: `collaborative_jaccard`, `copurchase_cross_sell` o `pagerank_popular_hub`. |
| `rust_acceleration` | Informa si `orjson` y `portfolio_fast_core` (Rust) están activos en el entorno actual. |

### 3. Posibles escenarios, estados y códigos de salida

| Escenario | Disparador / Condición | Estado / Resultado observable | Código de salida / Excepción |
| :--- | :--- | :--- | :--- |
| **Ejecución normal en modo `memory`** | `retail-graph --orders 1200 --recommend CUST-0001 --top-k 5 --json-summary`. | Construye grafo local determinístico (4 comunidades, `Q ~ 0.705`), exporta 3 CSVs + `graph_metrics.json`, cuarentena redactada y registro WORM en `graph_audit.db`. | `exit 0` |
| **Re-ejecución idempotente (`MERGE`)** | Volver a ingerir las mismas líneas en `InMemoryRetailGraph` o Neo4j 5. | `MERGE` y deduplicación por `(order_id, product_id)` mantienen conteos idénticos de nodos/aristas; nuevas corridas agregan filas nuevas en `graph_pipeline_runs` con distinto `run_id`. | `exit 0` |
| **Ejecución contra Neo4j 5 + GDS (`--mode neo4j`)** | Neo4j 5.26 accesible vía Bolt/TLS con credenciales válidas y plugin GDS activo. | Aplica constraints, carga en lotes de 500 (`execute_write`), ejecuta `gds.nodeSimilarity`/`louvain`/`pageRank` (`engine="neo4j_gds"`) y consulta recomendaciones reales desde Neo4j. | `exit 0` |
| **Neo4j 5 sin plugin GDS (fallback Cypher puro)** | Instancia Neo4j/AuraDB válida pero sin procedimientos `gds.*` habilitados. | `Neo4jGraphAdapter.run_gds_algorithms()` registra warning y ejecuta fallback Cypher puro para `SIMILAR_TO` con poda por `$run_token` (`engine="neo4j_cypher_fallback"`), manteniendo recomendaciones híbridas funcionales. | `exit 0` |
| **Validación estática (`--validate-graph`)** | Auditoría de 10 controles (Cypher, GDS, Compose A05, Containerfile, PS1, docs, AST y cero secretos/PII). | `passed = true` con los 10 checks; si falla alguno, registra errores con `logger.error`. | `exit 0` si `passed`, `exit 1` si falla |
| **Cuarentena por divisa inválida (`"USDX"`), inyección o fórmulas** | Fila con `currency="USDX"` (fuera de `VALID_CURRENCIES`), `quantity <= 0`, `customer_id` malicioso (CWE-943), prefijo `=CMD` / `+SUM` (CWE-1236), `order_ts` inválido o cabecera inconsistente para un mismo `order_id`. | Fila rechazada y deduplicada en `retail_graph_quarantine.csv` con `redacted_payload` (`[REDACTED_EMAIL]`, `[REDACTED_PAN]`, `[REDACTED_PHONE]`, `[REDACTED_SECRET]`). Si no hay rechazos, el archivo de cuarentena se limpia/elimina. | `exit 0` (`quarantined_rows >= 1`) |
| **Cobertura *cold-start* vs cliente recurrente** | `--recommend CUST-9999` (cliente sin historial en el grafo) o cliente con pocos vecinos Jaccard. | La cascada completa huecos automáticamente con `copurchase_cross_sell` y `pagerank_popular_hub`, devolviendo siempre `top_k` ítems sin productos ya comprados. | `exit 0` |
| **Parámetros inválidos en generador o CLI** | `num_customers < 1` o `bool`, `total_orders` fuera de `[20, 250000]`, `top_k` fuera de `[1, 50]`, `len(raw_rows) > max_input_rows`, o `--recommend` con caracteres inseguros (CWE-943). | `main()` captura `ValueError`, registra error estructurado y detiene la corrida sin escribir salidas corruptas. | `exit 1` (`ValueError`) |
| **Fallo *fail-fast* en `--mode neo4j`** | Falta `pip install -e .[neo4j]`, faltan `NEO4J_USER`/`NEO4J_PASSWORD`, o fallo de conectividad/autenticación Bolt. | Aborta explícitamente sin fallback silencioso a memoria (`RuntimeError`). | `exit 1` (`RuntimeError`) |
| **Path Traversal (CWE-22) o alteración WORM** | Ruta maliciosa en `safe_subpath()` o `UPDATE`/`DELETE` sobre `graph_pipeline_runs`. | Rechazado por validación estricta o triggers SQLite WORM (`ABORT`). | `exit 1` (`ValueError` / `sqlite3.IntegrityError`) |
| **Flags CLI inválidos** | Argumento desconocido o `--mode` fuera de `{memory, neo4j}`. | Mensaje de uso emitido por `argparse` en `stderr`. | `exit 2` |

### 4. Separación de streams (`stdout` vs `stderr`)

- **`stdout`:** En la implementación actual (`src/retail_graph/logger.py`), `get_logger()` adjunta `logging.StreamHandler(sys.stdout)` para emitir logs estructurados `ISO-8601 UTC` junto con la salida de `--json-summary` (y `logger.error(...)` cuando `main()` captura excepciones y devuelve `exit 1`).
- **`stderr`:** Recibe los errores de parseo de CLI emitidos por `argparse` (`exit 2`).
- **Consumo automatizado de JSON limpio:** Para automatización estricta o tuberías `jq`, se recomienda leer el archivo autocontenido **`data/exports/graph_metrics.json`** (siempre JSON puro), o ejecutar el CLI con `LOG_LEVEL=CRITICAL` cuando se parsee `--json-summary` directamente desde `stdout`.

---

## Gobernanza de Datos y Cumplimiento (Compliance)

### Controles de privacidad, auditabilidad y reproducibilidad

- **GDPR (Art. 5, 25 y 32 — Pseudonimización y Minimización):** Cada `customer_email` se transforma en `email_sha256` (SHA-256 normalizado en minúsculas, acelerado opcionalmente en Rust) antes de ingresar a `InMemoryRetailGraph` o a nodos `:Customer` de Neo4j; ningún CSV de exportación ni la cuarentena conserva correos en texto plano (`[REDACTED_EMAIL]`).
- **Prevención de fuga en cuarentena:** `redact_pii_for_quarantine()` enmascara correos, teléfonos (`[REDACTED_PHONE]`), tarjetas válidas por algoritmo de Luhn (`[REDACTED_PAN]`) y tokens/claves (`[REDACTED_SECRET]`) truncando el payload a 400 caracteres antes de escribir `retail_graph_quarantine.csv`.
- **Auditoría inmutable (WORM):** `data/warehouse/graph_audit.db` ejecuta en modo WAL con `PRAGMA wal_checkpoint(TRUNCATE)` al finalizar y protege `graph_pipeline_runs` mediante triggers `BEFORE UPDATE` y `BEFORE DELETE -> RAISE(ABORT)`.
- **Mínimo privilegio en Neo4j y contenedores:** Credenciales inyectadas exclusivamente por variables de entorno (`NEO4J_AUTH`, `NEO4J_USER`, `NEO4J_PASSWORD`), procedimientos Neo4j restringidos a `gds.*,apoc.*`, puertos locales ligados a `127.0.0.1` y ejecución OCI bajo `USER appuser` (UID `10001`).

---

## Seguridad OWASP Top 10 (2021) y Matriz CWE

| Categoría OWASP (2021) | CWE(s) | Controles implementados en código, Cypher, contenedor e IaC | Verificación automatizada |
| :--- | :--- | :--- | :--- |
| **A01 · Broken Access Control** | `CWE-22`, `CWE-284` | `safe_subpath()` impide Path Traversal (`..`) en exportaciones y cuarentena; `Containerfile` ejecuta sin privilegios (`USER appuser`); `compose.yaml` expone Neo4j solo en `127.0.0.1` y limita procedimientos mediante `NEO4J_dbms_security_procedures_allowlist: "gds.*,apoc.*"`. | `test_cwe943_cypher_injection_and_cwe22_path_traversal_guards`, `validate_graph_artifacts()` |
| **A02 · Cryptographic Failures** | `CWE-327`, `CWE-319`, `CWE-798` | Pseudonimización `hash_pii_email()` (SHA-256), redacción Luhn/PII/secretos en `redact_pii_for_quarantine()`, soporte TLS (`neo4j+s://`, `bolt+s://`) en `NEO4J_URI_RE` y escaneo estático `HARDCODED_SECRET_RE` + `REAL_EMAIL_RE`. | `test_pii_hashed_and_never_leaked_in_exports_or_quarantine`, `test_governance_anti_leakage_formula_prefix_cli_validation_and_immutable_audit`, `validate_graph_artifacts()` |
| **A03 · Injection** | `CWE-943`, `CWE-1236`, `CWE-78`, `CWE-20` | Consultas Cypher 100% parametrizadas (`UNWIND $rows`, `$customer_id`, `$top_k`, `$min_support`, `$run_token`), `validate_cypher_identifier()`, regex `SAFE_*_RE` + `VALID_CURRENCIES`, `sanitize_csv_value()` (preservando negativos puros), y `[ValidatePattern]` en `scripts/deploy_graph.ps1`. | `test_cwe943_cypher_injection_and_cwe22_path_traversal_guards`, `test_cwe1236_csv_formula_sanitization`, `test_governance_anti_leakage_formula_prefix_cli_validation_and_immutable_audit` |
| **A04 · Insecure Design** | `CWE-400`, `CWE-755` | Cota `max_input_rows` (`[100, 1_000_000]`), validación anticipada `num_customers >= 1` y `total_orders [20, 250_000]`, *fail-fast* en `GRAPH_MODE=neo4j` sin fallback silencioso y verificación de consistencia de cabecera por `order_id`. | `test_config_validation_fail_fast_neo4j_and_utc_logger`, pruebas de dominio en `tests/test_retail_graph.py` |
| **A05 · Security Misconfiguration** | `CWE-16`, `CWE-250` | `compose.yaml` endurecido (`cap_drop: ALL`, `cap_add` mínimo de inicio para drop a UID 7474, `no-new-privileges:true`, puertos `127.0.0.1`, `${NEO4J_AUTH:?}`) y `Containerfile` rootless FQDN (`docker.io/library/python:`). | `validate_graph_artifacts()` (`compose_neo4j5_gds_hardened_owasp_a05`, `containerfile_rootless_appuser`) |
| **A06 · Vulnerable & Outdated Components** | `CWE-1104` | Imagen fijada `docker.io/library/neo4j:5.26.0-community` (sin `:latest`), proyección moderna `gds.graph.project()` (prohibido `gds.graph.project.cypher` deprecado) y ejecución `pytest -v -W error`. | `validate_graph_artifacts()` (`cypher_gds_jaccard_louvain_pagerank_present`), `pytest -v -W error` |
| **A07 · Identification & Authentication Failures** | `CWE-287`, `CWE-798` | `Neo4jGraphAdapter` exige `NEO4J_USER` y `NEO4J_PASSWORD` desde entorno y verifica conectividad antes de operar; cero credenciales en Git ni en la imagen. | `test_config_validation_fail_fast_neo4j_and_utc_logger`, `validate_graph_artifacts()` (`zero_hardcoded_secrets_and_pii_clean`) |
| **A08 · Software & Data Integrity Failures** | `CWE-345` | Carga idempotente `MERGE`, poda controlada por `$run_token` en dos fases (sin borrado global previo) y triggers SQLite WORM en `graph_pipeline_runs`. | `test_governance_anti_leakage_formula_prefix_cli_validation_and_immutable_audit`, pruebas de idempotencia en `tests/test_retail_graph.py` |
| **A09 · Security Logging & Monitoring Failures** | `CWE-532`, `CWE-778` | Logs estructurados UTC (`time.gmtime`, `%Y-%m-%dT%H:%M:%SZ`) sin exposición de correos ni contraseñas, cuarentena redactada y trazabilidad persistida en `graph_pipeline_runs`. | `test_config_validation_fail_fast_neo4j_and_utc_logger`, `test_pii_hashed_and_never_leaked_in_exports_or_quarantine` |

---

## Ejecución local reproducible

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,rust]"

# 1. Auditar Cypher, GDS, Compose Neo4j 5, Containerfile y OWASP (10 controles)
retail-graph --validate-graph

# 2. Ejecutar pipeline completo de 1,200 órdenes (Jaccard + Louvain + PageRank + Top-N)
retail-graph --orders 1200 --recommend CUST-0001 --top-k 5 --json-summary

# 3. Ejecutar suite de pruebas funcionales, algorítmicas y de seguridad
pytest -v -W error
```

---

## Ejecución con Neo4j 5 real (Docker / Podman)

```powershell
# 1. Definir contraseña fuerte en entorno (nunca en Git) y levantar Neo4j 5 + APOC + GDS
$env:NEO4J_AUTH = "neo4j/TuClaveSegura123!"
.\scripts\deploy_graph.ps1 -Target local-compose -ContainerCli podman

# 2. Instalar driver Neo4j y ejecutar contra Bolt 127.0.0.1:7687
pip install -e ".[neo4j]"
$env:NEO4J_PASSWORD = "TuClaveSegura123!"
retail-graph --mode neo4j --orders 1200 --recommend CUST-0001 --json-summary
```

### Contenedor OCI rootless y compilación Wheel (Docker o Podman)
```bash
# Compilar wheel autocontenido (incluye scripts cypher/ vía importlib.resources)
python -m pip wheel --no-deps --no-build-isolation .

# Construir y auditar imagen OCI rootless (instalación compilada no-editable)
podman build -f Containerfile -t retail-graph:latest .
podman run --rm retail-graph:latest --validate-graph
```

---

## Integración y Aceleración con Rust

Este proyecto integra el acelerador nativo compartido [`portfolio_fast_core`](../../../../rust_core/README.md) (crate Rust `cdylib` + wrapper `ctypes` C-ABI sin dependencias externas) y declara el extra opcional **`orjson`** (`pip install -e ".[rust]"`):

- **Módulos y primitivas aceleradas en `src/retail_graph/`:**
  - `src/retail_graph/security.py`: importa `hash_pii_email_rs`, `sanitize_csv_value_rs` y `sanitize_csv_batch` desde `portfolio_fast_core` (expuestos mediante `hash_pii_email`, `sanitize_csv_value` y `sanitize_csv_values_batch`), consumidos por `src/retail_graph/graph_engine.py` (pseudonimización SHA-256 `email_sha256` por cliente) y `src/retail_graph/pipeline.py` (sanitización OWASP `CWE-1236` en lote para `recommendations.csv`, `product_communities.csv`, `copurchase_pairs.csv` y cuarentena).
  - `src/retail_graph/security.py` (`rust_acceleration_status()`): detecta además la disponibilidad de **`orjson`** (instalable vía `pip install -e ".[rust]"`) y reporta ambos aceleradores (`{"orjson": bool, "portfolio_fast_core": bool}`).
- **Compilación e instalación de `rust_core` (opcional):**
  ```powershell
  # Windows (PowerShell 5.1+, desde la raíz de este proyecto)
  Push-Location ..\..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Contenedores (desde la raíz de este proyecto)
  (cd ../../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../../rust_core
  ```
  *(En macOS copiar `libportfolio_fast_core.dylib`. Para incluir el extra `orjson`, ejecutar `pip install -e ".[rust]"`.)*
- **Fallback automático a Python puro y verificación en runtime:** Si el binario nativo o `orjson` no están presentes (p. ej. contenedores rootless o CI sin toolchain Rust), el código revierte automáticamente a Python puro (`hashlib` + sanitización `CWE-1236`) sin requerir compilación externa. El estado activo se reporta automáticamente en `--json-summary` (`rust_acceleration` y `data/exports/graph_metrics.json`) y mediante:
  ```powershell
  python -c "from retail_graph.security import rust_acceleration_status; print(rust_acceleration_status())"
  retail-graph --orders 1200 --recommend CUST-0001 --top-k 5 --json-summary
  ```

---

## Despliegue y carga en la nube (Neo4j AuraDB · AWS · Azure · GCP)

El pipeline `retail-graph` soporta despliegue OCI *rootless* (`Containerfile`, `USER appuser`, UID `10001`, con `cypher/*.cypher` empaquetados en el wheel vía `importlib.resources`) conectado a **Neo4j AuraDB** (alojado en AWS, Azure o GCP mediante **PrivateLink / Private Service Connect / VPC Peering**) y sincronización de artefactos (`recommendations.csv`, `product_communities.csv`, `copurchase_pairs.csv`, `graph_metrics.json`, `retail_graph_quarantine.csv` y respaldo de `graph_audit.db`) hacia el data lake analítico corporativo.

### Matriz de equivalencias Multi-Cloud

| Capacidad / Capa | Amazon Web Services (AWS) | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Container Registry & Runtime** | Amazon ECR + Amazon ECS Fargate (Scheduled Task) | Azure Container Registry (ACR) + Azure Container Apps Jobs | Artifact Registry + Cloud Run Jobs |
| **Grafo Gestionado & Conectividad Privada** | Neo4j AuraDB on AWS (`neo4j+s://<AURADB_ID>.databases.neo4j.io`) + AWS PrivateLink | Neo4j AuraDB on Azure (`neo4j+s://<AURADB_ID>.databases.neo4j.io`) + Azure Private Link | Neo4j AuraDB on GCP (`neo4j+s://<AURADB_ID>.databases.neo4j.io`) + Private Service Connect |
| **Object Storage (CSV / JSON / Audit)** | Amazon S3 (`s3://<BUCKET>/retail-graph/`) con SSE-KMS | Azure Data Lake Storage Gen2 (`abfss://<CONTAINER>@<STORAGE_ACCOUNT>.dfs.core.windows.net/retail-graph/`) | Google Cloud Storage (`gs://<BUCKET>/retail-graph/`) con CMEK |
| **Analytical Serving / BI** | AWS Glue Data Catalog + Amazon Athena (consultas sobre `recommendations.csv` / `copurchase_pairs.csv`) | Azure Synapse Analytics Serverless SQL (`OPENROWSET` sobre ADLS Gen2) | BigQuery (`bq load` de `recommendations.csv`, `product_communities.csv` y `copurchase_pairs.csv`) |
| **Secrets & IAM Auth** | AWS Secrets Manager (`NEO4J_PASSWORD`, `NEO4J_URI`) + IAM Task Execution Role | Azure Key Vault + User-Assigned Managed Identity | Secret Manager + Workload Identity / Service Account |
| **Orquestación / Scheduling** | Amazon EventBridge Scheduler / AWS Step Functions | Azure Container Apps Cron Trigger / Azure Data Factory | Cloud Scheduler / Cloud Workflows |

> **Notas operativas Neo4j AuraDB:** `Neo4jGraphAdapter` se conecta por TLS (`neo4j+s://`) con `max_connection_lifetime=300s`, `liveness_check_timeout=60s` y transacciones gestionadas `execute_write()`. Si la instancia AuraDB no cuenta con AuraDS/GDS habilitado, activa automáticamente el fallback Cypher puro de Jaccard manteniendo el serving Top-N operativo. Para contenedores con filesystem raíz de solo lectura, configurar `EXPORT_DIR=/tmp/exports`, `QUARANTINE_DIR=/tmp/quarantine` y `AUDIT_DB_PATH=/tmp/graph_audit.db`.

### Integración en AWS

1. **Publicar imagen OCI en Amazon ECR y almacenar credenciales de Neo4j AuraDB en Secrets Manager:**
```bash
aws ecr create-repository --repository-name retail-graph --region <AWS_REGION>
aws ecr get-login-password --region <AWS_REGION> | podman login --username AWS --password-stdin <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com

podman build -f Containerfile -t <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com/retail-graph:latest .
podman push <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com/retail-graph:latest

aws secretsmanager create-secret \
  --name retail-graph/auradb-password \
  --secret-string "<AURADB_PASSWORD>" \
  --region <AWS_REGION>
```

2. **Ejecutar tarea en Amazon ECS Fargate (conectada a AuraDB vía AWS PrivateLink) con secretos inyectados:**
```bash
aws ecs run-task \
  --cluster <ECS_CLUSTER> \
  --launch-type FARGATE \
  --task-definition retail-graph-job:1 \
  --network-configuration "awsvpcConfiguration={subnets=[<PRIVATE_SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
  --overrides '{
    "containerOverrides": [{
      "name": "retail-graph",
      "command": ["--mode", "neo4j", "--orders", "1200", "--recommend", "CUST-0001", "--top-k", "5", "--json-summary"],
      "environment": [
        {"name": "GRAPH_MODE", "value": "neo4j"},
        {"name": "NEO4J_URI", "value": "neo4j+s://<AURADB_ID>.databases.neo4j.io"},
        {"name": "NEO4J_DATABASE", "value": "neo4j"},
        {"name": "NEO4J_USER", "value": "neo4j"},
        {"name": "EXPORT_DIR", "value": "/tmp/exports"},
        {"name": "QUARANTINE_DIR", "value": "/tmp/quarantine"},
        {"name": "AUDIT_DB_PATH", "value": "/tmp/graph_audit.db"}
      ]
    }]
  }'
```

3. **Sincronizar artefactos exportados a Amazon S3 y catalogarlos en AWS Glue / Athena:**
```bash
aws s3 cp data/exports/recommendations.csv s3://<BUCKET>/retail-graph/exports/recommendations/recommendations.csv --sse aws:kms
aws s3 cp data/exports/product_communities.csv s3://<BUCKET>/retail-graph/exports/communities/product_communities.csv --sse aws:kms
aws s3 cp data/exports/copurchase_pairs.csv s3://<BUCKET>/retail-graph/exports/copurchase/copurchase_pairs.csv --sse aws:kms
aws s3 cp data/exports/graph_metrics.json s3://<BUCKET>/retail-graph/metrics/graph_metrics.json --sse aws:kms
aws s3 cp data/warehouse/graph_audit.db s3://<BUCKET>/retail-graph/audit/graph_audit.db --sse aws:kms

aws glue start-crawler --name retail-graph-exports-crawler --region <AWS_REGION>
aws athena start-query-execution \
  --query-string "SELECT customer_id, product_id, recommendation_score, recommendation_reason FROM retail_graph_db.recommendations ORDER BY recommendation_score DESC LIMIT 20;" \
  --result-configuration "OutputLocation=s3://<BUCKET>/athena-results/"
```

### Integración en Microsoft Azure

1. **Construir imagen en Azure Container Registry (ACR) y resguardar la clave de AuraDB en Azure Key Vault:**
```bash
az acr build --registry <ACR_NAME> --image retail-graph:latest --file Containerfile .

az keyvault secret set \
  --vault-name <KEY_VAULT_NAME> \
  --name neo4j-auradb-password \
  --value "<AURADB_PASSWORD>"
```

2. **Desplegar y ejecutar un Azure Container Apps Job con Managed Identity sobre VNet (Private Link hacia AuraDB):**
```bash
az containerapp job create \
  --name retail-graph-job \
  --resource-group <RG> \
  --environment <ACA_ENV> \
  --trigger-type Schedule \
  --cron-expression "0 2 * * *" \
  --image <ACR_NAME>.azurecr.io/retail-graph:latest \
  --registry-server <ACR_NAME>.azurecr.io \
  --mi-user-assigned <MANAGED_IDENTITY_ID> \
  --secrets "neo4j-pass=keyvaultref:https://<KEY_VAULT_NAME>.vault.azure.net/secrets/neo4j-auradb-password,identityref:<MANAGED_IDENTITY_ID>" \
  --env-vars GRAPH_MODE=neo4j NEO4J_URI=neo4j+s://<AURADB_ID>.databases.neo4j.io NEO4J_DATABASE=neo4j NEO4J_USER=neo4j NEO4J_PASSWORD=secretref:neo4j-pass EXPORT_DIR=/tmp/exports QUARANTINE_DIR=/tmp/quarantine AUDIT_DB_PATH=/tmp/graph_audit.db \
  --args "--mode" "neo4j" "--orders" "1200" "--recommend" "CUST-0001" "--top-k" "5" "--json-summary"

az containerapp job start --name retail-graph-job --resource-group <RG>
```

3. **Subir exports a ADLS Gen2 y consultarlos desde Azure Synapse Analytics Serverless SQL:**
```bash
az storage fs file upload-batch \
  --account-name <STORAGE_ACCOUNT> \
  --destination <CONTAINER>/retail-graph/exports \
  --source data/exports \
  --auth-mode login

az synapse sql query \
  --workspace-name <SYNAPSE_WORKSPACE> \
  --sql "SELECT TOP 20 * FROM OPENROWSET(BULK 'https://<STORAGE_ACCOUNT>.dfs.core.windows.net/<CONTAINER>/retail-graph/exports/recommendations.csv', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) AS recs;"
```

### Integración en Google Cloud Platform (GCP)

1. **Subir imagen OCI a Artifact Registry y crear secreto en Secret Manager:**
```bash
gcloud artifacts repositories create retail-graph \
  --repository-format=docker --location=<GCP_REGION> --project=<PROJECT_ID>

gcloud auth configure-docker <GCP_REGION>-docker.pkg.dev
podman build -f Containerfile -t <GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/retail-graph/retail-graph:latest .
podman push <GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/retail-graph/retail-graph:latest

printf "%s" "<AURADB_PASSWORD>" | gcloud secrets create retail-graph-auradb-password \
  --data-file=- --replication-policy="automatic" --project=<PROJECT_ID>
```

2. **Crear y ejecutar Cloud Run Job con acceso VPC (Private Service Connect hacia AuraDB):**
```bash
gcloud run jobs create retail-graph-job \
  --image=<GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/retail-graph/retail-graph:latest \
  --region=<GCP_REGION> \
  --service-account=<SA_NAME>@<PROJECT_ID>.iam.gserviceaccount.com \
  --vpc-connector=<VPC_CONNECTOR> \
  --set-env-vars="GRAPH_MODE=neo4j,NEO4J_URI=neo4j+s://<AURADB_ID>.databases.neo4j.io,NEO4J_DATABASE=neo4j,NEO4J_USER=neo4j,EXPORT_DIR=/tmp/exports,QUARANTINE_DIR=/tmp/quarantine,AUDIT_DB_PATH=/tmp/graph_audit.db" \
  --set-secrets="NEO4J_PASSWORD=retail-graph-auradb-password:latest" \
  --args="--mode,neo4j,--orders,1200,--recommend,CUST-0001,--top-k,5,--json-summary"

gcloud run jobs execute retail-graph-job --region=<GCP_REGION> --wait
```

3. **Cargar artefactos en Google Cloud Storage (GCS) y tablas analíticas en BigQuery:**
```bash
gcloud storage cp data/exports/*.csv data/exports/graph_metrics.json gs://<BUCKET>/retail-graph/exports/
gcloud storage cp data/warehouse/graph_audit.db gs://<BUCKET>/retail-graph/audit/

bq load --autodetect --replace --source_format=CSV --skip_leading_rows=1 \
  <PROJECT_ID>:retail_graph.recommendations \
  gs://<BUCKET>/retail-graph/exports/recommendations.csv

bq load --autodetect --replace --source_format=CSV --skip_leading_rows=1 \
  <PROJECT_ID>:retail_graph.product_communities \
  gs://<BUCKET>/retail-graph/exports/product_communities.csv

bq load --autodetect --replace --source_format=CSV --skip_leading_rows=1 \
  <PROJECT_ID>:retail_graph.copurchase_pairs \
  gs://<BUCKET>/retail-graph/exports/copurchase_pairs.csv
```

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
