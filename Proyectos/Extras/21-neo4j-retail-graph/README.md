# 21. Neo4j Retail Graph Analytics (Cypher + GDS Jaccard, Louvain & PageRank)

> **Idioma / Language:** **Español** | [English](README.en.md)

Proyecto de especialización en **Grafos y Graph Data Science (`projects/extras/data-science/`)** que modela transacciones de retail en un **Property Graph Neo4j 5** con ingesta idempotente (`MERGE`), detección de comunidades **Louvain** sobre afinidad de co-compra (`CO_PURCHASED`), similitud colaborativa de **Jaccard** (`SIMILAR_TO`), centralidad **PageRank** de productos ancla y motor de recomendaciones **Top-N explicables**.

Incluye **motor local determinístico sin costo (`GRAPH_MODE=memory`)** con paridad algorítmica completa, **adaptador productivo Neo4j 5 + GDS (`GRAPH_MODE=neo4j`)**, aceleración opcional en **Rust** (`portfolio_fast_core`), seguridad **OWASP Top 10 / CWE-943 / CWE-1236 / PII SHA-256** y reproducibilidad en **Docker y Podman**.

---

## Tipo de arquitectura

**Graph Analytics Pipeline (ETL Idempotente + Cuarentena → Neo4j 5 Property Graph → Neo4j GDS Jaccard / Louvain / PageRank → Recomendaciones Top-N y Analítica BI)**

```text
Órdenes Retail Sintéticas (con duplicados y filas malformadas)
        │
        ▼  (Validación CWE-943/CWE-400 + PII SHA-256 + Deduplicación)
   ETL & Quarantine ──▶ data/quarantine/retail_graph_quarantine.csv (CWE-1236)
        │
        ▼  (MERGE idempotente: Customer · Order · Product · Category · Store)
   Neo4j 5 Property Graph / Motor Local Determinístico
        ├──▶ Proyección CO_PURCHASED (Soporte, Confianza y Lift)
        ├──▶ Similitud de Jaccard (Customer -[:SIMILAR_TO]-> Customer)
        ├──▶ Comunidades Louvain (Optimización de Modularidad Q)
        ├──▶ PageRank Ponderado (Productos Ancla de Cross-Sell)
        └──▶ Recomendaciones Top-N Explicables + Auditoría SQLite WAL
```

### ¿Por qué esta arquitectura?
- **Property Graph nativo sobre joins SQL multi-salto:** calcular similitud colaborativa (`Customer → Order → Product ← Order ← Peer`) y afinidad de canasta (`CO_PURCHASED`) en SQL relacional exige múltiples *self-joins* costosos; en Neo4j 5 los recorridos son $O(\text{grado})$ y auditables.
- **Cascada híbrida de 3 etapas con 100% de cobertura (*cold-start* incluido):** combina recomendación colaborativa (**Jaccard**), cross-sell de canasta (**`CO_PURCHASED`**) y hubs de centralidad (**PageRank**), explicando el motivo de cada recomendación (`recommendation_reason`).
- **Ingesta idempotente + resiliencia cloud:** `UNWIND $rows MERGE` dentro de `session.execute_write()` (reintento automático ante *leader switches* en Neo4j AuraDB) y cuarentena deduplicada con redacción PII.

---

## Entregables implementados

- **Scripts Cypher productivos para Neo4j 5 + GDS 2.x (`cypher/`):**
  - [01_constraints_and_indexes.cypher](cypher/01_constraints_and_indexes.cypher): constraints `UNIQUE` (`Customer`, `Order`, `Product`, `Category`, `Store`) e índices operativos.
  - [02_load_retail_graph.cypher](cypher/02_load_retail_graph.cypher): carga parametrizada por lotes (`UNWIND $rows AS row MERGE`, cero concatenación SQL/Cypher) y construcción de `CO_PURCHASED`.
  - [03_gds_similarity_louvain.cypher](cypher/03_gds_similarity_louvain.cypher): proyecciones GDS (`gds.graph.project`), `gds.nodeSimilarity.write` (Jaccard), `gds.louvain.write`, `gds.pageRank.write` y liberación de memoria.
  - [04_recommendations_and_bi.cypher](cypher/04_recommendations_and_bi.cypher): recomendaciones Top-N parametrizadas (`$customer_id`, `$top_k`, exclusión `WHERE NOT`), resumen de comunidades y top pares de cross-sell.
- **Motor Python + Adaptador Neo4j 5 (`src/retail_graph/`):**
  - `graph_engine.py`: validación estricta, cuarentena, `InMemoryRetailGraph` (`MERGE` idempotente, Jaccard exacto, Louvain multi-pasada con modularidad $Q$, PageRank ponderado y Top-N).
  - `neo4j_adapter.py`: driver real `neo4j` (Bolt/TLS), *fail-fast* explícito sin SDK/credenciales, ejecución GDS 2.x con fallback Cypher puro si GDS no está instalado.
  - `security.py`: pseudonimización PII `SHA-256` y sanitización `CWE-1236` aceleradas con `portfolio_fast_core` (Rust) + guardas `CWE-943` y `CWE-22`.
- **Modelo y Stack reproducible:** [docs/GRAPH_DATA_MODEL.md](docs/GRAPH_DATA_MODEL.md), [compose.yaml](compose.yaml) (Neo4j 5.26 + APOC + GDS endurecido en `127.0.0.1`), [Containerfile](Containerfile) OCI rootless (`USER appuser`) y [scripts/deploy_graph.ps1](scripts/deploy_graph.ps1) (`[ValidatePattern]` CWE-78).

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

## Integración Multi-Cloud (Neo4j AuraDB · AWS · Azure · GCP)

| Plataforma / Servicio | Configuración recomendada | Notas de seguridad e integración |
| :--- | :--- | :--- |
| **Neo4j AuraDB (AWS / GCP / Azure)** | `GRAPH_MODE=neo4j`, `NEO4J_URI=neo4j+s://<id>.databases.neo4j.io` | Driver configurado con `max_connection_lifetime=300s`, `liveness_check_timeout=60s` y `execute_write()` para balanceadores cloud. Si Aura no tiene GDS/AuraDS, activa automáticamente el fallback Cypher puro de Jaccard. |
| **AWS ECS / EKS · GCP Cloud Run · Azure Container Apps** | `EXPORT_DIR=/tmp/exports`, `QUARANTINE_DIR=/tmp/quarantine`, `AUDIT_DB_PATH=/tmp/audit.db` | El wheel empaqueta `resources/*.cypher` y `Containerfile` ejecuta bajo `USER appuser` (UID `10001`), compatible con filesystems raíz de solo lectura. |
| **Gestión de Secretos Cloud** | AWS Secrets Manager / Azure Key Vault / GCP Secret Manager → `NEO4J_PASSWORD` | Nunca incluir credenciales en código ni en la imagen; `compose.yaml` exige `${NEO4J_AUTH:?}` y usa parámetros Neo4j 5.26 (`NEO4J_server_*`). |

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
