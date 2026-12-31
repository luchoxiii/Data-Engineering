# Especialización Data Science, Grafos, GraphRAG y NLP (`projects/extras/data-science/`)

> **Idioma / Language:** **Español** | [English](README.en.md)

Colección de **3 proyectos de especialización en Data Science aplicada a Ingeniería de Datos (`21`, `22`, `25`)**: analítica de grafos sobre **Neo4j 5 + Graph Data Science (`21`)**, recuperación híbrida **GraphRAG (`22`)** y clasificación gobernada de texto **NLP (`25`)**.

Cada proyecto implementado combina un **motor local determinístico sin costo**, integración productiva real, controles **OWASP Top 10 / CWE** y pseudonimización **PII (`SHA-256`)**, aceleración nativa opcional en **Rust** (`portfolio_fast_core` / `orjson`), pruebas estrictas (`pytest -W error`) y **reproducibilidad en Docker y Podman** mediante `Containerfile` OCI rootless (`USER appuser`).

> **Estado actual:** **3/3 proyectos implementados y verificados (`21-neo4j-retail-graph` + `22-graphrag-neo4j` + `25-nlp-ticket-classification`, `82 passed`, `0 warnings`, `30/30` controles estáticos)** — especialización **100% completada**.

---

## Mapa arquitectónico (`data-science/`)

```mermaid
flowchart TB
    P21["21. Neo4j Retail Graph Analytics (✅ Implementado)<br/>ETL Idempotente + Cuarentena → Neo4j 5 Property Graph<br/>GDS 2.x (Jaccard · Louvain · PageRank) → Recomendaciones Híbridas Top-N"]
    P22["22. Hybrid GraphRAG con Neo4j (✅ Implementado)<br/>Extracción Estructurada LLM Validada → Neo4j Vector Index + Knowledge Graph<br/>Retrieval Híbrido Multi-Salto con Citas y Evaluación"]
    P25["25. NLP Ticket Classification (✅ Implementado)<br/>Enmascaramiento PII Pre-ML → TF-IDF + Regresión Logística Calibrada<br/>Triage Automático + Compuerta Human-in-the-Loop + SHA-256 CWE-502"]

    P21 --> P22 --> P25
```

---

## Resumen comparativo: proyectos, arquitectura y justificación

| # | Proyecto | Estado | Qué hace | Arquitectura utilizada | Por qué se eligió esta arquitectura | Stack principal | Contenedor / Orquestación |
| :-: | :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **21** | [21-neo4j-retail-graph](21-neo4j-retail-graph/README.md) | ✅ Implementado (`24 passed`) | Modela compras retail en un grafo de propiedades con allowlist ISO-4217 estricto, construye co-compras ponderadas (`CO_PURCHASED`), detecta comunidades (**Louvain**), calcula productos ancla (**PageRank**) y genera recomendaciones **Top-N híbridas y explicables** con cobertura 100% incluso en *cold-start*. | **Graph Analytics Pipeline (ETL Idempotente + Cuarentena → Neo4j 5 Property Graph → Neo4j GDS 2.x Jaccard / Louvain / PageRank → Cascada Híbrida Top-N)**. | En retail, las relaciones multi-salto (`Customer → Order → Product ← Order ← Peer`) son costosas en SQL relacional y difíciles de explicar en modelos caja negra. Un *Property Graph* con GDS 2.x ofrece *traversals* nativos, comunidades de canasta (`Q = 0.7050`) y recomendaciones auditables (colaborativo Jaccard → cross-sell `CO_PURCHASED` → PageRank hub). | **Neo4j 5.26**, **Cypher**, **Neo4j GDS 2.x**, **Python 3.11**, **SQLite WAL**, **Rust (`portfolio_fast_core`, `orjson`)** | `Containerfile` rootless + `compose.yaml` Neo4j 5 + APOC/GDS (**Docker** y **Podman**) |
| **22** | [22-graphrag-neo4j](22-graphrag-neo4j/README.md) | ✅ Implementado (`26 passed`) | Responde consultas complejas multi-salto (2–3 saltos) combinando búsqueda semántica vectorial con un grafo de conocimiento validado por esquema estricto, devolviendo citas verificables `[DOC-xxx#Cxx]`, abstención segura y evaluación simétrica (`chunk`/`entity`/`multihop` bajo igual `top_k`). | **Hybrid GraphRAG Architecture (Guardas OWASP LLM01/PII → Extracción KG Validada por JSON Schema → Neo4j 5 Vector Index + Knowledge Graph → Retrieval Híbrido Multi-Salto + RRF → Síntesis con Citas)**. | Garantiza comparaciones justas Vector-Only vs Hybrid GraphRAG bajo presupuesto `top_k` idéntico y métricas desagregadas (`chunk_hit_rate`, `entity_hit_rate`, `multihop_coverage_rate`), eliminando alucinaciones en saltos indirectos entre entidades. | **Neo4j 5.26 Vector Index**, **Cypher**, **Python 3.11**, **JSON Schema**, **SQLite WAL**, **Rust (`portfolio_fast_core`, `orjson`)** | `Containerfile` rootless + `compose.yaml` Neo4j 5 Vector Index (**Docker** y **Podman**) |
| **25** | [25-nlp-ticket-classification](25-nlp-ticket-classification/README.md) | ✅ Implementado (`32 passed`) | Clasifica tickets de soporte en español en 5 colas y 4 prioridades aplicando enmascaramiento PII previo al modelo, split `group_stratified` global sin fuga, persistencia JSON pura (`SafeJSONNLPClassifier` + `SHA-256`/HMAC rechazando `.pkl`/`.joblib`), compuerta dual HITL y auditoría SQLite WAL inmutable. | **Governed NLP Inference & Triage Pipeline (Validación + Dedup + PII Masking Pre-ML → TF-IDF + Logistic Regression Calibrada → SafeJSON `CWE-502` → Auto-Routing vs Human-in-the-Loop + Auditoría WORM)**. | Prioriza interpretabilidad, baja latencia en CPU, probabilidades calibradas confiables (`0` términos PII en vocabulario y `0` fuga entre grupos train/test) y cero deserialización insegura (`CWE-502`), derivando casos ambiguos a revisión humana. | **Python 3.11**, `scikit-learn`, `SafeJSONNLPClassifier` (`SHA-256`), **JSON Schema**, **SQLite WAL**, **Rust (`portfolio_fast_core`, `orjson`)** | `Containerfile` rootless + `scripts/deploy_nlp.ps1` (**Docker** y **Podman**) |

---

## Detalle técnico de proyectos implementados

### 21. Neo4j Retail Graph Analytics ([ES](21-neo4j-retail-graph/README.md) | [EN](21-neo4j-retail-graph/README.en.md))
- **Objetivo:** Modelar canastas de compra de retail en un grafo de propiedades idempotente (`Customer`, `Order`, `Product`, `Category`, `Store`) para ejecutar analítica de grafos y recomendaciones personalizadas explicables.
- **Arquitectura elegida:** *Graph Analytics Pipeline* con doble modo de ejecución:
  - **`GRAPH_MODE=memory`:** motor local determinístico con paridad algorítmica completa (Jaccard exacto, Louvain multi-pasada, PageRank ponderado y recomendaciones híbridas de 3 etapas) + auditoría en SQLite WAL.
  - **`GRAPH_MODE=neo4j`:** adaptador real `neo4j` (Bolt/TLS, *fail-fast* sin driver/credenciales) ejecutando scripts Cypher parametrizados (`cypher/01..04`), proyección moderna `gds.graph.project`, `gds.nodeSimilarity.write` (`JACCARD`), `gds.louvain.write`, `gds.pageRank.write` y consultas híbridas en vivo contra Neo4j 5.26.
- **Calidad, seguridad y métricas verificadas:**
  - **Seguridad OWASP & PII:** correos pseudonimizados con `SHA-256` (acelerado en Rust vía `portfolio_fast_core`), redacción de emails en cuarentena, prevención **CWE-943** (Cypher Injection), sanitización **CWE-1236** en todos los CSV exportados, contención **CWE-22** y `compose.yaml` endurecido (`127.0.0.1`, `user: "7474:7474"`, `cap_drop: [ALL]`, `no-new-privileges:true`).
  - **Resultados verificados:** **`24 passed` (`pytest -W error`, 0 warnings)**, **`10/10` controles estáticos**, **`4` comunidades Louvain (`Q = 0.7050`)**, cobertura **100% Top-5** y allowlist ISO-4217 estricto.
- **CLI principal:** `retail-graph` (`--validate-graph`, `--orders 1200`, `--recommend CUST-0001`, `--top-k 5`, `--mode memory|neo4j`, `--json-summary`).

### 22. Hybrid GraphRAG con Neo4j 5 ([ES](22-graphrag-neo4j/README.md) | [EN](22-graphrag-neo4j/README.en.md))
- **Objetivo:** Responder preguntas multi-salto de arquitectura, gobernanza y runbooks SRE combinando búsqueda vectorial (`cosine`) con expansión de 1 a 3 saltos en un Grafo de Conocimiento validado, exigiendo citas exactas `[DOC-xxx#Cxx]` y abstención segura ante falta de evidencia.
- **Arquitectura elegida:** *Hybrid GraphRAG Architecture* con doble modo (`memory` local determinístico y `neo4j` real con `CREATE VECTOR INDEX`, `db.create.setNodeVectorProperty` y `db.index.vector.queryNodes` + `RELATED_TO*1..N`) y fusión RRF guiada por relevancia semántica.
- **Calidad, seguridad y métricas verificadas:**
  - **Seguridad OWASP LLM01 & CWE:** bloqueo y cuarentena de *Prompt Injection* y *Cypher Injection* (`CWE-943`), redacción de emails/teléfonos previa al chunking, autores `SHA-256` (Rust `portfolio_fast_core`), protección anti-SSRF (`CWE-918`) para endpoints LLM HTTPS y `compose.yaml` endurecido (`user: "7474:7474"`, `cap_drop: [ALL]`, `127.0.0.1`).
  - **Resultados verificados:** **`26 passed` (`pytest -W error`, 0 warnings)**, **`10/10` controles estáticos**, evaluación simétrica con mismo `top_k` y métricas desagregadas (`chunk_hit_rate`, `entity_hit_rate`, `multihop_coverage_rate`), **Fidelidad de Citas `100.0%`** y **Abstención Segura `100.0%`**.
- **CLI principal:** `graphrag-neo4j` (`--validate-graphrag`, `--evaluate`, `--ask "..."`, `--mode memory|neo4j`, `--max-hops 3`, `--json-summary`).

### 25. NLP Ticket Classification & Governed Triage ([ES](25-nlp-ticket-classification/README.md) | [EN](25-nlp-ticket-classification/README.en.md))
- **Objetivo:** Clasificar y priorizar tickets de soporte en español en 5 colas operativas (`facturacion_pagos`, `soporte_tecnico`, `acceso_seguridad`, `logistica_envios`, `cuenta_plan`) garantizando cero fuga de PII en features/modelos y derivando tickets ambiguos a revisión humana.
- **Arquitectura elegida:** *Governed NLP Inference & Triage Pipeline* sin *data leakage*: validación por JSON Schema estricto + deduplicación dual (`ticket_id` + `content_sha256`) + enmascaramiento PII español previo a ML → split `group_stratified` global sin fuga entre clases → `TfidfVectorizer` (1–2 gramas) + `CalibratedClassifierCV(LogisticRegression)` → auditoría de vocabulario 0-PII → persistencia en JSON puro `SafeJSONNLPClassifier` (`ticket_classifier.json`) + manifiesto `SHA-256` / HMAC opcional rechazando `.pkl`/`.joblib` (`CWE-502`) → compuerta dual (`confidence_threshold >= 0.62` y `min_class_margin >= 0.15`) → exportación CSV/JSON sanitizada + auditoría SQLite WAL inmutable (triggers `BEFORE UPDATE` / `BEFORE DELETE`).
- **Calidad, seguridad y métricas verificadas:**
  - **Seguridad OWASP & PII:** enmascaramiento de emails, teléfonos, DNI/CUIT, tarjetas Luhn y tokens/secretos antes de entrenar/inferir; cero pickle/joblib con verificación `SHA-256` / HMAC obligatoria (`CWE-502`); sanitización `CWE-1236` acelerada en Rust (`portfolio_fast_core`); contención `CWE-22`; validación estricta de rangos (`CWE-20`/`CWE-400`) y scripts endurecidos (`CWE-78`).
  - **Resultados verificados:** **`32 passed` (`pytest -W error`, 0 warnings)**, **`10/10` controles estáticos**, **`0` términos PII en vocabulario**, **`0` grupos compartidos entre train y test** y derivación automática de casos ambiguos a `manual_review_queue.csv`.
- **CLI principal:** `nlp-ticket-triage` (`--validate-nlp`, `--train-size 600`, `--infer-size 150`, `--threshold 0.62`, `--min-margin 0.15`, `--predict "..."`, `--json-summary`).

---

## Reproducibilidad con Docker y Podman

Desde la carpeta de cualquier proyecto implementado (por ejemplo, `21-neo4j-retail-graph/`):

```bash
# Construir imagen OCI rootless (reemplazar podman por docker si preferís Docker)
podman build -f Containerfile -t retail-graph:latest .

# Ejecutar auditoría estática dentro del contenedor sin privilegios (USER appuser)
podman run --rm retail-graph:latest --validate-graph

# Levantar Neo4j 5.26 + APOC + GDS en 127.0.0.1 (requiere exportar NEO4J_AUTH)
export NEO4J_AUTH="neo4j/TuClaveSegura123!"
podman compose -f compose.yaml up -d
```

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Todos los proyectos y documentación de este directorio están publicados bajo la autoría, supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y cumplir con los términos de la licencia MIT.
