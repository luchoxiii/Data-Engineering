# Modelo de Datos de Grafo y Algoritmos GDS (`21-neo4j-retail-graph`)

## 1. Esquema de Propiedades (Property Graph)

```mermaid
flowchart LR
    C["(:Customer)<br/>customer_id (UNIQUE)<br/>email_sha256 · segment · country"]
    O["(:Order)<br/>order_id (UNIQUE)<br/>order_ts · channel · currency"]
    P["(:Product)<br/>product_id (UNIQUE)<br/>product_name · unit_price_usd<br/>louvain_community · pagerank_score"]
    CAT["(:Category)<br/>name (UNIQUE)"]
    S["(:Store)<br/>store_id (UNIQUE)<br/>channel · country"]

    C -->|":PLACED"| O
    O -->|":AT_STORE"| S
    O -->|":CONTAINS {quantity, line_total_usd}"| P
    P -->|":IN_CATEGORY"| CAT
    P <-->|":CO_PURCHASED {weight}"| P
    C <-->|":SIMILAR_TO {jaccard_score}"| C
```

## 2. Algoritmos de Graph Data Science Implementados

1. **Similitud de Jaccard (`SIMILAR_TO`):**
   - Sobre el grafo bipartito `Customer → Product`, calcula para cada par de clientes $(u, v)$:
     $$J(u, v) = \frac{|P(u) \cap P(v)|}{|P(u) \cup P(v)|}$$
   - Se filtran pares por debajo de `MIN_JACCARD_SIMILARITY` y se conservan los vecinos más cercanos (`Top-K`) para recomendaciones colaborativas explicables.
2. **Detección de Comunidades Louvain (`louvain_community`):**
   - Maximiza la modularidad $Q$ sobre la proyección no dirigida y ponderada `Product -[:CO_PURCHASED {weight}]- Product`:
     $$Q = \frac{1}{2m} \sum_{i,j} \left[ A_{ij} - \gamma \frac{k_i k_j}{2m} \right] \delta(c_i, c_j)$$
   - Descubre afinidades reales de canasta (bundles naturales que cruzan categorías formales).
3. **PageRank ponderado (`pagerank_score`):**
   - Identifica productos ancla (*hubs*) dentro de cada comunidad de co-compra para campañas de cross-sell.
4. **Recomendaciones Top-N Explicables:**
   - Para cada cliente objetivo, puntúa productos **aún no comprados** sumando `jaccard_score` de clientes vecinos similares que sí los compraron, devolviendo el número de pares de soporte y la comunidad Louvain del producto.

## 3. Idempotencia, Seguridad y Gobernanza

- **Idempotencia:** restricciones `UNIQUE` + `MERGE` en Neo4j 5 y deduplicación por `(order_id, product_id)` en el motor local; re-ejecutar el mismo lote produce exactamente el mismo número de nodos y aristas sin duplicados.
- **Protección PII:** todo correo electrónico se pseudonimiza con `SHA-256` determinístico (`email_sha256`, acelerado con `portfolio_fast_core` en Rust si está instalado); nunca se almacenan emails en claro en Neo4j, SQLite ni CSVs.
- **Prevención CWE-943 (Cypher Injection):** todas las consultas Neo4j utilizan parámetros Bolt (`$rows`, `$customer_id`, `$min_support`) e identificadores validados por regex estricta.
- **Prevención CWE-1236 / CWE-22 / CWE-400:** todos los CSVs exportados (cuarentena, recomendaciones, comunidades y pares de co-compra) se sanitizan contra *CSV Formula Injection* y se escriben únicamente dentro de rutas contenidas (`safe_subpath`).
