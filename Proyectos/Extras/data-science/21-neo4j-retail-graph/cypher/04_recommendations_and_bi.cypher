// ============================================================================
// Neo4j 5.x — Consultas de Recomendación Híbrida Explicable y Analítica BI
// ============================================================================

// 1. Etapa 1 (Colaborativa Jaccard): agrega pares distintos ANTES de OPTIONAL MATCH Category (evita duplicación multi-categoría)
MATCH (target:Customer {customer_id: $customer_id})-[sim:SIMILAR_TO]->(peer:Customer)
WITH target, sum(sim.jaccard_score) AS total_peer_sim
MATCH (target)-[sim:SIMILAR_TO]->(peer:Customer)-[:PLACED]->(:Order)-[:CONTAINS]->(rec:Product)
WHERE NOT (target)-[:PLACED]->(:Order)-[:CONTAINS]->(rec)
WITH DISTINCT target, total_peer_sim, peer, sim.jaccard_score AS peer_sim, rec
WITH
    target,
    rec,
    round(sum(peer_sim) / CASE WHEN total_peer_sim > 0 THEN total_peer_sim ELSE 1.0 END, 4) AS recommendation_score,
    count(DISTINCT peer) AS supporting_peers
OPTIONAL MATCH (rec)-[:IN_CATEGORY]->(cat:Category)
RETURN
    target.customer_id AS customer_id,
    rec.product_id AS product_id,
    rec.product_name AS product_name,
    coalesce(head(collect(DISTINCT cat.name)), 'unknown') AS category,
    recommendation_score,
    supporting_peers,
    coalesce(rec.louvain_community, -1) AS community_id,
    round(coalesce(rec.pagerank_score, 0.0), 4) AS pagerank_score,
    'collaborative_jaccard' AS recommendation_reason
ORDER BY recommendation_score DESC, supporting_peers DESC, pagerank_score DESC, product_id ASC
LIMIT $top_k;

// 2. Etapa 2 (Cross-Sell CO_PURCHASED): agrega pesos ANTES de OPTIONAL MATCH Category (inmune a multi-categoría)
MATCH (target:Customer {customer_id: $customer_id})-[:PLACED]->(:Order)-[:CONTAINS]->(bought:Product)
WITH DISTINCT target, bought
MATCH (bought)-[cp:CO_PURCHASED]-(rec:Product)
WHERE NOT (target)-[:PLACED]->(:Order)-[:CONTAINS]->(rec)
  AND NOT rec.product_id IN $exclude_product_ids
WITH target, rec, sum(cp.weight) AS total_weight, count(DISTINCT bought) AS anchor_items
OPTIONAL MATCH (rec)-[:IN_CATEGORY]->(cat:Category)
RETURN
    target.customer_id AS customer_id,
    rec.product_id AS product_id,
    rec.product_name AS product_name,
    coalesce(head(collect(DISTINCT cat.name)), 'unknown') AS category,
    round(toFloat(total_weight) / (toFloat(total_weight) + 10.0), 4) AS recommendation_score,
    anchor_items AS supporting_peers,
    coalesce(rec.louvain_community, -1) AS community_id,
    round(coalesce(rec.pagerank_score, 0.0), 4) AS pagerank_score,
    'copurchase_cross_sell' AS recommendation_reason
ORDER BY recommendation_score DESC, supporting_peers DESC, pagerank_score DESC, product_id ASC
LIMIT $remaining_k;

// 3. Etapa 3 (PageRank Hub Fallback / Cold-Start): productos ancla no comprados aún (soporta clientes nuevos sin órdenes)
MATCH (rec:Product)
WHERE NOT EXISTS {
    MATCH (:Customer {customer_id: $customer_id})-[:PLACED]->(:Order)-[:CONTAINS]->(rec)
}
  AND NOT rec.product_id IN $exclude_product_ids
OPTIONAL MATCH (rec)-[:IN_CATEGORY]->(cat:Category)
RETURN
    $customer_id AS customer_id,
    rec.product_id AS product_id,
    rec.product_name AS product_name,
    coalesce(head(collect(DISTINCT cat.name)), 'unknown') AS category,
    round(coalesce(rec.pagerank_score, 0.0), 4) AS recommendation_score,
    0 AS supporting_peers,
    coalesce(rec.louvain_community, -1) AS community_id,
    round(coalesce(rec.pagerank_score, 0.0), 4) AS pagerank_score,
    'pagerank_popular_hub' AS recommendation_reason
ORDER BY pagerank_score DESC, product_id ASC
LIMIT $remaining_k;

// 4. Resumen de comunidades Louvain y productos ancla por PageRank
MATCH (p:Product)-[:IN_CATEGORY]->(cat:Category)
WHERE p.louvain_community IS NOT NULL
RETURN
    p.louvain_community AS community_id,
    count(p) AS product_count,
    collect(DISTINCT cat.name) AS categories,
    round(avg(p.unit_price_usd), 2) AS avg_price_usd,
    round(max(coalesce(p.pagerank_score, 0.0)), 4) AS top_pagerank
ORDER BY product_count DESC, community_id ASC;

// 5. Top pares de cross-sell (CO_PURCHASED)
MATCH (p1:Product)-[cp:CO_PURCHASED]->(p2:Product)
RETURN
    p1.product_id AS product_a,
    p1.product_name AS product_a_name,
    p2.product_id AS product_b,
    p2.product_name AS product_b_name,
    cp.weight AS co_purchase_orders
ORDER BY co_purchase_orders DESC, product_a ASC
LIMIT 20;
