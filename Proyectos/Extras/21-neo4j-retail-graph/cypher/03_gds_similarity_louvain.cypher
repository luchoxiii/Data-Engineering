// ============================================================================
// Neo4j Graph Data Science (GDS 2.x / Neo4j 5.26) — Jaccard, Louvain & PageRank
// Usa la proyección Cypher moderna gds.graph.project (sin id() ni .cypher deprecados).
// ============================================================================

// 1. Limpiar proyecciones previas y aristas SIMILAR_TO obsoletas (idempotencia)
CALL gds.graph.drop('retail_customer_product', false) YIELD graphName AS dropped1;
CALL gds.graph.drop('retail_product_copurchase', false) YIELD graphName AS dropped2;
MATCH ()-[old_sim:SIMILAR_TO]->()
DELETE old_sim;

// 2. Proyección bipartita moderna Customer -> Product (a través de Order) para Jaccard
MATCH (c:Customer)-[:PLACED]->(:Order)-[:CONTAINS]->(p:Product)
WITH DISTINCT c, p
WITH gds.graph.project(
    'retail_customer_product',
    c,
    p,
    {
        sourceNodeLabels: labels(c),
        targetNodeLabels: labels(p),
        relationshipType: 'BOUGHT'
    }
) AS g
RETURN g.graphName AS graphName, g.nodeCount AS nodeCount, g.relationshipCount AS relationshipCount;

// 3. Similitud de Jaccard entre clientes (SIMILAR_TO)
CALL gds.nodeSimilarity.write('retail_customer_product', {
    similarityMetric: 'JACCARD',
    similarityCutoff: $min_similarity,
    topK: 10,
    writeRelationshipType: 'SIMILAR_TO',
    writeProperty: 'jaccard_score'
}) YIELD nodesCompared, relationshipsWritten;

// 4. Proyección no dirigida Product -[CO_PURCHASED]- Product para Louvain y PageRank
CALL gds.graph.project(
    'retail_product_copurchase',
    'Product',
    {
        CO_PURCHASED: {
            orientation: 'UNDIRECTED',
            properties: 'weight'
        }
    }
) YIELD graphName, nodeCount, relationshipCount;

// 5. Detección de comunidades Louvain sobre afinidad de canasta
CALL gds.louvain.write('retail_product_copurchase', {
    relationshipWeightProperty: 'weight',
    writeProperty: 'louvain_community'
}) YIELD communityCount, modularity;

// 6. Centralidad PageRank para identificar productos ancla de cross-sell
CALL gds.pageRank.write('retail_product_copurchase', {
    relationshipWeightProperty: 'weight',
    dampingFactor: $damping_factor,
    writeProperty: 'pagerank_score'
}) YIELD nodePropertiesWritten, ranIterations;

// 7. Liberar memoria GDS tras escribir propiedades en el grafo
CALL gds.graph.drop('retail_customer_product', false) YIELD graphName AS cleaned1;
CALL gds.graph.drop('retail_product_copurchase', false) YIELD graphName AS cleaned2;
