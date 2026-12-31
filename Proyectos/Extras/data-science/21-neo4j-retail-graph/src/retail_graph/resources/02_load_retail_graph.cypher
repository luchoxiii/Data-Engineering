// ============================================================================
// Neo4j 5.x — Carga idempotente parametrizada ($rows) y proyección CO_PURCHASED
// Cero concatenación de strings (prevención CWE-943 Cypher Injection).
// PII pseudonimizada: email_sha256 (cero emails en claro).
// ============================================================================

// 1. Ingesta idempotente por lotes ($rows)
UNWIND $rows AS row
MERGE (c:Customer {customer_id: row.customer_id})
ON CREATE SET
    c.email_sha256 = row.email_sha256,
    c.segment = row.segment,
    c.country = row.country
ON MATCH SET
    c.email_sha256 = row.email_sha256,
    c.segment = row.segment,
    c.country = row.country

MERGE (s:Store {store_id: row.store_id})
ON CREATE SET
    s.channel = row.channel,
    s.country = row.country

MERGE (o:Order {order_id: row.order_id})
ON CREATE SET
    o.order_ts = datetime(row.order_ts),
    o.currency = row.currency,
    o.channel = row.channel
ON MATCH SET
    o.order_ts = datetime(row.order_ts)

MERGE (cat:Category {name: row.category})

MERGE (p:Product {product_id: row.product_id})
ON CREATE SET
    p.product_name = row.product_name,
    p.unit_price_usd = toFloat(row.unit_price_usd)
ON MATCH SET
    p.product_name = row.product_name,
    p.unit_price_usd = toFloat(row.unit_price_usd)

MERGE (c)-[:PLACED]->(o)
MERGE (o)-[:AT_STORE]->(s)
MERGE (p)-[:IN_CATEGORY]->(cat)
MERGE (o)-[r:CONTAINS]->(p)
SET r.quantity = toInteger(row.quantity),
    r.line_total_usd = toFloat(row.line_total_usd);

// 2. Reconstruir aristas dirigidas canónicas CO_PURCHASED etiquetadas con $run_token ANTES de podar obsoletas
MATCH (p1:Product)<-[:CONTAINS]-(o:Order)-[:CONTAINS]->(p2:Product)
WHERE p1.product_id < p2.product_id
WITH p1, p2, count(DISTINCT o) AS pair_orders
WHERE pair_orders >= $min_support
MERGE (p1)-[cp:CO_PURCHASED]->(p2)
SET cp.weight = pair_orders,
    cp.run_token = $run_token;

// 3. Podar únicamente relaciones CO_PURCHASED obsoletas tras completar el MERGE (sin borrado global previo)
MATCH (:Product)-[old_cp:CO_PURCHASED]->(:Product)
WHERE old_cp.run_token IS NULL OR old_cp.run_token <> $run_token
DELETE old_cp;
