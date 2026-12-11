// ============================================================================
// Neo4j 5.x — Restricciones de unicidad e índices para el grafo de Retail
// Garantiza ingesta idempotente (MERGE sin duplicados) y baja latencia.
// ============================================================================

CREATE CONSTRAINT customer_id_unique IF NOT EXISTS
FOR (c:Customer) REQUIRE c.customer_id IS UNIQUE;

CREATE CONSTRAINT order_id_unique IF NOT EXISTS
FOR (o:Order) REQUIRE o.order_id IS UNIQUE;

CREATE CONSTRAINT product_id_unique IF NOT EXISTS
FOR (p:Product) REQUIRE p.product_id IS UNIQUE;

CREATE CONSTRAINT category_name_unique IF NOT EXISTS
FOR (cat:Category) REQUIRE cat.name IS UNIQUE;

CREATE CONSTRAINT store_id_unique IF NOT EXISTS
FOR (s:Store) REQUIRE s.store_id IS UNIQUE;

CREATE INDEX order_ts_idx IF NOT EXISTS
FOR (o:Order) ON (o.order_ts);

CREATE INDEX product_community_idx IF NOT EXISTS
FOR (p:Product) ON (p.louvain_community);

CREATE INDEX customer_segment_idx IF NOT EXISTS
FOR (c:Customer) ON (c.segment);
