"""Motor de Grafo Retail en memoria (paridad algorítmica Neo4j GDS): ETL, Jaccard, Louvain, PageRank y Top-N."""

from __future__ import annotations

import itertools
import math
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from .security import hash_pii_email, redact_pii_for_quarantine

SAFE_ORDER_ID_RE = re.compile(r"^ORD-[A-Za-z0-9_-]{1,40}$")
SAFE_CUST_ID_RE = re.compile(r"^CUST-[A-Za-z0-9_-]{1,32}$")
SAFE_PROD_ID_RE = re.compile(r"^PRD-[A-Za-z0-9_-]{1,32}$")
SAFE_STORE_ID_RE = re.compile(r"^STR-[A-Za-z0-9_-]{1,24}$")
SAFE_TEXT_RE = re.compile(r"^[A-Za-z0-9 _.,&/+()-]{2,80}$")
VALID_SEGMENTS = frozenset({"vip", "loyal", "regular", "new"})
VALID_CHANNELS = frozenset({"ecommerce", "mobile_app", "flagship_pos", "pos", "web"})
VALID_CURRENCIES = frozenset({"USD", "EUR", "GBP", "ARS", "MXN", "BRL", "CLP", "COP"})


@dataclass(frozen=True)
class CleanOrderLine:
    order_id: str
    customer_id: str
    email_sha256: str
    segment: str
    store_id: str
    channel: str
    country: str
    product_id: str
    product_name: str
    category: str
    quantity: int
    unit_price_usd: float
    line_total_usd: float
    currency: str
    order_ts: str


@dataclass(frozen=True)
class QuarantineRecord:
    order_id: str
    error_reason: str
    redacted_payload: str


@dataclass(frozen=True)
class CoPurchaseEdge:
    product_a: str
    product_b: str
    weight: int
    support_pct: float
    confidence_a_to_b: float
    lift: float


@dataclass(frozen=True)
class RecommendationItem:
    customer_id: str
    product_id: str
    product_name: str
    category: str
    recommendation_score: float
    supporting_peers: int
    community_id: int
    pagerank_score: float
    recommendation_reason: str = "collaborative_jaccard"


@dataclass
class CustomerNode:
    customer_id: str
    email_sha256: str
    segment: str
    country: str


@dataclass
class ProductNode:
    product_id: str
    product_name: str
    category: str
    unit_price_usd: float
    louvain_community: int = -1
    pagerank_score: float = 0.0


@dataclass
class ETLResult:
    valid_lines: list[CleanOrderLine]
    quarantine: list[QuarantineRecord]
    duplicates_skipped: int


def _clean_str(val: Any) -> str:
    return "" if val is None else str(val).strip()


def validate_and_clean_order_lines(
    raw_rows: list[dict[str, Any]],
    *,
    max_input_rows: int = 250_000,
) -> ETLResult:
    """Valida esquema, neutraliza PII (SHA-256), bloquea CWE-943/CWE-400 y deduplica por (order_id, product_id)."""
    if len(raw_rows) > max_input_rows:
        raise ValueError(f"Cantidad de filas ({len(raw_rows)}) excede MAX_INPUT_ROWS ({max_input_rows}).")

    valid: list[CleanOrderLine] = []
    quarantine: list[QuarantineRecord] = []
    seen_keys: set[tuple[str, str]] = set()
    order_headers: dict[str, tuple[str, str, str, str, str]] = {}
    duplicates = 0

    for row in raw_rows:
        oid = _clean_str(row.get("order_id"))
        cid = _clean_str(row.get("customer_id"))
        pid = _clean_str(row.get("product_id"))
        sid = _clean_str(row.get("store_id"))
        email = _clean_str(row.get("customer_email"))
        seg = _clean_str(row.get("segment")).lower()
        chan = _clean_str(row.get("channel")).lower()
        country = _clean_str(row.get("country")).upper()
        pname = _clean_str(row.get("product_name"))
        cat = _clean_str(row.get("category"))
        raw_curr = row.get("currency")
        curr = "USD" if raw_curr is None else _clean_str(raw_curr).upper()
        raw_ts = _clean_str(row.get("order_ts"))

        def _reject(reason: str) -> None:
            quarantine.append(
                QuarantineRecord(
                    order_id=oid or "UNKNOWN",
                    error_reason=reason,
                    redacted_payload=redact_pii_for_quarantine(str(row)),
                )
            )

        if not SAFE_ORDER_ID_RE.match(oid):
            _reject(f"order_id inválido: '{oid[:32]}'")
            continue
        if not SAFE_CUST_ID_RE.match(cid):
            _reject(f"customer_id inválido o intento de inyección (CWE-943): '{cid[:32]}'")
            continue
        if not SAFE_PROD_ID_RE.match(pid):
            _reject(f"product_id inválido: '{pid[:32]}'")
            continue
        if not SAFE_STORE_ID_RE.match(sid):
            _reject(f"store_id inválido: '{sid[:24]}'")
            continue
        if not email or "@" not in email:
            _reject("customer_email faltante o inválido")
            continue
        if seg not in VALID_SEGMENTS:
            _reject(f"segment fuera de dominio: '{seg}'")
            continue
        if chan not in VALID_CHANNELS:
            _reject(f"channel fuera de dominio: '{chan}'")
            continue
        if len(country) != 2 or not country.isalpha():
            _reject(f"country ISO-2 inválido: '{country}'")
            continue
        if curr not in VALID_CURRENCIES:
            _reject(f"currency ISO-4217 no soportada: '{curr[:16]}'")
            continue
        if (
            not SAFE_TEXT_RE.match(pname)
            or not SAFE_TEXT_RE.match(cat)
            or pname[0] in ("=", "+", "-", "@")
            or cat[0] in ("=", "+", "-", "@")
        ):
            _reject("product_name o category con caracteres no permitidos o prefijo de fórmula (CWE-1236)")
            continue

        raw_qty = row.get("quantity")
        raw_price = row.get("unit_price_usd")
        if isinstance(raw_qty, bool) or not isinstance(raw_qty, int) or raw_qty <= 0 or raw_qty > 1000:
            _reject(f"quantity fuera de rango (1..1000): {raw_qty}")
            continue
        if isinstance(raw_price, bool) or not isinstance(raw_price, (int, float)):
            _reject(f"unit_price_usd no numérico: {raw_price}")
            continue
        price = float(raw_price)
        rounded_price = round(price, 2)
        if not math.isfinite(price) or price <= 0.0 or rounded_price <= 0.0 or rounded_price > 100_000.0:
            _reject(f"unit_price_usd fuera de rango o se redondea a cero: {raw_price}")
            continue

        try:
            dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
            dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
            norm_ts = dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        except ValueError:
            _reject(f"order_ts ISO-8601 inválido: '{raw_ts[:32]}'")
            continue

        dedup_key = (oid, pid)
        if dedup_key in seen_keys:
            duplicates += 1
            continue
        header_sig = (cid, sid, chan, curr, norm_ts)
        prev_header = order_headers.get(oid)
        if prev_header is not None and prev_header != header_sig:
            _reject(
                f"pedido inconsistente en cabecera de order_id '{oid}': "
                f"{header_sig} != {prev_header}"
            )
            continue
        seen_keys.add(dedup_key)
        order_headers[oid] = header_sig

        valid.append(
            CleanOrderLine(
                order_id=oid,
                customer_id=cid,
                email_sha256=hash_pii_email(email),
                segment=seg,
                store_id=sid,
                channel=chan,
                country=country,
                product_id=pid,
                product_name=pname,
                category=cat,
                quantity=raw_qty,
                unit_price_usd=rounded_price,
                line_total_usd=round(raw_qty * rounded_price, 2),
                currency=curr,
                order_ts=norm_ts,
            )
        )

    return ETLResult(valid_lines=valid, quarantine=quarantine, duplicates_skipped=duplicates)


class InMemoryRetailGraph:
    """Property Graph en memoria con semántica MERGE idempotente + Jaccard, Louvain y PageRank."""

    def __init__(self) -> None:
        self.customers: dict[str, CustomerNode] = {}
        self.products: dict[str, ProductNode] = {}
        self.categories: set[str] = set()
        self.stores: dict[str, tuple[str, str]] = {}
        self.orders: dict[str, tuple[str, str, str]] = {}  # order_id -> (customer_id, store_id, order_ts)
        self.order_products: dict[str, dict[str, tuple[int, float]]] = defaultdict(dict)
        self.customer_products: dict[str, set[str]] = defaultdict(set)
        self.product_orders: dict[str, set[str]] = defaultdict(set)
        self.copurchase_edges: list[CoPurchaseEdge] = []
        self.customer_similarity: dict[str, list[tuple[str, float]]] = {}
        self.modularity_q: float = 0.0

    def merge_order_lines(self, lines: list[CleanOrderLine]) -> None:
        """Aplica semántica MERGE idempotente verificando consistencia de cabecera por order_id."""
        for ln in lines:
            incoming_order = (ln.customer_id, ln.store_id, ln.order_ts)
            existing_order = self.orders.get(ln.order_id)
            if existing_order is not None and existing_order != incoming_order:
                raise ValueError(
                    f"Pedido inconsistente en merge_order_lines para '{ln.order_id}': "
                    f"existente={existing_order} vs entrante={incoming_order}"
                )
            self.customers[ln.customer_id] = CustomerNode(
                customer_id=ln.customer_id,
                email_sha256=ln.email_sha256,
                segment=ln.segment,
                country=ln.country,
            )
            prev_prod = self.products.get(ln.product_id)
            self.products[ln.product_id] = ProductNode(
                product_id=ln.product_id,
                product_name=ln.product_name,
                category=ln.category,
                unit_price_usd=ln.unit_price_usd,
                louvain_community=prev_prod.louvain_community if prev_prod else -1,
                pagerank_score=prev_prod.pagerank_score if prev_prod else 0.0,
            )
            self.categories.add(ln.category)
            self.stores[ln.store_id] = (ln.channel, ln.country)
            self.orders[ln.order_id] = incoming_order
            self.order_products[ln.order_id][ln.product_id] = (ln.quantity, ln.line_total_usd)
            self.customer_products[ln.customer_id].add(ln.product_id)
            self.product_orders[ln.product_id].add(ln.order_id)

    def build_copurchase_edges(self, min_support: int = 2) -> list[CoPurchaseEdge]:
        """Construye proyección ponderada CO_PURCHASED con soporte, confianza y lift."""
        total_orders = max(len(self.orders), 1)
        pair_counts: dict[tuple[str, str], int] = defaultdict(int)
        for prods in self.order_products.values():
            sorted_pids = sorted(prods.keys())
            for pa, pb in itertools.combinations(sorted_pids, 2):
                pair_counts[(pa, pb)] += 1

        edges: list[CoPurchaseEdge] = []
        for (pa, pb), w in sorted(pair_counts.items(), key=lambda kv: (-kv[1], kv[0])):
            if w < min_support:
                continue
            orders_a = max(len(self.product_orders[pa]), 1)
            orders_b = max(len(self.product_orders[pb]), 1)
            support = w / total_orders
            conf_ab = w / orders_a
            prob_b = orders_b / total_orders
            lift = conf_ab / max(prob_b, 1e-9)
            edges.append(
                CoPurchaseEdge(
                    product_a=pa,
                    product_b=pb,
                    weight=w,
                    support_pct=round(support * 100.0, 3),
                    confidence_a_to_b=round(conf_ab, 4),
                    lift=round(lift, 4),
                )
            )
        self.copurchase_edges = edges
        return edges

    def compute_customer_jaccard_similarity(
        self,
        *,
        min_similarity: float = 0.15,
        top_k_neighbors: int = 10,
    ) -> dict[str, list[tuple[str, float]]]:
        """Calcula similitud exacta de Jaccard entre clientes usando bitmasks nativos bit_count() (gds.nodeSimilarity)."""
        cids = sorted(self.customer_products.keys())
        neighbors: dict[str, list[tuple[str, float]]] = {c: [] for c in cids}
        prod_bit = {pid: (1 << idx) for idx, pid in enumerate(sorted(self.products.keys()))}
        masks: list[int] = []
        sizes: list[int] = []
        for cid in cids:
            m = 0
            prods = self.customer_products[cid]
            for pid in prods:
                bit = prod_bit.get(pid)
                if bit is not None:
                    m |= bit
            masks.append(m)
            sizes.append(m.bit_count())

        n = len(cids)
        for i in range(n):
            m1 = masks[i]
            if not m1:
                continue
            s1 = sizes[i]
            c1 = cids[i]
            nb1 = neighbors[c1]
            for j in range(i + 1, n):
                inter = (m1 & masks[j]).bit_count()
                if not inter:
                    continue
                score = inter / (s1 + sizes[j] - inter)
                if score >= min_similarity:
                    rscore = round(score, 6)
                    c2 = cids[j]
                    nb1.append((c2, rscore))
                    neighbors[c2].append((c1, rscore))

        for cid in cids:
            neighbors[cid].sort(key=lambda pair: (-pair[1], pair[0]))
            neighbors[cid] = neighbors[cid][:top_k_neighbors]

        self.customer_similarity = neighbors
        return neighbors

    def detect_louvain_communities(self, resolution: float = 1.0) -> tuple[dict[str, int], float]:
        """Optimización de modularidad Louvain sobre el grafo ponderado CO_PURCHASED."""
        nodes = sorted(self.products.keys())
        if not nodes:
            self.modularity_q = 0.0
            return {}, 0.0

        adj: dict[str, dict[str, float]] = {n: {} for n in nodes}
        degree: dict[str, float] = {n: 0.0 for n in nodes}
        two_m = 0.0
        for e in self.copurchase_edges:
            w = float(e.weight)
            adj[e.product_a][e.product_b] = w
            adj[e.product_b][e.product_a] = w
            degree[e.product_a] += w
            degree[e.product_b] += w
            two_m += 2.0 * w

        if two_m <= 0.0:
            comm = {n: idx for idx, n in enumerate(nodes)}
            for pid, cid in comm.items():
                self.products[pid].louvain_community = cid
            self.modularity_q = 0.0
            return comm, 0.0

        # Fase 1 Louvain: cada nodo inicia en su propia comunidad y se mueve a la de máxima ganancia ΔQ
        comm: dict[str, int] = {n: idx for idx, n in enumerate(nodes)}
        tot_weight: dict[int, float] = {idx: degree[n] for idx, n in enumerate(nodes)}

        for _ in range(30):
            moved = False
            for node in nodes:
                cur_c = comm[node]
                k_i = degree[node]
                if k_i == 0.0:
                    continue

                # Peso de aristas de `node` hacia cada comunidad vecina
                neigh_comm_w: dict[int, float] = defaultdict(float)
                for nb, w in adj[node].items():
                    neigh_comm_w[comm[nb]] += w

                # Retirar temporalmente `node` de su comunidad actual
                tot_weight[cur_c] -= k_i
                k_i_in_cur = neigh_comm_w.get(cur_c, 0.0)

                best_c = cur_c
                best_gain = 0.0
                for cand_c in sorted(neigh_comm_w.keys()):
                    k_i_in = neigh_comm_w[cand_c]
                    # Ganancia de modularidad relativa al retiro de cur_c
                    gain = (k_i_in - k_i_in_cur) - resolution * (
                        (tot_weight[cand_c] * k_i - tot_weight[cur_c] * k_i) / two_m
                    )
                    if gain > best_gain + 1e-12:
                        best_gain = gain
                        best_c = cand_c

                comm[node] = best_c
                tot_weight[best_c] += k_i
                if best_c != cur_c:
                    moved = True
            if not moved:
                break

        # Renumerar comunidades de forma determinística (0..K-1 ordenadas por tamaño descendente)
        members: dict[int, list[str]] = defaultdict(list)
        for pid, c in comm.items():
            members[c].append(pid)
        ordered_groups = sorted(members.values(), key=lambda g: (-len(g), min(g)))
        remap: dict[str, int] = {}
        for new_cid, grp in enumerate(ordered_groups):
            for pid in grp:
                remap[pid] = new_cid
                self.products[pid].louvain_community = new_cid

        # Calcular modularidad exacta Q = (1/2m) * sum_{i,j} [A_ij - gamma * k_i*k_j / 2m] * delta(c_i, c_j)
        q_sum = 0.0
        comm_degree: dict[int, float] = defaultdict(float)
        comm_internal: dict[int, float] = defaultdict(float)
        for n in nodes:
            c = remap[n]
            comm_degree[c] += degree[n]
            for nb, w in adj[n].items():
                if remap[nb] == c:
                    comm_internal[c] += w
        for c in comm_degree:
            q_sum += (comm_internal[c] / two_m) - resolution * ((comm_degree[c] / two_m) ** 2)
        self.modularity_q = round(q_sum, 4)
        return remap, self.modularity_q

    def compute_weighted_pagerank(self, damping: float = 0.85, max_iter: int = 40) -> dict[str, float]:
        """Calcula centralidad PageRank ponderada sobre CO_PURCHASED para detectar productos ancla."""
        nodes = sorted(self.products.keys())
        n = len(nodes)
        if n == 0:
            return {}

        adj: dict[str, dict[str, float]] = {u: {} for u in nodes}
        out_sum: dict[str, float] = {u: 0.0 for u in nodes}
        for e in self.copurchase_edges:
            w = float(e.weight)
            adj[e.product_a][e.product_b] = w
            adj[e.product_b][e.product_a] = w
            out_sum[e.product_a] += w
            out_sum[e.product_b] += w

        scores = {u: 1.0 / n for u in nodes}
        base = (1.0 - damping) / n
        for _ in range(max_iter):
            dangling = sum(scores[u] for u in nodes if out_sum[u] == 0.0)
            new_scores: dict[str, float] = {}
            diff = 0.0
            for u in nodes:
                incoming = 0.0
                for nb, w in adj[u].items():
                    incoming += scores[nb] * (w / out_sum[nb])
                val = base + damping * (incoming + dangling / n)
                new_scores[u] = val
                diff += abs(val - scores[u])
            scores = new_scores
            if diff < 1e-7:
                break

        for pid, sc in scores.items():
            self.products[pid].pagerank_score = round(sc, 6)
        return {pid: round(sc, 6) for pid, sc in scores.items()}

    def recommend_for_customer(self, customer_id: str, *, top_k: int = 5) -> list[RecommendationItem]:
        """Recomendaciones híbridas Top-N explicables: (1) Jaccard normalizado, (2) Cross-Sell CO_PURCHASED, (3) PageRank hub (cold-start)."""
        if not customer_id or top_k <= 0 or not self.products:
            return []
        already_bought = self.customer_products.get(customer_id, set())
        recs: list[RecommendationItem] = []
        chosen_pids: set[str] = set()

        # Etapa 1: Colaborativa Jaccard (pares distintos SIMILAR_TO, score normalizado en (0, 1])
        peers = self.customer_similarity.get(customer_id, [])
        total_peer_sim = sum(sim for _, sim in peers)
        if total_peer_sim > 0.0:
            candidate_scores: dict[str, float] = defaultdict(float)
            candidate_peers: dict[str, int] = defaultdict(int)
            for peer_id, sim in peers:
                for pid in self.customer_products.get(peer_id, set()):
                    if pid in already_bought:
                        continue
                    candidate_scores[pid] += sim
                    candidate_peers[pid] += 1

            ranked_collab = sorted(
                candidate_scores.items(),
                key=lambda kv: (
                    -(kv[1] / total_peer_sim),
                    -candidate_peers[kv[0]],
                    -self.products[kv[0]].pagerank_score,
                    kv[0],
                ),
            )[:top_k]
            for pid, raw_sum in ranked_collab:
                prod = self.products[pid]
                recs.append(
                    RecommendationItem(
                        customer_id=customer_id,
                        product_id=pid,
                        product_name=prod.product_name,
                        category=prod.category,
                        recommendation_score=round(raw_sum / total_peer_sim, 4),
                        supporting_peers=candidate_peers[pid],
                        community_id=prod.louvain_community,
                        pagerank_score=round(prod.pagerank_score, 4),
                        recommendation_reason="collaborative_jaccard",
                    )
                )
                chosen_pids.add(pid)

        # Etapa 2: Cross-Sell por CO_PURCHASED desde la canasta propia del cliente (completa huecos hasta top_k)
        if len(recs) < top_k and already_bought and self.copurchase_edges:
            cp_weights: dict[str, float] = defaultdict(float)
            cp_anchors: dict[str, int] = defaultdict(int)
            for edge in self.copurchase_edges:
                if edge.product_a in already_bought and edge.product_b not in already_bought and edge.product_b not in chosen_pids:
                    cp_weights[edge.product_b] += float(edge.weight)
                    cp_anchors[edge.product_b] += 1
                elif edge.product_b in already_bought and edge.product_a not in already_bought and edge.product_a not in chosen_pids:
                    cp_weights[edge.product_a] += float(edge.weight)
                    cp_anchors[edge.product_a] += 1

            remaining = top_k - len(recs)
            ranked_cp = sorted(
                cp_weights.items(),
                key=lambda kv: (
                    -(kv[1] / (kv[1] + 10.0)),
                    -cp_anchors[kv[0]],
                    -self.products[kv[0]].pagerank_score,
                    kv[0],
                ),
            )[:remaining]
            for pid, weight_sum in ranked_cp:
                prod = self.products[pid]
                recs.append(
                    RecommendationItem(
                        customer_id=customer_id,
                        product_id=pid,
                        product_name=prod.product_name,
                        category=prod.category,
                        recommendation_score=round(weight_sum / (weight_sum + 10.0), 4),
                        supporting_peers=cp_anchors[pid],
                        community_id=prod.louvain_community,
                        pagerank_score=round(prod.pagerank_score, 4),
                        recommendation_reason="copurchase_cross_sell",
                    )
                )
                chosen_pids.add(pid)

        # Etapa 3: Fallback Cold-Start por PageRank hub (solo productos aún no comprados)
        if len(recs) < top_k:
            remaining = top_k - len(recs)
            candidates = [
                p
                for pid, p in self.products.items()
                if pid not in already_bought and pid not in chosen_pids
            ]
            candidates.sort(key=lambda p: (-p.pagerank_score, p.product_id))
            for prod in candidates[:remaining]:
                recs.append(
                    RecommendationItem(
                        customer_id=customer_id,
                        product_id=prod.product_id,
                        product_name=prod.product_name,
                        category=prod.category,
                        recommendation_score=round(prod.pagerank_score, 4),
                        supporting_peers=0,
                        community_id=prod.louvain_community,
                        pagerank_score=round(prod.pagerank_score, 4),
                        recommendation_reason="pagerank_popular_hub",
                    )
                )
                chosen_pids.add(prod.product_id)

        return recs

    def summary_counts(self) -> dict[str, int]:
        contains_edges = sum(len(prods) for prods in self.order_products.values())
        unique_sim_pairs = {
            (min(u, v), max(u, v))
            for u, neighbors in self.customer_similarity.items()
            for v, _score in neighbors
            if u != v
        }
        return {
            "customers": len(self.customers),
            "orders": len(self.orders),
            "products": len(self.products),
            "categories": len(self.categories),
            "stores": len(self.stores),
            "contains_edges": contains_edges,
            "copurchase_edges": len(self.copurchase_edges),
            "similarity_edges": len(unique_sim_pairs),
        }
