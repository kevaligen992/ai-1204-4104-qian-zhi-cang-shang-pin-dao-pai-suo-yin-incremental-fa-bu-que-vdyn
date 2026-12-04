"""Multi-field BM25 scoring, freshness decay, rank fusion (TRAP-50), and empty-hit handling (TRAP-43)."""

from __future__ import annotations

import math
from typing import Any

from fresh_index_ledger.core.epoch_db import parse_iso_utc

from .contracts import FusionScoreBreakdown, ScoredSkuHit


def compute_freshness_score(
    event_ts: str,
    query_ts: str,
    shelf_life_minutes: int,
    half_life_hours: float,
) -> float:
    """Compute bounded [0, 1] freshness score blending update recency and shelf-life vitality."""
    q_dt = parse_iso_utc(query_ts)
    ev_dt = parse_iso_utc(event_ts)
    age_hours = max(0.0, (q_dt - ev_dt).total_seconds() / 3600.0)
    hl = max(half_life_hours, 0.25)
    recency_factor = math.exp(-math.log(2.0) * age_hours / hl)
    shelf_factor = min(1.0, max(0.0, shelf_life_minutes / 4320.0))
    blended = 0.65 * recency_factor + 0.35 * shelf_factor
    return round(min(1.0, max(0.0, blended)), 6)


def _doc_is_active_at(doc: dict[str, Any], query_ts: str) -> bool:
    """Half-open effective window check [effective_start_ts, effective_end_ts) at query_ts."""
    instant = parse_iso_utc(query_ts)
    start_dt = parse_iso_utc(str(doc["effective_start_ts"]))
    end_dt = parse_iso_utc(str(doc["effective_end_ts"]))
    return start_dt <= instant < end_dt


def _collect_fallback_skus(
    documents: dict[str, dict[str, Any]],
    revoked_skus: frozenset[str],
    query_ts: str,
    half_life_hours: float,
    limit: int = 3,
) -> tuple[str, ...]:
    """Select top sellable fresh SKUs as non-hit fallback suggestions on zero-relevant queries."""
    candidates: list[tuple[float, str]] = []
    for sku_id, doc in documents.items():
        if sku_id in revoked_skus:
            continue
        if int(doc.get("stock_qty", 0)) <= 0:
            continue
        if not _doc_is_active_at(doc, query_ts):
            continue
        fresh = compute_freshness_score(
            event_ts=str(doc["event_ts"]),
            query_ts=query_ts,
            shelf_life_minutes=int(doc.get("shelf_life_minutes", 0)),
            half_life_hours=half_life_hours,
        )
        candidates.append((fresh, sku_id))
    candidates.sort(key=lambda pair: (-pair[0], pair[1]))
    return tuple(sku_id for _, sku_id in candidates[:limit])


def score_and_fuse_segment(
    segment_payload: dict[str, Any],
    query_tokens: list[str],
    revoked_skus: frozenset[str],
    query_ts: str,
    top_k: int,
    config: dict[str, Any],
    category_filter: str | None = None,
) -> tuple[tuple[ScoredSkuHit, ...], str | None, int, int, tuple[str, ...]]:
    """Run multi-field BM25 + freshness rank fusion (TRAP-50) with calibrated empty-hit diagnostics (TRAP-43)."""
    bm25_cfg = config.get("bm25", {})
    fusion_cfg = config.get("fusion", {})
    k1 = float(bm25_cfg.get("k1", 1.4))
    b = float(bm25_cfg.get("b", 0.72))
    field_weights: dict[str, float] = {
        str(k): float(v) for k, v in bm25_cfg.get("field_weights", {}).items()
    }
    w_bm25 = float(fusion_cfg.get("bm25_weight", 0.62))
    w_fresh = float(fusion_cfg.get("freshness_weight", 0.23))
    w_rrf = float(fusion_cfg.get("rrf_weight", 0.15))
    rrf_k = max(1, int(fusion_cfg.get("rrf_k", 30)))
    half_life_hours = float(fusion_cfg.get("half_life_hours", 18.0))
    min_floor = float(fusion_cfg.get("min_relevance_floor", 0.08))

    documents: dict[str, dict[str, Any]] = segment_payload.get("documents", {})
    inverted_index: dict[str, dict[str, Any]] = segment_payload.get("inverted_index", {})
    avg_lengths: dict[str, float] = segment_payload.get("avg_field_lengths", {})

    unique_tokens = list(dict.fromkeys(tok for tok in query_tokens if tok))
    if not unique_tokens:
        fallbacks = _collect_fallback_skus(documents, revoked_skus, query_ts, half_life_hours)
        return (), "EMPTY_QUERY_TOKENS", 0, 0, fallbacks

    raw_bm25_by_sku: dict[str, float] = {}
    matched_terms_by_sku: dict[str, set[str]] = {}
    suppressed_revoked: set[str] = set()
    suppressed_window: set[str] = set()

    for token in unique_tokens:
        entry = inverted_index.get(token)
        if not entry:
            continue
        idf = float(entry.get("idf", 0.0))
        postings_map: dict[str, list[dict[str, Any]]] = entry.get("postings", {})
        for field_name, posting_list in postings_map.items():
            weight = field_weights.get(field_name, 1.0)
            avgdl = max(float(avg_lengths.get(field_name, 1.0)), 1.0)
            for item in posting_list:
                sku_id = str(item["sku_id"])
                doc = documents.get(sku_id)
                if doc is None:
                    continue
                if sku_id in revoked_skus:
                    suppressed_revoked.add(sku_id)
                    continue
                if int(doc.get("stock_qty", 0)) <= 0 or not _doc_is_active_at(doc, query_ts):
                    suppressed_window.add(sku_id)
                    continue
                if category_filter and str(doc.get("category", "")).strip() != category_filter.strip():
                    continue
                tf = float(item["tf"])
                flen = float(item["field_len"])
                denom = tf + k1 * (1.0 - b + b * (flen / avgdl))
                term_score = idf * ((tf * (k1 + 1.0)) / denom) if denom > 0.0 else 0.0
                raw_bm25_by_sku[sku_id] = raw_bm25_by_sku.get(sku_id, 0.0) + weight * term_score
                matched_terms_by_sku.setdefault(sku_id, set()).add(token)

    if not raw_bm25_by_sku:
        fallbacks = _collect_fallback_skus(documents, revoked_skus, query_ts, half_life_hours)
        if suppressed_revoked or suppressed_window:
            return (), "ALL_MATCHES_REVOKED_OR_EXPIRED", len(suppressed_revoked), len(suppressed_window), fallbacks
        return (), "NO_MATCHING_POSTINGS", 0, 0, fallbacks

    freshness_by_sku: dict[str, float] = {}
    norm_bm25_by_sku: dict[str, float] = {}
    for sku_id, raw_score in raw_bm25_by_sku.items():
        doc = documents[sku_id]
        norm_bm25_by_sku[sku_id] = round(raw_score / (raw_score + 2.5), 6) if raw_score > 0.0 else 0.0
        freshness_by_sku[sku_id] = compute_freshness_score(
            event_ts=str(doc["event_ts"]),
            query_ts=query_ts,
            shelf_life_minutes=int(doc.get("shelf_life_minutes", 0)),
            half_life_hours=half_life_hours,
        )

    bm25_order = sorted(raw_bm25_by_sku.keys(), key=lambda s: (-norm_bm25_by_sku[s], s))
    fresh_order = sorted(raw_bm25_by_sku.keys(), key=lambda s: (-freshness_by_sku[s], s))
    bm25_rank = {sku: idx + 1 for idx, sku in enumerate(bm25_order)}
    fresh_rank = {sku: idx + 1 for idx, sku in enumerate(fresh_order)}
    max_rrf = 2.0 / float(rrf_k + 1)

    weight_sum = w_bm25 + w_fresh + w_rrf
    if weight_sum <= 0.0:
        w_bm25, w_fresh, w_rrf, weight_sum = 0.62, 0.23, 0.15, 1.0

    scored_hits: list[ScoredSkuHit] = []
    for sku_id in raw_bm25_by_sku:
        norm_bm25 = norm_bm25_by_sku[sku_id]
        if norm_bm25 < min_floor:
            continue
        fresh = freshness_by_sku[sku_id]
        raw_rrf = (1.0 / (rrf_k + bm25_rank[sku_id])) + (1.0 / (rrf_k + fresh_rank[sku_id]))
        norm_rrf = round(min(1.0, raw_rrf / max_rrf), 6)
        final = round((w_bm25 * norm_bm25 + w_fresh * fresh + w_rrf * norm_rrf) / weight_sum, 6)
        doc = documents[sku_id]
        breakdown = FusionScoreBreakdown(
            raw_bm25=round(raw_bm25_by_sku[sku_id], 6),
            normalized_bm25=norm_bm25,
            freshness_score=fresh,
            rrf_score=norm_rrf,
            final_score=final,
            matched_terms=tuple(sorted(matched_terms_by_sku.get(sku_id, ()))),
        )
        scored_hits.append(
            ScoredSkuHit(
                sku_id=sku_id,
                sku_code=str(doc["sku_code"]),
                title=str(doc["title"]),
                category=str(doc["category"]),
                price_cents=int(doc["price_cents"]),
                stock_qty=int(doc["stock_qty"]),
                shelf_life_minutes=int(doc["shelf_life_minutes"]),
                score=breakdown,
            )
        )

    if not scored_hits:
        fallbacks = _collect_fallback_skus(documents, revoked_skus, query_ts, half_life_hours)
        return (), "BELOW_RELEVANCE_FLOOR", len(suppressed_revoked), len(suppressed_window), fallbacks

    scored_hits.sort(
        key=lambda hit: (
            -hit.score.final_score,
            -hit.score.normalized_bm25,
            -hit.score.freshness_score,
            hit.sku_id,
        )
    )
    bounded_k = max(1, int(top_k))
    return (
        tuple(scored_hits[:bounded_k]),
        None,
        len(suppressed_revoked),
        len(suppressed_window),
        (),
    )
