"""Public contracts for front-depot BM25 + freshness rank-fusion search queries."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class DepotSearchRequest:
    """Query request targeting a specific front depot's active inverted segment."""

    depot_id: str
    query: str
    query_ts: str
    top_k: int = 10
    category_filter: str | None = None
    use_cache: bool = True


@dataclass(frozen=True)
class FusionScoreBreakdown:
    """Decomposed multi-field BM25, freshness decay, and RRF rank-fusion scores."""

    raw_bm25: float
    normalized_bm25: float
    freshness_score: float
    rrf_score: float
    final_score: float
    matched_terms: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "raw_bm25": self.raw_bm25,
            "normalized_bm25": self.normalized_bm25,
            "freshness_score": self.freshness_score,
            "rrf_score": self.rrf_score,
            "final_score": self.final_score,
            "matched_terms": list(self.matched_terms),
        }


@dataclass(frozen=True)
class ScoredSkuHit:
    """Single ranked sellable SKU returned from a front-depot inverted segment."""

    sku_id: str
    sku_code: str
    title: str
    category: str
    price_cents: int
    stock_qty: int
    shelf_life_minutes: int
    score: FusionScoreBreakdown

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_id": self.sku_id,
            "sku_code": self.sku_code,
            "title": self.title,
            "category": self.category,
            "price_cents": self.price_cents,
            "stock_qty": self.stock_qty,
            "shelf_life_minutes": self.shelf_life_minutes,
            "score": self.score.to_dict(),
        }


@dataclass(frozen=True)
class DepotSearchResponse:
    """Search response with epoch fingerprint provenance, cache status, and empty-hit diagnostics."""

    depot_id: str
    epoch_id: str
    segment_id: str
    fingerprint: str
    cache_generation: int
    cache_hit: bool
    query: str
    query_tokens: tuple[str, ...]
    hits: tuple[ScoredSkuHit, ...]
    empty_hit: bool
    zero_relevant_reason: str | None
    suppressed_revoked_count: int
    suppressed_window_count: int
    fallback_skus: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "segment_id": self.segment_id,
            "fingerprint": self.fingerprint,
            "cache_generation": self.cache_generation,
            "cache_hit": self.cache_hit,
            "query": self.query,
            "query_tokens": list(self.query_tokens),
            "hit_count": len(self.hits),
            "hits": [hit.to_dict() for hit in self.hits],
            "empty_hit": self.empty_hit,
            "zero_relevant_reason": self.zero_relevant_reason,
            "suppressed_revoked_count": self.suppressed_revoked_count,
            "suppressed_window_count": self.suppressed_window_count,
            "fallback_skus": list(self.fallback_skus),
        }
