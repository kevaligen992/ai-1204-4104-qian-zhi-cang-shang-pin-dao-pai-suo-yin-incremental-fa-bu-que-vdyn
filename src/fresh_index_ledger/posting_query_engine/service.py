"""Service facade for fingerprint-guarded depot search with SQLite cache integration."""

from __future__ import annotations

import json
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    LedgerError,
    canonical_sha256,
    format_iso_utc,
    parse_iso_utc,
)
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService

from .bm25_freshness_ranker import score_and_fuse_segment
from .contracts import (
    DepotSearchRequest,
    DepotSearchResponse,
    FusionScoreBreakdown,
    ScoredSkuHit,
)


class PostingQueryService:
    """Executes multi-field BM25 + freshness queries against live depot epochs with cache validation."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store
        self._epochs = EpochActivatorService(store)
        self._segments = InvertedSegmentService(store)
        self._revoker = StockoutRevokerService(store)

    def _build_cache_key(self, request: DepotSearchRequest, norm_query_ts: str) -> str:
        return canonical_sha256(
            {
                "query": request.query.strip().lower(),
                "query_ts": norm_query_ts,
                "top_k": request.top_k,
                "category_filter": request.category_filter or "",
            }
        )[:24]

    def _lookup_cache(
        self,
        depot_id: str,
        cache_key: str,
        epoch_id: str,
        tombstone_version: int,
        cache_generation: int,
        fingerprint: str,
    ) -> dict[str, Any] | None:
        with self.store.read_session() as conn:
            row = conn.execute(
                """
                SELECT payload_json
                FROM query_cache_registry
                WHERE depot_id = ?
                  AND cache_key = ?
                  AND epoch_id = ?
                  AND tombstone_version = ?
                  AND cache_generation = ?
                  AND fingerprint = ?
                """,
                (depot_id, cache_key, epoch_id, tombstone_version, cache_generation, fingerprint),
            ).fetchone()
        if row is None:
            return None
        return json.loads(row["payload_json"])

    def _store_cache(
        self,
        depot_id: str,
        cache_key: str,
        epoch_id: str,
        tombstone_version: int,
        cache_generation: int,
        fingerprint: str,
        response: DepotSearchResponse,
        stored_ts: str,
    ) -> None:
        serialized = json.dumps(response.to_dict(), ensure_ascii=False, sort_keys=True)
        with self.store.write_transaction() as conn:
            conn.execute(
                """
                INSERT INTO query_cache_registry (
                    depot_id, cache_key, epoch_id, tombstone_version,
                    cache_generation, fingerprint, payload_json, stored_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(depot_id, cache_key) DO UPDATE SET
                    epoch_id = excluded.epoch_id,
                    tombstone_version = excluded.tombstone_version,
                    cache_generation = excluded.cache_generation,
                    fingerprint = excluded.fingerprint,
                    payload_json = excluded.payload_json,
                    stored_ts = excluded.stored_ts
                """,
                (
                    depot_id,
                    cache_key,
                    epoch_id,
                    tombstone_version,
                    cache_generation,
                    fingerprint,
                    serialized,
                    stored_ts,
                ),
            )

    @staticmethod
    def _hydrate_cached_response(payload: dict[str, Any]) -> DepotSearchResponse:
        hits = tuple(
            ScoredSkuHit(
                sku_id=item["sku_id"],
                sku_code=item["sku_code"],
                title=item["title"],
                category=item["category"],
                price_cents=int(item["price_cents"]),
                stock_qty=int(item["stock_qty"]),
                shelf_life_minutes=int(item["shelf_life_minutes"]),
                score=FusionScoreBreakdown(
                    raw_bm25=float(item["score"]["raw_bm25"]),
                    normalized_bm25=float(item["score"]["normalized_bm25"]),
                    freshness_score=float(item["score"]["freshness_score"]),
                    rrf_score=float(item["score"]["rrf_score"]),
                    final_score=float(item["score"]["final_score"]),
                    matched_terms=tuple(item["score"]["matched_terms"]),
                ),
            )
            for item in payload.get("hits", [])
        )
        return DepotSearchResponse(
            depot_id=payload["depot_id"],
            epoch_id=payload["epoch_id"],
            segment_id=payload["segment_id"],
            fingerprint=payload["fingerprint"],
            cache_generation=int(payload["cache_generation"]),
            cache_hit=True,
            query=payload["query"],
            query_tokens=tuple(payload.get("query_tokens", ())),
            hits=hits,
            empty_hit=bool(payload["empty_hit"]),
            zero_relevant_reason=payload.get("zero_relevant_reason"),
            suppressed_revoked_count=int(payload.get("suppressed_revoked_count", 0)),
            suppressed_window_count=int(payload.get("suppressed_window_count", 0)),
            fallback_skus=tuple(payload.get("fallback_skus", ())),
        )

    def search_depot(self, request: DepotSearchRequest) -> DepotSearchResponse:
        """Query the depot's active epoch, respecting tombstones and rollback cache invalidation."""
        norm_ts = format_iso_utc(parse_iso_utc(request.query_ts))
        pointer = self._epochs.get_active_pointer(request.depot_id)
        if pointer is None:
            raise LedgerError(f"No active epoch available for depot {request.depot_id}")

        cache_key = self._build_cache_key(request, norm_ts)
        if request.use_cache:
            cached = self._lookup_cache(
                depot_id=request.depot_id,
                cache_key=cache_key,
                epoch_id=pointer.active_epoch_id,
                tombstone_version=pointer.tombstone_version,
                cache_generation=pointer.cache_generation,
                fingerprint=pointer.fingerprint,
            )
            if cached is not None:
                return self._hydrate_cached_response(cached)

        segment_payload = self._segments.load_segment_payload(pointer.active_segment_id)
        tombstone_set = self._revoker.get_active_tombstones(request.depot_id, pointer.active_epoch_id)
        query_tokens = InvertedSegmentService.tokenize_query_text(request.query)

        hits, zero_reason, revoked_cnt, window_cnt, fallbacks = score_and_fuse_segment(
            segment_payload=segment_payload,
            query_tokens=query_tokens,
            revoked_skus=tombstone_set.revoked_sku_ids,
            query_ts=norm_ts,
            top_k=request.top_k,
            config=self.store.config,
            category_filter=request.category_filter,
        )
        response = DepotSearchResponse(
            depot_id=request.depot_id,
            epoch_id=pointer.active_epoch_id,
            segment_id=pointer.active_segment_id,
            fingerprint=pointer.fingerprint,
            cache_generation=pointer.cache_generation,
            cache_hit=False,
            query=request.query,
            query_tokens=tuple(query_tokens),
            hits=hits,
            empty_hit=len(hits) == 0,
            zero_relevant_reason=zero_reason,
            suppressed_revoked_count=revoked_cnt,
            suppressed_window_count=window_cnt,
            fallback_skus=fallbacks,
        )
        if request.use_cache:
            self._store_cache(
                depot_id=request.depot_id,
                cache_key=cache_key,
                epoch_id=pointer.active_epoch_id,
                tombstone_version=pointer.tombstone_version,
                cache_generation=pointer.cache_generation,
                fingerprint=pointer.fingerprint,
                response=response,
                stored_ts=norm_ts,
            )
        return response
