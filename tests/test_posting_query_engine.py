"""Unit tests for M6 posting_query_engine covering empty-hit handling (TRAP-43), rank fusion (TRAP-50), and cache invalidation (TRAP-54)."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.core.epoch_db import EpochLedgerStore
from fresh_index_ledger.depot_delta_ingest.contracts import EffectiveWindow, SkuDeltaEvent
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.posting_query_engine.contracts import DepotSearchRequest
from fresh_index_ledger.posting_query_engine.service import PostingQueryService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService


def _sku(
    sku_id: str,
    title: str,
    event_ts: str,
    shelf_life: int,
    category: str = "低温乳品",
    tags: tuple[str, ...] = ("鲜奶", "冷链"),
    end_ts: str = "2026-12-04T20:00:00Z",
) -> SkuDeltaEvent:
    return SkuDeltaEvent(
        event_id=f"ev-{sku_id}",
        depot_id="SH-PD-07",
        sku_id=sku_id,
        sku_code=sku_id,
        op="upsert",
        sequence_no=1,
        title=title,
        category=category,
        tags=tags,
        price_cents=1990,
        stock_qty=24,
        shelf_life_minutes=shelf_life,
        event_ts=event_ts,
        price_effective_ts=event_ts,
        window=EffectiveWindow("2026-12-04T08:00:00Z", end_ts),
    )


class TestPostingQueryEngine(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments")
        self.segmenter = InvertedSegmentService(self.store)
        self.activator = EpochActivatorService(self.store)
        self.revoker = StockoutRevokerService(self.store)
        self.engine = PostingQueryService(self.store)

        deltas = (
            _sku("SKU-MILK-FRESH", "低温鲜牛奶 950ml 牧场直达", "2026-12-04T11:55:00Z", 4320),
            _sku("SKU-MILK-OLD", "低温鲜牛奶 950ml 牧场直达", "2026-12-03T06:00:00Z", 720),
            _sku("SKU-BERRY", "丹东红颜草莓 300g", "2026-12-04T11:50:00Z", 1440, category="时令水果", tags=("草莓",), end_ts="2026-12-04T13:00:00Z"),
        )
        seg = self.segmenter.build_segment(
            SegmentBuildRequest("SH-PD-07", "ep-1", "2026-12-04T12:00:00Z", deltas)
        ).manifest
        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", seg.segment_id, "2026-12-04T08:00:00Z", "2026-12-04T16:00:00Z", 0, "2026-12-04T12:00:00Z")
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_bm25_and_freshness_rank_fusion_calibrated_and_prefers_fresher_sku(self) -> None:
        """TRAP-50: normalized BM25 + freshness + RRF keeps scores in [0, 1] and ranks fresher identical SKU first."""
        resp = self.engine.search_depot(
            DepotSearchRequest("SH-PD-07", "低温鲜牛奶", "2026-12-04T12:05:00Z")
        )
        self.assertFalse(resp.empty_hit)
        self.assertEqual([h.sku_id for h in resp.hits], ["SKU-MILK-FRESH", "SKU-MILK-OLD"])
        for hit in resp.hits:
            self.assertTrue(0.0 <= hit.score.normalized_bm25 < 1.0)
            self.assertTrue(0.0 <= hit.score.freshness_score <= 1.0)
            self.assertTrue(0.0 <= hit.score.rrf_score <= 1.0)
            self.assertTrue(0.0 <= hit.score.final_score <= 1.0)
            self.assertFalse(math.isnan(hit.score.final_score))
        self.assertGreater(resp.hits[0].score.freshness_score, resp.hits[1].score.freshness_score)

    def test_zero_hit_query_returns_calibrated_empty_response_and_fallbacks(self) -> None:
        """TRAP-43: unmatched query returns empty_hit=True, explicit reason, and sellable fallback SKUs."""
        resp = self.engine.search_depot(
            DepotSearchRequest("SH-PD-07", "波士顿龙虾礼盒", "2026-12-04T12:05:00Z")
        )
        self.assertTrue(resp.empty_hit)
        self.assertEqual(resp.zero_relevant_reason, "NO_MATCHING_POSTINGS")
        self.assertEqual(len(resp.hits), 0)
        self.assertGreater(len(resp.fallback_skus), 0)

    def test_blank_punctuation_query_returns_empty_query_tokens(self) -> None:
        """TRAP-43: empty or symbol-only query avoids errors and reports EMPTY_QUERY_TOKENS."""
        resp = self.engine.search_depot(
            DepotSearchRequest("SH-PD-07", "   !!!---  ", "2026-12-04T12:05:00Z")
        )
        self.assertTrue(resp.empty_hit)
        self.assertEqual(resp.zero_relevant_reason, "EMPTY_QUERY_TOKENS")
        self.assertEqual(resp.query_tokens, ())

    def test_all_matching_skus_revoked_reports_revoked_empty_reason(self) -> None:
        """TRAP-43 & TRAP-54: revoking matched SKU invalidates cached result and returns ALL_MATCHES_REVOKED_OR_EXPIRED."""
        req = DepotSearchRequest("SH-PD-07", "红颜草莓", "2026-12-04T12:10:00Z")
        before = self.engine.search_depot(req)
        self.assertEqual([h.sku_id for h in before.hits], ["SKU-BERRY"])

        self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "rev-berry",
                    "sku_id": "SKU-BERRY",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "ORD-77",
                    "sequence_no": 10,
                    "reported_ts": "2026-12-04T12:12:00Z",
                }
            ],
        )
        after = self.engine.search_depot(req)
        self.assertFalse(after.cache_hit)
        self.assertTrue(after.empty_hit)
        self.assertEqual(after.zero_relevant_reason, "ALL_MATCHES_REVOKED_OR_EXPIRED")
        self.assertEqual(after.suppressed_revoked_count, 1)

    def test_half_open_end_boundary_excludes_expired_sku_at_query_time(self) -> None:
        """TRAP-23: SKU with effective_end_ts=13:00 is visible at 12:59:59 and excluded at 13:00:00."""
        inside = self.engine.search_depot(
            DepotSearchRequest("SH-PD-07", "红颜草莓", "2026-12-04T12:59:59Z", use_cache=False)
        )
        at_end = self.engine.search_depot(
            DepotSearchRequest("SH-PD-07", "红颜草莓", "2026-12-04T13:00:00Z", use_cache=False)
        )
        self.assertEqual(len(inside.hits), 1)
        self.assertTrue(at_end.empty_hit)
        self.assertEqual(at_end.suppressed_window_count, 1)

    def test_category_filter_and_cache_hit_behavior(self) -> None:
        """Category filter scopes hits cleanly and repeated identical query serves from fingerprint cache."""
        req = DepotSearchRequest("SH-PD-07", "鲜", "2026-12-04T12:10:00Z", category_filter="时令水果")
        first = self.engine.search_depot(req)
        second = self.engine.search_depot(req)
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)
        self.assertEqual(first.fingerprint, second.fingerprint)
        self.assertTrue(all(h.category == "时令水果" for h in first.hits))


if __name__ == "__main__":
    unittest.main()
