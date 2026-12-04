"""Unit tests for M5 shard_rollback covering atomic revert and cache/fingerprint invalidation (TRAP-54)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    RollbackTargetError,
    SegmentIntegrityError,
    StaleEpochCommitError,
)
from fresh_index_ledger.depot_delta_ingest.contracts import EffectiveWindow, SkuDeltaEvent
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.posting_query_engine.contracts import DepotSearchRequest
from fresh_index_ledger.posting_query_engine.service import PostingQueryService
from fresh_index_ledger.shard_rollback.contracts import RollbackDirective
from fresh_index_ledger.shard_rollback.service import ShardRollbackService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService


class TestShardRollback(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments")
        self.segmenter = InvertedSegmentService(self.store)
        self.activator = EpochActivatorService(self.store)
        self.revoker = StockoutRevokerService(self.store)
        self.rollback = ShardRollbackService(self.store)
        self.query_engine = PostingQueryService(self.store)

        d1 = SkuDeltaEvent(
            event_id="e1",
            depot_id="SH-PD-07",
            sku_id="SKU-MILK-1",
            sku_code="MLK1",
            op="upsert",
            sequence_no=1,
            title="低温鲜牛奶 950ml",
            category="低温乳品",
            tags=("鲜奶",),
            price_cents=1990,
            stock_qty=20,
            shelf_life_minutes=4320,
            event_ts="2026-12-04T07:50:00Z",
            price_effective_ts="2026-12-04T07:50:00Z",
            window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T20:00:00Z"),
        )
        d2 = SkuDeltaEvent(
            event_id="e2",
            depot_id="SH-PD-07",
            sku_id="SKU-MILK-2",
            sku_code="MLK2",
            op="upsert",
            sequence_no=2,
            title="娟姗低温鲜牛奶 780ml",
            category="低温乳品",
            tags=("鲜奶", "新品"),
            price_cents=2690,
            stock_qty=18,
            shelf_life_minutes=3600,
            event_ts="2026-12-04T11:50:00Z",
            price_effective_ts="2026-12-04T11:50:00Z",
            window=EffectiveWindow("2026-12-04T12:00:00Z", "2026-12-04T20:00:00Z"),
        )
        self.seg1 = self.segmenter.build_segment(
            SegmentBuildRequest("SH-PD-07", "ep-1", "2026-12-04T08:00:00Z", (d1,))
        ).manifest
        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", self.seg1.segment_id, "2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z", 0, "2026-12-04T08:00:00Z")
        )
        self.seg2 = self.segmenter.build_segment(
            SegmentBuildRequest("SH-PD-07", "ep-2", "2026-12-04T12:00:00Z", (d2,), parent_segment_id=self.seg1.segment_id)
        ).manifest
        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-2", self.seg2.segment_id, "2026-12-04T12:00:00Z", "2026-12-04T16:00:00Z", 1, "2026-12-04T12:00:00Z")
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_rollback_invalidates_cached_queries_and_rotates_fingerprint(self) -> None:
        """TRAP-54: rollback purges query cache entries, bumps cache_generation, and prevents stale hits."""
        req = DepotSearchRequest("SH-PD-07", "鲜牛奶", "2026-12-04T12:15:00Z")
        warm1 = self.query_engine.search_depot(req)
        warm2 = self.query_engine.search_depot(req)
        self.assertFalse(warm1.cache_hit)
        self.assertTrue(warm2.cache_hit)
        self.assertEqual(len(warm2.hits), 2)

        receipt = self.rollback.rollback_depot(
            RollbackDirective(
                depot_id="SH-PD-07",
                reason="bad_pricing_batch",
                executed_ts="2026-12-04T12:20:00Z",
            )
        )
        self.assertEqual(receipt.from_epoch_id, "ep-2")
        self.assertEqual(receipt.to_epoch_id, "ep-1")
        self.assertGreaterEqual(receipt.cache_invalidation.invalidated_entries, 1)
        self.assertGreater(
            receipt.cache_invalidation.new_cache_generation,
            receipt.cache_invalidation.previous_cache_generation,
        )
        self.assertNotEqual(
            receipt.cache_invalidation.old_fingerprint,
            receipt.cache_invalidation.new_fingerprint,
        )

        after = self.query_engine.search_depot(req)
        self.assertFalse(after.cache_hit)
        self.assertEqual(after.epoch_id, "ep-1")
        self.assertEqual([h.sku_id for h in after.hits], ["SKU-MILK-1"])

    def test_rollback_carries_forward_active_stockout_revocations(self) -> None:
        """Preserve active stockout tombstones across rollback so out-of-stock SKUs stay hidden."""
        self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "rev-1",
                    "sku_id": "SKU-MILK-1",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "ORD-88",
                    "sequence_no": 10,
                    "reported_ts": "2026-12-04T12:10:00Z",
                }
            ],
        )
        receipt = self.rollback.rollback_depot(
            RollbackDirective("SH-PD-07", "preserve_stockout_check", "2026-12-04T12:20:00Z", preserve_revocations=True)
        )
        self.assertEqual(receipt.carried_tombstones, 1)
        tombs = self.revoker.get_active_tombstones("SH-PD-07", epoch_id="ep-1")
        self.assertIn("SKU-MILK-1", tombs.revoked_sku_ids)

    def test_rollback_rejects_corrupted_target_segment(self) -> None:
        """Tampered prior segment snapshot blocks rollback with SegmentIntegrityError."""
        Path(self.seg1.segment_path).write_text("{\"corrupted\": true}", encoding="utf-8")
        with self.assertRaises(SegmentIntegrityError):
            self.rollback.rollback_depot(
                RollbackDirective("SH-PD-07", "corrupt_target", "2026-12-04T12:20:00Z")
            )
        snap = self.rollback.get_fingerprint_snapshot("SH-PD-07")
        assert snap is not None
        self.assertEqual(snap.active_epoch_id, "ep-2")

    def test_rollback_respects_expected_version_and_target_validation(self) -> None:
        """Wrong expected_version raises StaleEpochCommitError; invalid target raises RollbackTargetError."""
        with self.assertRaises(StaleEpochCommitError):
            self.rollback.rollback_depot(
                RollbackDirective("SH-PD-07", "stale_ver", "2026-12-04T12:20:00Z", expected_version=99)
            )
        with self.assertRaises(RollbackTargetError):
            self.rollback.rollback_depot(
                RollbackDirective("SH-PD-07", "bad_target", "2026-12-04T12:20:00Z", target_epoch_id="ep-2")
            )

    def test_manual_cache_purge_rotates_generation_and_records_journal(self) -> None:
        """TRAP-54: purge_depot_cache rotates fingerprint and rollback journal records execution."""
        req = DepotSearchRequest("SH-PD-07", "鲜牛奶", "2026-12-04T12:15:00Z")
        self.query_engine.search_depot(req)
        ticket = self.rollback.purge_depot_cache("SH-PD-07")
        self.assertEqual(ticket.invalidated_entries, 1)
        self.assertNotEqual(ticket.old_fingerprint, ticket.new_fingerprint)

        self.rollback.rollback_depot(
            RollbackDirective("SH-PD-07", "audit_check", "2026-12-04T12:25:00Z")
        )
        journal = self.rollback.list_rollback_journal("SH-PD-07")
        self.assertEqual(len(journal), 1)
        self.assertEqual(journal[0]["to_epoch_id"], "ep-1")


if __name__ == "__main__":
    unittest.main()
