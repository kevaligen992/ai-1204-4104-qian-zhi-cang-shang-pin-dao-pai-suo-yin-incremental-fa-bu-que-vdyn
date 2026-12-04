"""Unit tests for M4 stockout_revoker covering tombstone propagation, sequence monotonicity, and restoration."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.core.epoch_db import EpochLedgerStore, LedgerError
from fresh_index_ledger.depot_delta_ingest.contracts import EffectiveWindow, SkuDeltaEvent
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService


class TestStockoutRevoker(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments")
        self.segmenter = InvertedSegmentService(self.store)
        self.activator = EpochActivatorService(self.store)
        self.revoker = StockoutRevokerService(self.store)

        delta = SkuDeltaEvent(
            event_id="ev-init",
            depot_id="SH-PD-07",
            sku_id="SKU-FISH-502",
            sku_code="FSH502",
            op="upsert",
            sequence_no=1,
            title="冰鲜挪威三文鱼切片",
            category="海鲜水产",
            tags=("三文鱼",),
            price_cents=5990,
            stock_qty=10,
            shelf_life_minutes=720,
            event_ts="2026-12-04T07:55:00Z",
            price_effective_ts="2026-12-04T07:55:00Z",
            window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T20:00:00Z"),
        )
        seg = self.segmenter.build_segment(
            SegmentBuildRequest("SH-PD-07", "ep-1", "2026-12-04T08:00:00Z", (delta,))
        )
        self.seg_id = seg.manifest.segment_id
        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", self.seg_id, "2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z", 0, "2026-12-04T08:00:00Z")
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_stockout_and_order_cancel_write_tombstones_and_bump_fingerprint(self) -> None:
        """Revoking a SKU writes tombstone, increments tombstone_version, and rotates fingerprint."""
        before = self.activator.get_active_pointer("SH-PD-07")
        assert before is not None

        receipt = self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "n-1",
                    "sku_id": "SKU-FISH-502",
                    "reason": "order_cancel_shortage",
                    "remaining_qty": 0,
                    "order_id": "ORD-1001",
                    "sequence_no": 10,
                    "reported_ts": "2026-12-04T08:15:00Z",
                }
            ],
        )
        self.assertEqual(receipt.revoked_skus, ("SKU-FISH-502",))
        self.assertEqual(receipt.tombstone_version, 1)
        self.assertNotEqual(receipt.new_fingerprint, before.fingerprint)

        active = self.revoker.get_active_tombstones("SH-PD-07")
        self.assertIn("SKU-FISH-502", active.revoked_sku_ids)

    def test_propagates_tombstones_to_scheduled_epochs(self) -> None:
        """Stockout revocations propagate to scheduled epochs so upcoming batches do not resurrect dead SKUs."""
        self.activator.stage_scheduled_epoch(
            EpochCandidate("SH-PD-07", "ep-2-sched", self.seg_id, "2026-12-04T12:00:00Z", "2026-12-04T16:00:00Z", 1, "2026-12-04T08:05:00Z")
        )
        receipt = self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "n-prop",
                    "sku_id": "SKU-FISH-502",
                    "reason": "cold_chain_break",
                    "remaining_qty": 5,
                    "order_id": "QC-77",
                    "sequence_no": 20,
                    "reported_ts": "2026-12-04T08:20:00Z",
                }
            ],
        )
        self.assertEqual(receipt.propagated_epoch_ids, ("ep-1", "ep-2-sched"))
        sched_tombs = self.revoker.get_active_tombstones("SH-PD-07", epoch_id="ep-2-sched")
        self.assertIn("SKU-FISH-502", sched_tombs.revoked_sku_ids)

    def test_stale_sequence_notice_is_ignored(self) -> None:
        """Out-of-order notice with lower or equal sequence_no is recorded as skipped_stale."""
        self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "n-new",
                    "sku_id": "SKU-FISH-502",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "ORD-2",
                    "sequence_no": 50,
                    "reported_ts": "2026-12-04T08:30:00Z",
                }
            ],
        )
        stale_res = self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "n-old",
                    "sku_id": "SKU-FISH-502",
                    "reason": "replenish",
                    "remaining_qty": 20,
                    "order_id": "REP-1",
                    "sequence_no": 40,
                    "reported_ts": "2026-12-04T08:25:00Z",
                }
            ],
        )
        self.assertEqual(stale_res.skipped_stale_notices, ("n-old",))
        self.assertIn("SKU-FISH-502", self.revoker.get_active_tombstones("SH-PD-07").revoked_sku_ids)

    def test_replenish_with_higher_sequence_restores_sku(self) -> None:
        """Replenish notice above safety_stock_floor with newer sequence_no clears the tombstone."""
        self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "n-out",
                    "sku_id": "SKU-FISH-502",
                    "reason": "stockout",
                    "remaining_qty": 1,
                    "order_id": "ORD-3",
                    "sequence_no": 60,
                    "reported_ts": "2026-12-04T08:30:00Z",
                }
            ],
        )
        restored = self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "n-rep",
                    "sku_id": "SKU-FISH-502",
                    "reason": "replenish",
                    "remaining_qty": 18,
                    "order_id": "ASN-99",
                    "sequence_no": 61,
                    "reported_ts": "2026-12-04T09:00:00Z",
                }
            ],
        )
        self.assertEqual(restored.restored_skus, ("SKU-FISH-502",))
        self.assertNotIn("SKU-FISH-502", self.revoker.get_active_tombstones("SH-PD-07").revoked_sku_ids)

    def test_ignores_above_floor_non_force_notice_and_rejects_unknown_depot(self) -> None:
        """Low-severity stock updates above safety floor do not revoke; unknown depots raise LedgerError."""
        res = self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "n-safe",
                    "sku_id": "SKU-FISH-502",
                    "reason": "inventory_check",
                    "remaining_qty": 9,
                    "order_id": "CHK-1",
                    "sequence_no": 70,
                    "reported_ts": "2026-12-04T09:05:00Z",
                }
            ],
        )
        self.assertEqual(res.ignored_above_floor_notices, ("n-safe",))
        with self.assertRaises(LedgerError):
            self.revoker.revoke_batch("NO-SUCH-DEPOT", [])


if __name__ == "__main__":
    unittest.main()
