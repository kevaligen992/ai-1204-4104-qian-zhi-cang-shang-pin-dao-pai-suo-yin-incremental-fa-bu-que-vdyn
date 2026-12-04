"""Unit tests for M7 index_reconciler covering WMS inventory diffs, signed receipts, and audit trail."""

from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from fresh_index_ledger.core.epoch_db import EpochLedgerStore, LedgerError
from fresh_index_ledger.depot_delta_ingest.contracts import EffectiveWindow, SkuDeltaEvent
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.index_reconciler.service import IndexReconcilerService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService


class TestIndexReconciler(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments")
        self.segmenter = InvertedSegmentService(self.store)
        self.activator = EpochActivatorService(self.store)
        self.revoker = StockoutRevokerService(self.store)
        self.reconciler = IndexReconcilerService(self.store)

        deltas = (
            SkuDeltaEvent(
                event_id="e1",
                depot_id="SH-PD-07",
                sku_id="SKU-MILK",
                sku_code="MLK1",
                op="upsert",
                sequence_no=1,
                title="低温鲜牛奶",
                category="低温乳品",
                tags=("鲜奶",),
                price_cents=1990,
                stock_qty=30,
                shelf_life_minutes=4320,
                event_ts="2026-12-04T07:55:00Z",
                price_effective_ts="2026-12-04T07:55:00Z",
                window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T20:00:00Z"),
            ),
            SkuDeltaEvent(
                event_id="e2",
                depot_id="SH-PD-07",
                sku_id="SKU-FISH",
                sku_code="FSH1",
                op="upsert",
                sequence_no=2,
                title="冰鲜挪威三文鱼",
                category="海鲜水产",
                tags=("三文鱼",),
                price_cents=5990,
                stock_qty=12,
                shelf_life_minutes=720,
                event_ts="2026-12-04T07:56:00Z",
                price_effective_ts="2026-12-04T07:56:00Z",
                window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T20:00:00Z"),
            ),
        )
        seg = self.segmenter.build_segment(
            SegmentBuildRequest("SH-PD-07", "ep-1", "2026-12-04T08:00:00Z", deltas)
        ).manifest
        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", seg.segment_id, "2026-12-04T08:00:00Z", "2026-12-04T16:00:00Z", 0, "2026-12-04T08:00:00Z")
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_clean_reconciliation_after_stockout_revocation(self) -> None:
        """Once stocked-out SKU is revoked, reconciliation against WMS truth passes with RECONCILED_OK."""
        self.revoker.revoke_batch(
            "SH-PD-07",
            [
                {
                    "notice_id": "rev-fish",
                    "sku_id": "SKU-FISH",
                    "reason": "stockout",
                    "remaining_qty": 0,
                    "order_id": "ORD-1",
                    "sequence_no": 5,
                    "reported_ts": "2026-12-04T08:10:00Z",
                }
            ],
        )
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 1990, "shelf_life_minutes": 4320},
                {"sku_id": "SKU-FISH", "sellable_qty": 0, "price_cents": 5990, "shelf_life_minutes": 720},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        self.assertEqual(receipt.status, "RECONCILED_OK")
        self.assertEqual(receipt.indexed_visible_count, 1)
        self.assertEqual(receipt.physical_sellable_count, 1)
        self.assertEqual(len(receipt.discrepancies), 0)
        self.assertTrue(self.reconciler.verify_receipt_signature(receipt))

    def test_detects_phantom_sellable_sku_as_critical_drift(self) -> None:
        """Unrevoked SKU with zero WMS stock is flagged as HIGH severity PHANTOM_SELLABLE."""
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 1990, "shelf_life_minutes": 4320},
                {"sku_id": "SKU-FISH", "sellable_qty": 0, "price_cents": 5990, "shelf_life_minutes": 720},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        self.assertEqual(receipt.status, "CRITICAL_DRIFT")
        self.assertEqual(receipt.discrepancies[0].kind, "PHANTOM_SELLABLE")
        self.assertEqual(receipt.discrepancies[0].sku_id, "SKU-FISH")

    def test_detects_missing_from_index_and_price_shelf_drift(self) -> None:
        """Detects MISSING_FROM_INDEX, PRICE_DRIFT, and SHELF_LIFE_DRIFT simultaneously."""
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 2290, "shelf_life_minutes": 4100},
                {"sku_id": "SKU-FISH", "sellable_qty": 10, "price_cents": 5990, "shelf_life_minutes": 720},
                {"sku_id": "SKU-NEW-WMS", "sellable_qty": 15, "price_cents": 990, "shelf_life_minutes": 1440},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        self.assertEqual(receipt.status, "MINOR_DRIFT")
        kinds = {d.kind for d in receipt.discrepancies}
        self.assertEqual(kinds, {"PRICE_DRIFT", "SHELF_LIFE_DRIFT", "MISSING_FROM_INDEX"})

    def test_signature_verification_detects_tampered_receipt(self) -> None:
        """Altering any receipt field invalidates verify_receipt_signature."""
        receipt = self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 1990, "shelf_life_minutes": 4320},
                {"sku_id": "SKU-FISH", "sellable_qty": 10, "price_cents": 5990, "shelf_life_minutes": 720},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        tampered = replace(receipt, indexed_visible_count=99)
        self.assertFalse(self.reconciler.verify_receipt_signature(tampered))

    def test_audit_trail_aggregates_history_and_rejects_unknown_depot(self) -> None:
        """build_audit_trail consolidates epoch history and persisted receipts; missing depot raises LedgerError."""
        self.reconciler.reconcile_depot(
            "SH-PD-07",
            [
                {"sku_id": "SKU-MILK", "sellable_qty": 28, "price_cents": 1990, "shelf_life_minutes": 4320},
                {"sku_id": "SKU-FISH", "sellable_qty": 10, "price_cents": 5990, "shelf_life_minutes": 720},
            ],
            as_of_ts="2026-12-04T08:15:00Z",
        )
        summary = self.reconciler.build_audit_trail("SH-PD-07")
        self.assertEqual(summary.active_epoch_id, "ep-1")
        self.assertEqual(len(summary.epoch_history), 1)
        self.assertEqual(len(summary.recent_receipts), 1)
        with self.assertRaises(LedgerError):
            self.reconciler.build_audit_trail("UNKNOWN-DEPOT")


if __name__ == "__main__":
    unittest.main()
