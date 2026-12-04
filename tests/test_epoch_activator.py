"""Unit tests for M3 epoch_activator covering interval overlap (TRAP-25) and CAS locking (TRAP-26)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    EpochWindowConflictError,
    SegmentIntegrityError,
    StaleEpochCommitError,
    WindowBoundaryError,
)
from fresh_index_ledger.depot_delta_ingest.contracts import EffectiveWindow, SkuDeltaEvent
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService


class TestEpochActivator(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments")
        self.segmenter = InvertedSegmentService(self.store)
        self.activator = EpochActivatorService(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _build_segment(self, epoch_id: str, sku_id: str, cutoff: str) -> str:
        delta = SkuDeltaEvent(
            event_id=f"ev-{epoch_id}",
            depot_id="SH-PD-07",
            sku_id=sku_id,
            sku_code=sku_id,
            op="upsert",
            sequence_no=1,
            title=f"生鲜商品 {sku_id}",
            category="时令水果",
            tags=("鲜果",),
            price_cents=1990,
            stock_qty=15,
            shelf_life_minutes=1440,
            event_ts=cutoff,
            price_effective_ts=cutoff,
            window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T22:00:00Z"),
        )
        res = self.segmenter.build_segment(
            SegmentBuildRequest(
                depot_id="SH-PD-07",
                epoch_id=epoch_id,
                snapshot_cutoff_ts=cutoff,
                delta_events=(delta,),
            )
        )
        return res.manifest.segment_id

    def test_abutting_half_open_windows_switch_cleanly(self) -> None:
        """Adjacent [08:00, 12:00) and [12:00, 16:00) epochs do not overlap and promote atomically."""
        seg1 = self._build_segment("ep-1", "SKU-1", "2026-12-04T08:00:00Z")
        seg2 = self._build_segment("ep-2", "SKU-2", "2026-12-04T12:00:00Z")

        r1 = self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", seg1, "2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z", 0, "2026-12-04T08:00:00Z")
        )
        r2 = self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-2", seg2, "2026-12-04T12:00:00Z", "2026-12-04T16:00:00Z", 1, "2026-12-04T12:00:00Z")
        )
        self.assertEqual(r1.new_version, 1)
        self.assertEqual(r2.new_version, 2)
        self.assertEqual(r2.previous_epoch_id, "ep-1")
        ptr = self.activator.get_active_pointer("SH-PD-07")
        assert ptr is not None
        self.assertEqual(ptr.active_epoch_id, "ep-2")
        history = self.activator.list_epoch_history("SH-PD-07")
        self.assertEqual([h["status"] for h in history], ["superseded", "active"])

    def test_rejects_overlapping_effective_window(self) -> None:
        """TRAP-25: overlapping [11:30, 15:00) window against active [08:00, 12:00) raises EpochWindowConflictError."""
        seg1 = self._build_segment("ep-1", "SKU-1", "2026-12-04T08:00:00Z")
        seg2 = self._build_segment("ep-overlap", "SKU-2", "2026-12-04T11:30:00Z")
        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", seg1, "2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z", 0, "2026-12-04T08:00:00Z")
        )
        with self.assertRaises(EpochWindowConflictError):
            self.activator.activate_epoch(
                EpochCandidate("SH-PD-07", "ep-overlap", seg2, "2026-12-04T11:30:00Z", "2026-12-04T15:00:00Z", 1, "2026-12-04T11:30:00Z")
            )
        ptr = self.activator.get_active_pointer("SH-PD-07")
        assert ptr is not None
        self.assertEqual(ptr.active_epoch_id, "ep-1")

    def test_rejects_stale_expected_version_commit(self) -> None:
        """TRAP-26: optimistic concurrency lock rejects commit when expected_version != current_version."""
        seg1 = self._build_segment("ep-1", "SKU-1", "2026-12-04T08:00:00Z")
        seg2 = self._build_segment("ep-2", "SKU-2", "2026-12-04T12:00:00Z")
        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", seg1, "2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z", 0, "2026-12-04T08:00:00Z")
        )
        with self.assertRaises(StaleEpochCommitError):
            self.activator.activate_epoch(
                EpochCandidate("SH-PD-07", "ep-2", seg2, "2026-12-04T12:00:00Z", "2026-12-04T16:00:00Z", 0, "2026-12-04T12:00:00Z")
            )

    def test_scheduled_epoch_overlap_detection_and_promotion(self) -> None:
        """TRAP-25: scheduled epochs block overlapping windows and can themselves be promoted cleanly."""
        seg1 = self._build_segment("ep-1", "SKU-1", "2026-12-04T08:00:00Z")
        seg2 = self._build_segment("ep-sched", "SKU-2", "2026-12-04T12:00:00Z")
        seg3 = self._build_segment("ep-clash", "SKU-3", "2026-12-04T13:00:00Z")

        self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-1", seg1, "2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z", 0, "2026-12-04T08:00:00Z")
        )
        self.activator.stage_scheduled_epoch(
            EpochCandidate("SH-PD-07", "ep-sched", seg2, "2026-12-04T12:00:00Z", "2026-12-04T16:00:00Z", 1, "2026-12-04T11:50:00Z")
        )
        with self.assertRaises(EpochWindowConflictError):
            self.activator.activate_epoch(
                EpochCandidate("SH-PD-07", "ep-clash", seg3, "2026-12-04T13:00:00Z", "2026-12-04T17:00:00Z", 1, "2026-12-04T13:00:00Z")
            )
        promoted = self.activator.activate_epoch(
            EpochCandidate("SH-PD-07", "ep-sched", seg2, "2026-12-04T12:00:00Z", "2026-12-04T16:00:00Z", 1, "2026-12-04T12:00:00Z")
        )
        self.assertEqual(promoted.epoch_id, "ep-sched")

    def test_rejects_unregistered_segment_activation(self) -> None:
        """Activating a non-existent segment fails with SegmentIntegrityError."""
        with self.assertRaises(SegmentIntegrityError):
            self.activator.activate_epoch(
                EpochCandidate("SH-PD-07", "ep-missing", "seg-unknown", "2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z", 0, "2026-12-04T08:00:00Z")
            )

    def test_rejects_invalid_epoch_window_bounds(self) -> None:
        """Epoch window with start >= end raises WindowBoundaryError."""
        seg1 = self._build_segment("ep-bad", "SKU-1", "2026-12-04T08:00:00Z")
        with self.assertRaises(WindowBoundaryError):
            self.activator.activate_epoch(
                EpochCandidate("SH-PD-07", "ep-bad", seg1, "2026-12-04T12:00:00Z", "2026-12-04T12:00:00Z", 0, "2026-12-04T08:00:00Z")
            )


if __name__ == "__main__":
    unittest.main()
