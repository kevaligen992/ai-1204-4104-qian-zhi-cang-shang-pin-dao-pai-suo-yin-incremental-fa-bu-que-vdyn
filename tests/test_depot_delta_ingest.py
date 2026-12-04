"""Unit tests for M1 depot_delta_ingest covering half-open windows (TRAP-23) and future leakage (TRAP-42)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    FutureLeakageError,
    WindowBoundaryError,
)
from fresh_index_ledger.depot_delta_ingest.contracts import IngestBatchRequest
from fresh_index_ledger.depot_delta_ingest.service import DeltaIngestService


def _sample_event(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "event_id": "evt-100",
        "depot_id": "SH-PD-07",
        "sku_id": "SKU-MILK-100",
        "sku_code": "MLK100",
        "op": "upsert",
        "sequence_no": 10,
        "title": "低温鲜牛奶 950ml",
        "category": "低温乳品",
        "tags": ["冷链", "早餐", "冷链"],
        "price_cents": 1990,
        "stock_qty": 25,
        "shelf_life_minutes": 4320,
        "event_ts": "2026-12-04T07:55:00Z",
        "price_effective_ts": "2026-12-04T07:55:00Z",
        "effective_start_ts": "2026-12-04T08:00:00Z",
        "effective_end_ts": "2026-12-04T12:00:00Z",
    }
    base.update(overrides)
    return base


class TestDepotDeltaIngest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments")
        self.service = DeltaIngestService(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_half_open_window_boundary_semantics(self) -> None:
        """TRAP-23: start <= t < end accepts exact start and excludes exact end."""
        win = self.service.validate_window("2026-12-04T08:00:00Z", "2026-12-04T12:00:00Z")
        self.assertTrue(self.service.window_contains("2026-12-04T08:00:00Z", win))
        self.assertTrue(self.service.window_contains("2026-12-04T11:59:59Z", win))
        self.assertFalse(self.service.window_contains("2026-12-04T07:59:59Z", win))
        self.assertFalse(self.service.window_contains("2026-12-04T12:00:00Z", win))

    def test_reject_zero_length_or_inverted_window(self) -> None:
        """TRAP-23: half-open interval with end <= start is rejected and quarantined."""
        with self.assertRaises(WindowBoundaryError):
            self.service.validate_window("2026-12-04T12:00:00Z", "2026-12-04T12:00:00Z")
        with self.assertRaises(WindowBoundaryError):
            self.service.validate_window("2026-12-04T14:00:00Z", "2026-12-04T12:00:00Z")

        report = self.service.ingest_batch(
            IngestBatchRequest(
                depot_id="SH-PD-07",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                raw_events=(
                    _sample_event(
                        event_id="evt-bad-win",
                        effective_start_ts="2026-12-04T10:00:00Z",
                        effective_end_ts="2026-12-04T10:00:00Z",
                    ),
                ),
            )
        )
        self.assertEqual(len(report.accepted_events), 0)
        self.assertEqual(len(report.quarantined), 1)
        self.assertEqual(report.quarantined[0].reason_code, "INVALID_EFFECTIVE_WINDOW")

    def test_future_event_and_price_leakage_quarantined(self) -> None:
        """TRAP-42: events or promo prices dated after snapshot_cutoff_ts are quarantined in SQLite."""
        report = self.service.ingest_batch(
            IngestBatchRequest(
                depot_id="SH-PD-07",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                raw_events=(
                    _sample_event(event_id="evt-clean", sku_id="SKU-OK-01"),
                    _sample_event(
                        event_id="evt-future-price",
                        sku_id="SKU-LEAK-PRICE",
                        price_effective_ts="2026-12-04T18:00:00Z",
                    ),
                    _sample_event(
                        event_id="evt-future-ts",
                        sku_id="SKU-LEAK-EVENT",
                        event_ts="2026-12-04T08:01:00Z",
                    ),
                ),
            )
        )
        self.assertEqual([ev.sku_id for ev in report.accepted_events], ["SKU-OK-01"])
        self.assertEqual(len(report.quarantined), 2)
        self.assertTrue(all(q.reason_code == "FUTURE_TIMESTAMP_LEAK" for q in report.quarantined))
        persisted = self.service.list_quarantined("SH-PD-07")
        self.assertEqual(len(persisted), 2)

    def test_strict_leak_abort_raises_future_leakage_error(self) -> None:
        """TRAP-42: strict_leak_abort=True aborts batch immediately on future timestamp."""
        with self.assertRaises(FutureLeakageError):
            self.service.ingest_batch(
                IngestBatchRequest(
                    depot_id="SH-PD-07",
                    snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                    raw_events=(_sample_event(event_ts="2026-12-04T09:00:00Z"),),
                    strict_leak_abort=True,
                )
            )

    def test_deduplicates_by_highest_sequence_number(self) -> None:
        """Duplicate SKU mutations in one batch retain only the highest sequence_no."""
        report = self.service.ingest_batch(
            IngestBatchRequest(
                depot_id="SH-PD-07",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                raw_events=(
                    _sample_event(event_id="e1", sequence_no=12, price_cents=2100),
                    _sample_event(event_id="e2", sequence_no=18, price_cents=1890),
                    _sample_event(event_id="e3", sequence_no=15, price_cents=2050),
                ),
            )
        )
        self.assertEqual(len(report.accepted_events), 1)
        self.assertEqual(report.accepted_events[0].sequence_no, 18)
        self.assertEqual(report.accepted_events[0].price_cents, 1890)
        self.assertEqual(report.superseded_duplicates, 2)
        self.assertEqual(report.accepted_events[0].tags, ("冷链", "早餐"))

    def test_quarantines_depot_mismatch_and_invalid_price(self) -> None:
        """Schema violations such as cross-depot contamination and non-positive prices are quarantined."""
        report = self.service.ingest_batch(
            IngestBatchRequest(
                depot_id="SH-PD-07",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                raw_events=(
                    _sample_event(event_id="e-wrong-depot", depot_id="BJ-CY-02"),
                    _sample_event(event_id="e-zero-price", price_cents=0),
                ),
            )
        )
        self.assertEqual(len(report.accepted_events), 0)
        self.assertEqual(len(report.quarantined), 2)
        self.assertTrue(all(q.reason_code == "SCHEMA_CONSTRAINT_VIOLATION" for q in report.quarantined))


if __name__ == "__main__":
    unittest.main()
