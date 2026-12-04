"""Unit tests for M2 inverted_segmenter covering leakage-free IDF (TRAP-42) and atomic snapshots."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    FutureLeakageError,
    SegmentIntegrityError,
)
from fresh_index_ledger.depot_delta_ingest.contracts import EffectiveWindow, SkuDeltaEvent
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService


def _make_delta(
    sku_id: str,
    title: str,
    op: str = "upsert",
    seq: int = 1,
    event_ts: str = "2026-12-04T07:50:00Z",
    price_ts: str = "2026-12-04T07:50:00Z",
    category: str = "低温乳品",
    tags: tuple[str, ...] = ("冷链", "鲜奶"),
) -> SkuDeltaEvent:
    return SkuDeltaEvent(
        event_id=f"ev-{sku_id}-{seq}",
        depot_id="SH-PD-07",
        sku_id=sku_id,
        sku_code=sku_id.replace("-", ""),
        op=op,
        sequence_no=seq,
        title=title,
        category=category,
        tags=tags,
        price_cents=1990 if op == "upsert" else 0,
        stock_qty=20 if op == "upsert" else 0,
        shelf_life_minutes=2880 if op == "upsert" else 0,
        event_ts=event_ts,
        price_effective_ts=price_ts,
        window=EffectiveWindow("2026-12-04T08:00:00Z", "2026-12-04T20:00:00Z"),
    )


class TestInvertedSegmenter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "ledger.sqlite3", root / "segments")
        self.service = InvertedSegmentService(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_build_segment_computes_exact_snapshot_idf(self) -> None:
        """IDF is computed strictly over active snapshot corpus N and document frequency df."""
        deltas = (
            _make_delta("SKU-A", "低温鲜牛奶", seq=1, tags=("鲜奶",)),
            _make_delta("SKU-B", "丹东红颜草莓", seq=2, category="时令水果", tags=("草莓",)),
            _make_delta("SKU-C", "冰鲜三文鱼", seq=3, category="海鲜水产", tags=("冰鲜",)),
        )
        res = self.service.build_segment(
            SegmentBuildRequest(
                depot_id="SH-PD-07",
                epoch_id="ep-1",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                delta_events=deltas,
            )
        )
        self.assertEqual(res.manifest.doc_count, 3)
        payload = self.service.load_segment_payload(res.manifest.segment_id)
        strawberry_entry = payload["inverted_index"]["草莓"]
        expected_idf = round(math.log(1.0 + (3 - 1 + 0.5) / (1 + 0.5)), 6)
        self.assertEqual(strawberry_entry["df"], 1)
        self.assertAlmostEqual(strawberry_entry["idf"], expected_idf, places=6)

    def test_blocks_future_dated_delta_from_contaminating_idf(self) -> None:
        """TRAP-42: segment builder rejects future-dated SKU deltas before computing IDF."""
        leaking_delta = _make_delta(
            "SKU-FUTURE",
            "晚市限定波士顿龙虾",
            seq=9,
            event_ts="2026-12-04T19:00:00Z",
            price_ts="2026-12-04T19:00:00Z",
        )
        with self.assertRaises(FutureLeakageError):
            self.service.build_segment(
                SegmentBuildRequest(
                    depot_id="SH-PD-07",
                    epoch_id="ep-leak",
                    snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                    delta_events=(leaking_delta,),
                )
            )

    def test_incremental_merge_carries_over_and_applies_deletes(self) -> None:
        """Building a child segment carries untouched SKUs, updates modified SKUs, and removes deleted SKUs."""
        res1 = self.service.build_segment(
            SegmentBuildRequest(
                depot_id="SH-PD-07",
                epoch_id="ep-1",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                delta_events=(
                    _make_delta("SKU-1", "鲜牛奶 950ml", seq=1),
                    _make_delta("SKU-2", "全麦吐司", seq=2, category="烘焙面包", tags=("吐司",)),
                ),
            )
        )
        res2 = self.service.build_segment(
            SegmentBuildRequest(
                depot_id="SH-PD-07",
                epoch_id="ep-2",
                snapshot_cutoff_ts="2026-12-04T12:00:00Z",
                parent_segment_id=res1.manifest.segment_id,
                delta_events=(
                    _make_delta("SKU-2", "全麦吐司", op="delete", seq=3, event_ts="2026-12-04T11:50:00Z", price_ts="2026-12-04T11:50:00Z"),
                    _make_delta("SKU-3", "有机霜打青菜", seq=4, category="新鲜蔬菜", tags=("青菜",), event_ts="2026-12-04T11:52:00Z", price_ts="2026-12-04T11:52:00Z"),
                ),
            )
        )
        self.assertEqual(res2.carried_over_skus, 1)
        self.assertEqual(res2.deleted_skus, 1)
        self.assertEqual(res2.upserted_skus, 1)
        self.assertEqual(res2.manifest.doc_count, 2)
        payload2 = self.service.load_segment_payload(res2.manifest.segment_id)
        self.assertIn("SKU-1", payload2["documents"])
        self.assertIn("SKU-3", payload2["documents"])
        self.assertNotIn("SKU-2", payload2["documents"])

    def test_detects_tampered_segment_snapshot_digest(self) -> None:
        """Loading an on-disk segment modified after atomic write raises SegmentIntegrityError."""
        res = self.service.build_segment(
            SegmentBuildRequest(
                depot_id="SH-PD-07",
                epoch_id="ep-tamper",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                delta_events=(_make_delta("SKU-T1", "鲜牛奶", seq=1),),
            )
        )
        seg_file = Path(res.manifest.segment_path)
        seg_file.write_text(seg_file.read_text(encoding="utf-8") + " ", encoding="utf-8")
        with self.assertRaises(SegmentIntegrityError):
            self.service.load_segment_payload(res.manifest.segment_id)

    def test_mixed_cjk_and_ascii_tokenization(self) -> None:
        """Tokenizer extracts both lowercase ASCII/numeric codes and CJK unigrams/bigrams."""
        tokens = InvertedSegmentService.tokenize_query_text("MLK901 低温鲜奶 950ml")
        self.assertIn("mlk901", tokens)
        self.assertIn("950ml", tokens)
        self.assertIn("低温", tokens)
        self.assertIn("鲜奶", tokens)

    def test_get_manifest_returns_registered_metadata(self) -> None:
        """Segment catalog lookup reconstructs verified SegmentManifest with avgdl fields."""
        res = self.service.build_segment(
            SegmentBuildRequest(
                depot_id="SH-PD-07",
                epoch_id="ep-meta",
                snapshot_cutoff_ts="2026-12-04T08:00:00Z",
                delta_events=(_make_delta("SKU-M1", "挪威三文鱼切片", seq=1),),
            )
        )
        manifest = self.service.get_manifest(res.manifest.segment_id)
        self.assertIsNotNone(manifest)
        assert manifest is not None
        self.assertEqual(manifest.sha256_digest, res.manifest.sha256_digest)
        self.assertGreater(manifest.avg_field_lengths["title"], 0.0)
        self.assertIsNone(self.service.get_manifest("seg-nonexistent"))


if __name__ == "__main__":
    unittest.main()
