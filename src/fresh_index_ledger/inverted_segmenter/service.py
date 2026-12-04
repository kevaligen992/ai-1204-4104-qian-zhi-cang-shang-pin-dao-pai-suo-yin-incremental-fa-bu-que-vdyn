"""Service facade for constructing, persisting, and loading immutable per-depot segments."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    SegmentIntegrityError,
    format_iso_utc,
    parse_iso_utc,
    read_segment_verified,
    write_segment_atomic,
)

from .bm25_segment_builder import (
    compile_inverted_segment_payload,
    merge_base_and_deltas,
    tokenize_fresh_text,
)
from .contracts import SegmentBuildRequest, SegmentBuildResult, SegmentManifest


class InvertedSegmentService:
    """Builds per-depot BM25 posting segments and registers immutable snapshots in SQLite."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store

    def build_segment(self, request: SegmentBuildRequest) -> SegmentBuildResult:
        """Merge validated deltas onto optional parent segment and persist atomically."""
        norm_cutoff = format_iso_utc(parse_iso_utc(request.snapshot_cutoff_ts))
        base_docs: dict[str, dict[str, Any]] = {}
        if request.parent_segment_id:
            parent_payload = self.load_segment_payload(request.parent_segment_id)
            base_docs = dict(parent_payload.get("documents", {}))

        merged_docs, upserted, deleted, carried, excluded_future = merge_base_and_deltas(
            base_documents=base_docs,
            delta_events=request.delta_events,
            snapshot_cutoff_ts=norm_cutoff,
        )
        payload = compile_inverted_segment_payload(
            depot_id=request.depot_id,
            epoch_id=request.epoch_id,
            parent_segment_id=request.parent_segment_id,
            snapshot_cutoff_ts=norm_cutoff,
            documents=merged_docs,
        )
        segment_id = str(payload["segment_id"])
        segment_path = self.store.segment_dir / request.depot_id / f"{segment_id}.json"
        digest = write_segment_atomic(segment_path, payload)

        with self.store.write_transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO segment_catalog (
                    segment_id, depot_id, epoch_id, parent_segment_id,
                    snapshot_cutoff_ts, doc_count, term_count,
                    segment_path, sha256_digest, created_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    segment_id,
                    request.depot_id,
                    request.epoch_id,
                    request.parent_segment_id,
                    norm_cutoff,
                    int(payload["doc_count"]),
                    int(payload["term_count"]),
                    str(segment_path),
                    digest,
                    norm_cutoff,
                ),
            )

        manifest = SegmentManifest(
            segment_id=segment_id,
            depot_id=request.depot_id,
            epoch_id=request.epoch_id,
            parent_segment_id=request.parent_segment_id,
            snapshot_cutoff_ts=norm_cutoff,
            doc_count=int(payload["doc_count"]),
            term_count=int(payload["term_count"]),
            segment_path=str(segment_path),
            sha256_digest=digest,
            avg_field_lengths=dict(payload["avg_field_lengths"]),
        )
        return SegmentBuildResult(
            manifest=manifest,
            upserted_skus=upserted,
            deleted_skus=deleted,
            carried_over_skus=carried,
            excluded_future_docs=excluded_future,
        )

    def get_manifest(self, segment_id: str) -> SegmentManifest | None:
        """Fetch catalog metadata for a registered segment."""
        with self.store.read_session() as conn:
            row = conn.execute(
                "SELECT * FROM segment_catalog WHERE segment_id = ?",
                (segment_id,),
            ).fetchone()
        if row is None:
            return None
        payload = read_segment_verified(Path(row["segment_path"]), row["sha256_digest"])
        return SegmentManifest(
            segment_id=row["segment_id"],
            depot_id=row["depot_id"],
            epoch_id=row["epoch_id"],
            parent_segment_id=row["parent_segment_id"],
            snapshot_cutoff_ts=row["snapshot_cutoff_ts"],
            doc_count=int(row["doc_count"]),
            term_count=int(row["term_count"]),
            segment_path=row["segment_path"],
            sha256_digest=row["sha256_digest"],
            avg_field_lengths=dict(payload.get("avg_field_lengths", {})),
        )

    def load_segment_payload(self, segment_id: str) -> dict[str, Any]:
        """Load and SHA-256 verify an immutable segment snapshot from disk."""
        with self.store.read_session() as conn:
            row = conn.execute(
                "SELECT segment_path, sha256_digest FROM segment_catalog WHERE segment_id = ?",
                (segment_id,),
            ).fetchone()
        if row is None:
            raise SegmentIntegrityError(f"Unknown segment_id in catalog: {segment_id}")
        return read_segment_verified(Path(row["segment_path"]), row["sha256_digest"])

    @staticmethod
    def tokenize_query_text(text: str) -> list[str]:
        """Public tokenization helper matching index-time tokenization rules."""
        return tokenize_fresh_text(text)
