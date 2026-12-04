"""Public contracts for immutable per-depot inverted posting segments and manifests."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from fresh_index_ledger.depot_delta_ingest.contracts import SkuDeltaEvent


@dataclass(frozen=True)
class FieldPosting:
    """Term frequency posting for a single SKU within a specific indexed field."""

    sku_id: str
    tf: int
    field_len: int

    def to_dict(self) -> dict[str, Any]:
        return {"sku_id": self.sku_id, "tf": self.tf, "field_len": self.field_len}


@dataclass(frozen=True)
class TermPostingEntry:
    """Inverted index entry for one normalized token with snapshot-scoped IDF."""

    term: str
    df: int
    idf: float
    postings_by_field: dict[str, list[dict[str, Any]]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "term": self.term,
            "df": self.df,
            "idf": self.idf,
            "postings_by_field": self.postings_by_field,
        }


@dataclass(frozen=True)
class SegmentDocMeta:
    """Stored document metadata inside an immutable front-depot segment snapshot."""

    sku_id: str
    sku_code: str
    title: str
    category: str
    tags: tuple[str, ...]
    price_cents: int
    stock_qty: int
    shelf_life_minutes: int
    event_ts: str
    price_effective_ts: str
    effective_start_ts: str
    effective_end_ts: str
    field_lengths: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_id": self.sku_id,
            "sku_code": self.sku_code,
            "title": self.title,
            "category": self.category,
            "tags": list(self.tags),
            "price_cents": self.price_cents,
            "stock_qty": self.stock_qty,
            "shelf_life_minutes": self.shelf_life_minutes,
            "event_ts": self.event_ts,
            "price_effective_ts": self.price_effective_ts,
            "effective_start_ts": self.effective_start_ts,
            "effective_end_ts": self.effective_end_ts,
            "field_lengths": dict(self.field_lengths),
        }


@dataclass(frozen=True)
class SegmentManifest:
    """Catalog metadata describing an immutable on-disk segment snapshot."""

    segment_id: str
    depot_id: str
    epoch_id: str
    parent_segment_id: str | None
    snapshot_cutoff_ts: str
    doc_count: int
    term_count: int
    segment_path: str
    sha256_digest: str
    avg_field_lengths: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "segment_id": self.segment_id,
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "parent_segment_id": self.parent_segment_id,
            "snapshot_cutoff_ts": self.snapshot_cutoff_ts,
            "doc_count": self.doc_count,
            "term_count": self.term_count,
            "segment_path": self.segment_path,
            "sha256_digest": self.sha256_digest,
            "avg_field_lengths": dict(self.avg_field_lengths),
        }


@dataclass(frozen=True)
class SegmentBuildRequest:
    """Parameters for building a new incremental inverted segment for a depot epoch."""

    depot_id: str
    epoch_id: str
    snapshot_cutoff_ts: str
    delta_events: tuple[SkuDeltaEvent, ...]
    parent_segment_id: str | None = None


@dataclass(frozen=True)
class SegmentBuildResult:
    """Output of segment construction including manifest and delta statistics."""

    manifest: SegmentManifest
    upserted_skus: int
    deleted_skus: int
    carried_over_skus: int
    excluded_future_docs: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "manifest": self.manifest.to_dict(),
            "upserted_skus": self.upserted_skus,
            "deleted_skus": self.deleted_skus,
            "carried_over_skus": self.carried_over_skus,
            "excluded_future_docs": self.excluded_future_docs,
        }
