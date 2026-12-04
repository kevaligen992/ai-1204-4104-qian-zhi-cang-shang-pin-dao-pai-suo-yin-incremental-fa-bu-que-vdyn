"""Public data contracts for front-depot SKU delta ingestion and validation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class EffectiveWindow:
    """Half-open effective time window [start_ts, end_ts) for SKU or epoch visibility."""

    start_ts: str
    end_ts: str

    def to_dict(self) -> dict[str, str]:
        return {"start_ts": self.start_ts, "end_ts": self.end_ts}


@dataclass(frozen=True)
class SkuDeltaEvent:
    """Validated front-depot SKU incremental change event ready for segment construction."""

    event_id: str
    depot_id: str
    sku_id: str
    sku_code: str
    op: str
    sequence_no: int
    title: str
    category: str
    tags: tuple[str, ...]
    price_cents: int
    stock_qty: int
    shelf_life_minutes: int
    event_ts: str
    price_effective_ts: str
    window: EffectiveWindow

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "depot_id": self.depot_id,
            "sku_id": self.sku_id,
            "sku_code": self.sku_code,
            "op": self.op,
            "sequence_no": self.sequence_no,
            "title": self.title,
            "category": self.category,
            "tags": list(self.tags),
            "price_cents": self.price_cents,
            "stock_qty": self.stock_qty,
            "shelf_life_minutes": self.shelf_life_minutes,
            "event_ts": self.event_ts,
            "price_effective_ts": self.price_effective_ts,
            "effective_start_ts": self.window.start_ts,
            "effective_end_ts": self.window.end_ts,
        }


@dataclass(frozen=True)
class QuarantinedRecord:
    """Audit record for a rejected delta event caught by window or future-leakage guards."""

    event_id: str
    depot_id: str
    sku_id: str
    reason_code: str
    detail: str
    raw_payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "depot_id": self.depot_id,
            "sku_id": self.sku_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class IngestBatchRequest:
    """Input envelope for validating a front-depot SKU incremental delta batch."""

    depot_id: str
    snapshot_cutoff_ts: str
    raw_events: tuple[dict[str, Any], ...]
    strict_leak_abort: bool = False


@dataclass(frozen=True)
class IngestValidationReport:
    """Validation summary containing accepted deduplicated events and quarantined anomalies."""

    depot_id: str
    snapshot_cutoff_ts: str
    total_received: int
    accepted_events: tuple[SkuDeltaEvent, ...]
    quarantined: tuple[QuarantinedRecord, ...]
    superseded_duplicates: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "snapshot_cutoff_ts": self.snapshot_cutoff_ts,
            "total_received": self.total_received,
            "accepted_count": len(self.accepted_events),
            "quarantined_count": len(self.quarantined),
            "superseded_duplicates": self.superseded_duplicates,
            "quarantined": [item.to_dict() for item in self.quarantined],
        }
