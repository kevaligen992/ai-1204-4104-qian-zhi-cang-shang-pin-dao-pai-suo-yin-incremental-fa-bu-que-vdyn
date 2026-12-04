"""Public data contracts for stockout and order-cancel tombstone propagation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class StockoutNotice:
    """Near-real-time inventory depletion or order-cancellation shortage signal."""

    notice_id: str
    depot_id: str
    sku_id: str
    reason: str
    remaining_qty: int
    order_id: str
    sequence_no: int
    reported_ts: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "notice_id": self.notice_id,
            "depot_id": self.depot_id,
            "sku_id": self.sku_id,
            "reason": self.reason,
            "remaining_qty": self.remaining_qty,
            "order_id": self.order_id,
            "sequence_no": self.sequence_no,
            "reported_ts": self.reported_ts,
        }


@dataclass(frozen=True)
class TombstoneEntry:
    """Persisted tombstone marker hiding a SKU from live depot search results."""

    depot_id: str
    epoch_id: str
    sku_id: str
    status: str
    reason: str
    remaining_qty: int
    order_id: str
    sequence_no: int
    reported_ts: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "sku_id": self.sku_id,
            "status": self.status,
            "reason": self.reason,
            "remaining_qty": self.remaining_qty,
            "order_id": self.order_id,
            "sequence_no": self.sequence_no,
            "reported_ts": self.reported_ts,
        }


@dataclass(frozen=True)
class RevocationBatchReceipt:
    """Summary of tombstones applied to active and scheduled segments for a depot."""

    depot_id: str
    active_epoch_id: str
    propagated_epoch_ids: tuple[str, ...]
    revoked_skus: tuple[str, ...]
    restored_skus: tuple[str, ...]
    skipped_stale_notices: tuple[str, ...]
    ignored_above_floor_notices: tuple[str, ...]
    tombstone_version: int
    cache_generation: int
    new_fingerprint: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "active_epoch_id": self.active_epoch_id,
            "propagated_epoch_ids": list(self.propagated_epoch_ids),
            "revoked_skus": list(self.revoked_skus),
            "restored_skus": list(self.restored_skus),
            "skipped_stale_notices": list(self.skipped_stale_notices),
            "ignored_above_floor_notices": list(self.ignored_above_floor_notices),
            "tombstone_version": self.tombstone_version,
            "cache_generation": self.cache_generation,
            "new_fingerprint": self.new_fingerprint,
        }


@dataclass(frozen=True)
class ActiveTombstoneSet:
    """Snapshot of currently suppressed SKU identifiers for a depot epoch."""

    depot_id: str
    epoch_id: str
    tombstone_version: int
    revoked_sku_ids: frozenset[str]
    entries: tuple[TombstoneEntry, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "tombstone_version": self.tombstone_version,
            "revoked_sku_ids": sorted(self.revoked_sku_ids),
            "entries": [entry.to_dict() for entry in self.entries],
        }
