"""Public data contracts for depot inventory reconciliation receipts and rollback audit trails."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class DepotInventoryTruth:
    """Physical WMS sellable inventory snapshot for one SKU in a front depot."""

    sku_id: str
    sellable_qty: int
    price_cents: int
    shelf_life_minutes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_id": self.sku_id,
            "sellable_qty": self.sellable_qty,
            "price_cents": self.price_cents,
            "shelf_life_minutes": self.shelf_life_minutes,
        }


@dataclass(frozen=True)
class SkuDiscrepancy:
    """Single mismatch discovered between active inverted segment visibility and depot WMS truth."""

    sku_id: str
    kind: str
    severity: str
    indexed_value: Any
    physical_value: Any
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_id": self.sku_id,
            "kind": self.kind,
            "severity": self.severity,
            "indexed_value": self.indexed_value,
            "physical_value": self.physical_value,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class ReconciliationReceipt:
    """Cryptographically signed reconciliation voucher for a front depot epoch."""

    receipt_id: str
    depot_id: str
    epoch_id: str
    segment_id: str
    fingerprint: str
    as_of_ts: str
    indexed_visible_count: int
    physical_sellable_count: int
    revoked_count: int
    status: str
    discrepancies: tuple[SkuDiscrepancy, ...]
    receipt_signature: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "segment_id": self.segment_id,
            "fingerprint": self.fingerprint,
            "as_of_ts": self.as_of_ts,
            "indexed_visible_count": self.indexed_visible_count,
            "physical_sellable_count": self.physical_sellable_count,
            "revoked_count": self.revoked_count,
            "discrepancy_count": len(self.discrepancies),
            "status": self.status,
            "discrepancies": [item.to_dict() for item in self.discrepancies],
            "receipt_signature": self.receipt_signature,
        }


@dataclass(frozen=True)
class AuditTrailSummary:
    """Consolidated epoch transition, revocation, rollback, and reconciliation audit ledger."""

    depot_id: str
    active_epoch_id: str
    active_fingerprint: str
    epoch_history: tuple[dict[str, Any], ...]
    rollback_events: tuple[dict[str, Any], ...]
    active_tombstones: tuple[dict[str, Any], ...]
    recent_receipts: tuple[dict[str, Any], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "active_epoch_id": self.active_epoch_id,
            "active_fingerprint": self.active_fingerprint,
            "epoch_count": len(self.epoch_history),
            "rollback_count": len(self.rollback_events),
            "active_tombstone_count": len(self.active_tombstones),
            "receipt_count": len(self.recent_receipts),
            "epoch_history": list(self.epoch_history),
            "rollback_events": list(self.rollback_events),
            "active_tombstones": list(self.active_tombstones),
            "recent_receipts": list(self.recent_receipts),
        }
