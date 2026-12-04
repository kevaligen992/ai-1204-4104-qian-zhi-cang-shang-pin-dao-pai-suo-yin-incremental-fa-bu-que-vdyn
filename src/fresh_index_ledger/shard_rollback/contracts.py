"""Public data contracts for atomic shard rollback and cache/fingerprint invalidation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RollbackDirective:
    """Operator or automated trigger requesting rollback of a front depot's active epoch."""

    depot_id: str
    reason: str
    executed_ts: str
    target_epoch_id: str | None = None
    expected_version: int | None = None
    preserve_revocations: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "reason": self.reason,
            "executed_ts": self.executed_ts,
            "target_epoch_id": self.target_epoch_id,
            "expected_version": self.expected_version,
            "preserve_revocations": self.preserve_revocations,
        }


@dataclass(frozen=True)
class CacheInvalidationTicket:
    """Proof that pre-rollback cached query responses were purged and fingerprint rotated."""

    depot_id: str
    previous_cache_generation: int
    new_cache_generation: int
    invalidated_entries: int
    old_fingerprint: str
    new_fingerprint: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "previous_cache_generation": self.previous_cache_generation,
            "new_cache_generation": self.new_cache_generation,
            "invalidated_entries": self.invalidated_entries,
            "old_fingerprint": self.old_fingerprint,
            "new_fingerprint": self.new_fingerprint,
        }


@dataclass(frozen=True)
class FingerprintSnapshot:
    """Current depot state fingerprint used to guard query cache validity."""

    depot_id: str
    active_epoch_id: str
    active_segment_id: str
    version: int
    tombstone_version: int
    cache_generation: int
    fingerprint: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "active_epoch_id": self.active_epoch_id,
            "active_segment_id": self.active_segment_id,
            "version": self.version,
            "tombstone_version": self.tombstone_version,
            "cache_generation": self.cache_generation,
            "fingerprint": self.fingerprint,
        }


@dataclass(frozen=True)
class RollbackReceipt:
    """Signed rollback execution confirmation including cache invalidation ticket."""

    rollback_id: str
    depot_id: str
    from_epoch_id: str
    to_epoch_id: str
    to_segment_id: str
    new_version: int
    carried_tombstones: int
    reason: str
    executed_ts: str
    cache_invalidation: CacheInvalidationTicket

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback_id": self.rollback_id,
            "depot_id": self.depot_id,
            "from_epoch_id": self.from_epoch_id,
            "to_epoch_id": self.to_epoch_id,
            "to_segment_id": self.to_segment_id,
            "new_version": self.new_version,
            "carried_tombstones": self.carried_tombstones,
            "reason": self.reason,
            "executed_ts": self.executed_ts,
            "cache_invalidation": self.cache_invalidation.to_dict(),
        }
