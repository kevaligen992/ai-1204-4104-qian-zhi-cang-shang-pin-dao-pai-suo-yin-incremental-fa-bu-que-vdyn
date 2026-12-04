"""Public contracts for atomic front-depot epoch switching and optimistic concurrency state."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class EpochCandidate:
    """Candidate epoch ready for atomic pointer promotion on a front depot."""

    depot_id: str
    epoch_id: str
    segment_id: str
    window_start_ts: str
    window_end_ts: str
    expected_version: int
    committed_ts: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "segment_id": self.segment_id,
            "window_start_ts": self.window_start_ts,
            "window_end_ts": self.window_end_ts,
            "expected_version": self.expected_version,
            "committed_ts": self.committed_ts,
        }


@dataclass(frozen=True)
class WindowConflictDetail:
    """Describes an overlapping effective interval between candidate and existing epoch."""

    conflicting_epoch_id: str
    conflicting_status: str
    existing_start_ts: str
    existing_end_ts: str
    candidate_start_ts: str
    candidate_end_ts: str

    def to_dict(self) -> dict[str, str]:
        return {
            "conflicting_epoch_id": self.conflicting_epoch_id,
            "conflicting_status": self.conflicting_status,
            "existing_start_ts": self.existing_start_ts,
            "existing_end_ts": self.existing_end_ts,
            "candidate_start_ts": self.candidate_start_ts,
            "candidate_end_ts": self.candidate_end_ts,
        }


@dataclass(frozen=True)
class EpochPointerState:
    """Current live pointer snapshot for a front depot in SQLite WAL."""

    depot_id: str
    active_epoch_id: str
    active_segment_id: str
    version: int
    tombstone_version: int
    cache_generation: int
    fingerprint: str
    updated_ts: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "active_epoch_id": self.active_epoch_id,
            "active_segment_id": self.active_segment_id,
            "version": self.version,
            "tombstone_version": self.tombstone_version,
            "cache_generation": self.cache_generation,
            "fingerprint": self.fingerprint,
            "updated_ts": self.updated_ts,
        }


@dataclass(frozen=True)
class EpochActivationReceipt:
    """Atomic switch confirmation returned after advancing a depot epoch pointer."""

    depot_id: str
    epoch_id: str
    segment_id: str
    previous_epoch_id: str | None
    previous_version: int
    new_version: int
    cache_generation: int
    fingerprint: str
    window_start_ts: str
    window_end_ts: str
    committed_ts: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            "epoch_id": self.epoch_id,
            "segment_id": self.segment_id,
            "previous_epoch_id": self.previous_epoch_id,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "cache_generation": self.cache_generation,
            "fingerprint": self.fingerprint,
            "window_start_ts": self.window_start_ts,
            "window_end_ts": self.window_end_ts,
            "committed_ts": self.committed_ts,
        }
