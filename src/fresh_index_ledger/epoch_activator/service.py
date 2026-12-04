"""Service facade for front-depot atomic epoch activation, scheduling, and pointer queries."""

from __future__ import annotations

from typing import Any

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    EpochWindowConflictError,
    SegmentIntegrityError,
    format_iso_utc,
    parse_iso_utc,
)

from .contracts import EpochActivationReceipt, EpochCandidate, EpochPointerState
from .epoch_switch_guard import (
    detect_window_conflicts,
    execute_atomic_epoch_switch,
    validate_epoch_interval,
)


class EpochActivatorService:
    """Coordinates SQLite WAL atomic epoch transitions and conflict validation per depot."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store

    def activate_epoch(self, candidate: EpochCandidate) -> EpochActivationReceipt:
        """Promote a candidate epoch to active under overlap and optimistic version locks."""
        return execute_atomic_epoch_switch(self.store, candidate)

    def stage_scheduled_epoch(self, candidate: EpochCandidate) -> dict[str, Any]:
        """Reserve a future half-open effective window without flipping the active pointer."""
        norm_start, norm_end = validate_epoch_interval(candidate.window_start_ts, candidate.window_end_ts)
        norm_committed = format_iso_utc(parse_iso_utc(candidate.committed_ts))

        with self.store.write_transaction() as conn:
            seg = conn.execute(
                "SELECT depot_id FROM segment_catalog WHERE segment_id = ?",
                (candidate.segment_id,),
            ).fetchone()
            if seg is None or seg["depot_id"] != candidate.depot_id:
                raise SegmentIntegrityError(
                    f"Segment {candidate.segment_id} is missing or mismatched for depot {candidate.depot_id}"
                )

            conflicts = detect_window_conflicts(
                conn=conn,
                depot_id=candidate.depot_id,
                candidate_epoch_id=candidate.epoch_id,
                window_start_ts=norm_start,
                window_end_ts=norm_end,
            )
            if conflicts:
                first = conflicts[0]
                raise EpochWindowConflictError(
                    f"Scheduled window [{norm_start}, {norm_end}) overlaps "
                    f"{first.conflicting_epoch_id} [{first.existing_start_ts}, {first.existing_end_ts})"
                )

            conn.execute(
                """
                INSERT INTO epoch_history (
                    epoch_id, depot_id, segment_id, window_start_ts, window_end_ts,
                    status, version_applied, previous_epoch_id, committed_ts
                ) VALUES (?, ?, ?, ?, ?, 'scheduled', ?, NULL, ?)
                """,
                (
                    candidate.epoch_id,
                    candidate.depot_id,
                    candidate.segment_id,
                    norm_start,
                    norm_end,
                    candidate.expected_version,
                    norm_committed,
                ),
            )
        return {
            "depot_id": candidate.depot_id,
            "epoch_id": candidate.epoch_id,
            "segment_id": candidate.segment_id,
            "status": "scheduled",
            "window_start_ts": norm_start,
            "window_end_ts": norm_end,
        }

    def get_active_pointer(self, depot_id: str) -> EpochPointerState | None:
        """Read the current live epoch pointer state for a depot."""
        with self.store.read_session() as conn:
            row = conn.execute(
                "SELECT * FROM depot_epochs WHERE depot_id = ?",
                (depot_id,),
            ).fetchone()
        if row is None:
            return None
        return EpochPointerState(
            depot_id=row["depot_id"],
            active_epoch_id=row["active_epoch_id"],
            active_segment_id=row["active_segment_id"],
            version=int(row["version"]),
            tombstone_version=int(row["tombstone_version"]),
            cache_generation=int(row["cache_generation"]),
            fingerprint=row["fingerprint"],
            updated_ts=row["updated_ts"],
        )

    def list_epoch_history(self, depot_id: str) -> list[dict[str, Any]]:
        """Return chronological epoch history for auditing and rollback planning."""
        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT epoch_id, depot_id, segment_id, window_start_ts, window_end_ts,
                       status, version_applied, previous_epoch_id, committed_ts
                FROM epoch_history
                WHERE depot_id = ?
                ORDER BY version_applied ASC, committed_ts ASC
                """,
                (depot_id,),
            ).fetchall()
        return [dict(row) for row in rows]
