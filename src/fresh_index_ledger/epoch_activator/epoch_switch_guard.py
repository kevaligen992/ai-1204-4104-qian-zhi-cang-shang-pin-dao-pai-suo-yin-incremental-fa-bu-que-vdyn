"""SQLite WAL atomic epoch pointer switcher with interval overlap and CAS version guards."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    EpochWindowConflictError,
    SegmentIntegrityError,
    StaleEpochCommitError,
    WindowBoundaryError,
    format_iso_utc,
    parse_iso_utc,
    read_segment_verified,
)

from .contracts import EpochActivationReceipt, EpochCandidate, WindowConflictDetail

CONFLICTING_STATUSES = ("active", "scheduled")


def half_open_intervals_overlap(
    start_a: str,
    end_a: str,
    start_b: str,
    end_b: str,
) -> bool:
    """Check whether two half-open intervals [a_s, a_e) and [b_s, b_e) have non-empty intersection (TRAP-25)."""
    a_s, a_e = parse_iso_utc(start_a), parse_iso_utc(end_a)
    b_s, b_e = parse_iso_utc(start_b), parse_iso_utc(end_b)
    return a_s < b_e and b_s < a_e


def validate_epoch_interval(start_ts: str, end_ts: str) -> tuple[str, str]:
    """Ensure candidate epoch window is a valid non-empty half-open interval."""
    start_dt = parse_iso_utc(start_ts)
    end_dt = parse_iso_utc(end_ts)
    if end_dt <= start_dt:
        raise WindowBoundaryError(
            f"Epoch effective window requires start < end; got [{start_ts}, {end_ts})"
        )
    return format_iso_utc(start_dt), format_iso_utc(end_dt)


def detect_window_conflicts(
    conn: sqlite3.Connection,
    depot_id: str,
    candidate_epoch_id: str,
    window_start_ts: str,
    window_end_ts: str,
) -> list[WindowConflictDetail]:
    """Scan active and scheduled epochs for overlapping half-open windows on the same depot (TRAP-25)."""
    rows = conn.execute(
        """
        SELECT epoch_id, status, window_start_ts, window_end_ts
        FROM epoch_history
        WHERE depot_id = ? AND status IN ('active', 'scheduled') AND epoch_id != ?
        ORDER BY window_start_ts ASC
        """,
        (depot_id, candidate_epoch_id),
    ).fetchall()
    conflicts: list[WindowConflictDetail] = []
    for row in rows:
        if half_open_intervals_overlap(
            window_start_ts,
            window_end_ts,
            row["window_start_ts"],
            row["window_end_ts"],
        ):
            conflicts.append(
                WindowConflictDetail(
                    conflicting_epoch_id=row["epoch_id"],
                    conflicting_status=row["status"],
                    existing_start_ts=row["window_start_ts"],
                    existing_end_ts=row["window_end_ts"],
                    candidate_start_ts=window_start_ts,
                    candidate_end_ts=window_end_ts,
                )
            )
    return conflicts


def execute_atomic_epoch_switch(
    store: EpochLedgerStore,
    candidate: EpochCandidate,
) -> EpochActivationReceipt:
    """Atomically promote a verified segment epoch with overlap check (TRAP-25) and CAS lock (TRAP-26)."""
    norm_start, norm_end = validate_epoch_interval(candidate.window_start_ts, candidate.window_end_ts)
    norm_committed = format_iso_utc(parse_iso_utc(candidate.committed_ts))

    with store.write_transaction() as conn:
        seg_row = conn.execute(
            """
            SELECT segment_id, depot_id, segment_path, sha256_digest
            FROM segment_catalog
            WHERE segment_id = ?
            """,
            (candidate.segment_id,),
        ).fetchone()
        if seg_row is None:
            raise SegmentIntegrityError(f"Cannot activate unregistered segment: {candidate.segment_id}")
        if seg_row["depot_id"] != candidate.depot_id:
            raise SegmentIntegrityError(
                f"Segment {candidate.segment_id} belongs to depot {seg_row['depot_id']}, not {candidate.depot_id}"
            )
        read_segment_verified(Path(seg_row["segment_path"]), seg_row["sha256_digest"])

        pointer_row = conn.execute(
            """
            SELECT active_epoch_id, version, cache_generation
            FROM depot_epochs
            WHERE depot_id = ?
            """,
            (candidate.depot_id,),
        ).fetchone()
        current_version = int(pointer_row["version"]) if pointer_row is not None else 0
        previous_epoch_id = str(pointer_row["active_epoch_id"]) if pointer_row is not None else None
        prev_cache_gen = int(pointer_row["cache_generation"]) if pointer_row is not None else 0

        if candidate.expected_version != current_version:
            raise StaleEpochCommitError(
                f"Stale epoch commit rejected for depot {candidate.depot_id}: "
                f"expected_version={candidate.expected_version} != current_version={current_version}"
            )

        existing_epoch = conn.execute(
            "SELECT status FROM epoch_history WHERE epoch_id = ?",
            (candidate.epoch_id,),
        ).fetchone()
        if existing_epoch is not None and existing_epoch["status"] != "scheduled":
            raise EpochWindowConflictError(
                f"Epoch {candidate.epoch_id} already exists with status={existing_epoch['status']}"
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
                f"Effective interval [{norm_start}, {norm_end}) conflicts with "
                f"{first.conflicting_status} epoch {first.conflicting_epoch_id} "
                f"[{first.existing_start_ts}, {first.existing_end_ts})"
            )

        new_version = current_version + 1
        new_cache_gen = prev_cache_gen + 1
        new_tombstone_version = 0
        new_fingerprint = store.compute_depot_fingerprint(
            depot_id=candidate.depot_id,
            epoch_id=candidate.epoch_id,
            segment_sha256=seg_row["sha256_digest"],
            tombstone_version=new_tombstone_version,
            cache_generation=new_cache_gen,
        )

        if previous_epoch_id is not None:
            conn.execute(
                "UPDATE epoch_history SET status = 'superseded' WHERE epoch_id = ? AND status = 'active'",
                (previous_epoch_id,),
            )

        conn.execute(
            """
            INSERT OR REPLACE INTO epoch_history (
                epoch_id, depot_id, segment_id, window_start_ts, window_end_ts,
                status, version_applied, previous_epoch_id, committed_ts
            ) VALUES (?, ?, ?, ?, ?, 'active', ?, ?, ?)
            """,
            (
                candidate.epoch_id,
                candidate.depot_id,
                candidate.segment_id,
                norm_start,
                norm_end,
                new_version,
                previous_epoch_id,
                norm_committed,
            ),
        )

        conn.execute(
            """
            INSERT INTO depot_epochs (
                depot_id, active_epoch_id, active_segment_id, version,
                tombstone_version, cache_generation, fingerprint, updated_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(depot_id) DO UPDATE SET
                active_epoch_id = excluded.active_epoch_id,
                active_segment_id = excluded.active_segment_id,
                version = excluded.version,
                tombstone_version = excluded.tombstone_version,
                cache_generation = excluded.cache_generation,
                fingerprint = excluded.fingerprint,
                updated_ts = excluded.updated_ts
            """,
            (
                candidate.depot_id,
                candidate.epoch_id,
                candidate.segment_id,
                new_version,
                new_tombstone_version,
                new_cache_gen,
                new_fingerprint,
                norm_committed,
            ),
        )

        conn.execute(
            "DELETE FROM query_cache_registry WHERE depot_id = ? AND cache_generation < ?",
            (candidate.depot_id, new_cache_gen),
        )

    return EpochActivationReceipt(
        depot_id=candidate.depot_id,
        epoch_id=candidate.epoch_id,
        segment_id=candidate.segment_id,
        previous_epoch_id=previous_epoch_id,
        previous_version=current_version,
        new_version=new_version,
        cache_generation=new_cache_gen,
        fingerprint=new_fingerprint,
        window_start_ts=norm_start,
        window_end_ts=norm_end,
        committed_ts=norm_committed,
    )
