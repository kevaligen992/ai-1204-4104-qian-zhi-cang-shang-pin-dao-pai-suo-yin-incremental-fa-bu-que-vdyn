"""Atomic epoch rollback executor with segment verification and cache/fingerprint invalidation."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    RollbackTargetError,
    SegmentIntegrityError,
    StaleEpochCommitError,
    canonical_sha256,
    format_iso_utc,
    parse_iso_utc,
    read_segment_verified,
)

from .contracts import CacheInvalidationTicket, RollbackDirective, RollbackReceipt


def _resolve_target_epoch_row(
    conn: sqlite3.Connection,
    depot_id: str,
    current_epoch_id: str,
    explicit_target: str | None,
) -> sqlite3.Row:
    if explicit_target:
        if explicit_target == current_epoch_id:
            raise RollbackTargetError(f"Target epoch {explicit_target} is already active on depot {depot_id}")
        row = conn.execute(
            """
            SELECT epoch_id, depot_id, segment_id, status
            FROM epoch_history
            WHERE depot_id = ? AND epoch_id = ?
            """,
            (depot_id, explicit_target),
        ).fetchone()
        if row is None:
            raise RollbackTargetError(f"Target epoch {explicit_target} not found for depot {depot_id}")
        return row

    current_hist = conn.execute(
        "SELECT previous_epoch_id FROM epoch_history WHERE epoch_id = ?",
        (current_epoch_id,),
    ).fetchone()
    prev_id = str(current_hist["previous_epoch_id"]) if current_hist and current_hist["previous_epoch_id"] else None
    if not prev_id:
        raise RollbackTargetError(f"Depot {depot_id} epoch {current_epoch_id} has no prior epoch to roll back to")

    row = conn.execute(
        """
        SELECT epoch_id, depot_id, segment_id, status
        FROM epoch_history
        WHERE depot_id = ? AND epoch_id = ?
        """,
        (depot_id, prev_id),
    ).fetchone()
    if row is None:
        raise RollbackTargetError(f"Prior epoch {prev_id} missing from history for depot {depot_id}")
    return row


def _carry_forward_active_revocations(
    conn: sqlite3.Connection,
    depot_id: str,
    from_epoch_id: str,
    to_epoch_id: str,
) -> int:
    """Carry active stockout tombstones from rolled-back epoch to restored epoch so out-of-stock SKUs stay hidden."""
    source_rows = conn.execute(
        """
        SELECT sku_id, status, reason, remaining_qty, order_id, sequence_no, reported_ts
        FROM sku_tombstones
        WHERE depot_id = ? AND epoch_id = ? AND status = 'revoked'
        """,
        (depot_id, from_epoch_id),
    ).fetchall()
    carried = 0
    for row in source_rows:
        existing = conn.execute(
            """
            SELECT sequence_no FROM sku_tombstones
            WHERE depot_id = ? AND epoch_id = ? AND sku_id = ?
            """,
            (depot_id, to_epoch_id, row["sku_id"]),
        ).fetchone()
        if existing is not None and int(existing["sequence_no"]) >= int(row["sequence_no"]):
            continue
        conn.execute(
            """
            INSERT INTO sku_tombstones (
                depot_id, epoch_id, sku_id, status, reason,
                remaining_qty, order_id, sequence_no, reported_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(depot_id, epoch_id, sku_id) DO UPDATE SET
                status = excluded.status,
                reason = excluded.reason,
                remaining_qty = excluded.remaining_qty,
                order_id = excluded.order_id,
                sequence_no = excluded.sequence_no,
                reported_ts = excluded.reported_ts
            """,
            (
                depot_id,
                to_epoch_id,
                row["sku_id"],
                row["status"],
                row["reason"],
                int(row["remaining_qty"]),
                row["order_id"],
                int(row["sequence_no"]),
                row["reported_ts"],
            ),
        )
        carried += 1
    return carried


def execute_atomic_rollback(
    store: EpochLedgerStore,
    directive: RollbackDirective,
) -> RollbackReceipt:
    """Revert active depot pointer atomically and invalidate all stale query caches & fingerprints (TRAP-54)."""
    norm_ts = format_iso_utc(parse_iso_utc(directive.executed_ts))
    reason = directive.reason.strip() or "operator_rollback"

    with store.write_transaction() as conn:
        pointer = conn.execute(
            """
            SELECT active_epoch_id, active_segment_id, version, tombstone_version, cache_generation, fingerprint
            FROM depot_epochs
            WHERE depot_id = ?
            """,
            (directive.depot_id,),
        ).fetchone()
        if pointer is None:
            raise RollbackTargetError(f"Depot {directive.depot_id} has no active epoch to roll back")

        current_epoch_id = str(pointer["active_epoch_id"])
        current_version = int(pointer["version"])
        prev_cache_gen = int(pointer["cache_generation"])
        old_fingerprint = str(pointer["fingerprint"])

        if directive.expected_version is not None and directive.expected_version != current_version:
            raise StaleEpochCommitError(
                f"Rollback version conflict for depot {directive.depot_id}: "
                f"expected={directive.expected_version} != current={current_version}"
            )

        target_row = _resolve_target_epoch_row(
            conn=conn,
            depot_id=directive.depot_id,
            current_epoch_id=current_epoch_id,
            explicit_target=directive.target_epoch_id,
        )
        target_epoch_id = str(target_row["epoch_id"])
        target_segment_id = str(target_row["segment_id"])

        seg_row = conn.execute(
            "SELECT segment_path, sha256_digest FROM segment_catalog WHERE segment_id = ?",
            (target_segment_id,),
        ).fetchone()
        if seg_row is None:
            raise SegmentIntegrityError(f"Target rollback segment missing in catalog: {target_segment_id}")
        read_segment_verified(Path(seg_row["segment_path"]), seg_row["sha256_digest"])

        carried_tombstones = 0
        if directive.preserve_revocations:
            carried_tombstones = _carry_forward_active_revocations(
                conn=conn,
                depot_id=directive.depot_id,
                from_epoch_id=current_epoch_id,
                to_epoch_id=target_epoch_id,
            )

        tomb_count_row = conn.execute(
            """
            SELECT COUNT(*) AS cnt FROM sku_tombstones
            WHERE depot_id = ? AND epoch_id = ? AND status = 'revoked'
            """,
            (directive.depot_id, target_epoch_id),
        ).fetchone()
        restored_tombstone_version = int(tomb_count_row["cnt"]) if tomb_count_row is not None else 0

        new_version = current_version + 1
        new_cache_gen = prev_cache_gen + 1
        new_fingerprint = store.compute_depot_fingerprint(
            depot_id=directive.depot_id,
            epoch_id=target_epoch_id,
            segment_sha256=seg_row["sha256_digest"],
            tombstone_version=restored_tombstone_version,
            cache_generation=new_cache_gen,
        )

        conn.execute(
            "UPDATE epoch_history SET status = 'rolled_back' WHERE epoch_id = ?",
            (current_epoch_id,),
        )
        conn.execute(
            "UPDATE epoch_history SET status = 'active' WHERE epoch_id = ?",
            (target_epoch_id,),
        )
        conn.execute(
            """
            UPDATE depot_epochs
            SET active_epoch_id = ?,
                active_segment_id = ?,
                version = ?,
                tombstone_version = ?,
                cache_generation = ?,
                fingerprint = ?,
                updated_ts = ?
            WHERE depot_id = ?
            """,
            (
                target_epoch_id,
                target_segment_id,
                new_version,
                restored_tombstone_version,
                new_cache_gen,
                new_fingerprint,
                norm_ts,
                directive.depot_id,
            ),
        )

        cursor = conn.execute(
            "DELETE FROM query_cache_registry WHERE depot_id = ?",
            (directive.depot_id,),
        )
        invalidated_count = int(cursor.rowcount if cursor.rowcount is not None and cursor.rowcount >= 0 else 0)

        rollback_id = "rbk-" + canonical_sha256(
            {
                "depot_id": directive.depot_id,
                "from": current_epoch_id,
                "to": target_epoch_id,
                "version": new_version,
                "executed_ts": norm_ts,
            }
        )[:14]

        conn.execute(
            """
            INSERT INTO rollback_journal (
                rollback_id, depot_id, from_epoch_id, to_epoch_id, reason,
                old_fingerprint, new_fingerprint, invalidated_cache_count, executed_ts
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                rollback_id,
                directive.depot_id,
                current_epoch_id,
                target_epoch_id,
                reason,
                old_fingerprint,
                new_fingerprint,
                invalidated_count,
                norm_ts,
            ),
        )

    ticket = CacheInvalidationTicket(
        depot_id=directive.depot_id,
        previous_cache_generation=prev_cache_gen,
        new_cache_generation=new_cache_gen,
        invalidated_entries=invalidated_count,
        old_fingerprint=old_fingerprint,
        new_fingerprint=new_fingerprint,
    )
    return RollbackReceipt(
        rollback_id=rollback_id,
        depot_id=directive.depot_id,
        from_epoch_id=current_epoch_id,
        to_epoch_id=target_epoch_id,
        to_segment_id=target_segment_id,
        new_version=new_version,
        carried_tombstones=carried_tombstones,
        reason=reason,
        executed_ts=norm_ts,
        cache_invalidation=ticket,
    )
