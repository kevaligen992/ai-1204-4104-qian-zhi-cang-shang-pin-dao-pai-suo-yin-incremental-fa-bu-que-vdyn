"""Service facade for atomic depot epoch rollback, fingerprint inspection, and cache purge."""

from __future__ import annotations

from typing import Any

from fresh_index_ledger.core.epoch_db import EpochLedgerStore

from .contracts import (
    CacheInvalidationTicket,
    FingerprintSnapshot,
    RollbackDirective,
    RollbackReceipt,
)
from .epoch_reverter import execute_atomic_rollback


class ShardRollbackService:
    """Manages atomic rollback of front-depot epochs and query cache invalidation."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store

    def rollback_depot(self, directive: RollbackDirective) -> RollbackReceipt:
        """Roll back the active epoch for a depot and invalidate stale cache generations."""
        return execute_atomic_rollback(self.store, directive)

    def get_fingerprint_snapshot(self, depot_id: str) -> FingerprintSnapshot | None:
        """Read current active epoch and cache-generation fingerprint for a depot."""
        with self.store.read_session() as conn:
            row = conn.execute(
                """
                SELECT depot_id, active_epoch_id, active_segment_id,
                       version, tombstone_version, cache_generation, fingerprint
                FROM depot_epochs
                WHERE depot_id = ?
                """,
                (depot_id,),
            ).fetchone()
        if row is None:
            return None
        return FingerprintSnapshot(
            depot_id=row["depot_id"],
            active_epoch_id=row["active_epoch_id"],
            active_segment_id=row["active_segment_id"],
            version=int(row["version"]),
            tombstone_version=int(row["tombstone_version"]),
            cache_generation=int(row["cache_generation"]),
            fingerprint=row["fingerprint"],
        )

    def purge_depot_cache(self, depot_id: str) -> CacheInvalidationTicket:
        """Explicitly rotate cache_generation and purge cached query entries for a depot (TRAP-54)."""
        with self.store.write_transaction() as conn:
            row = conn.execute(
                """
                SELECT active_epoch_id, active_segment_id, tombstone_version, cache_generation, fingerprint
                FROM depot_epochs
                WHERE depot_id = ?
                """,
                (depot_id,),
            ).fetchone()
            if row is None:
                return CacheInvalidationTicket(
                    depot_id=depot_id,
                    previous_cache_generation=0,
                    new_cache_generation=0,
                    invalidated_entries=0,
                    old_fingerprint="",
                    new_fingerprint="",
                )
            seg_row = conn.execute(
                "SELECT sha256_digest FROM segment_catalog WHERE segment_id = ?",
                (row["active_segment_id"],),
            ).fetchone()
            seg_digest = str(seg_row["sha256_digest"]) if seg_row is not None else str(row["active_segment_id"])
            old_gen = int(row["cache_generation"])
            new_gen = old_gen + 1
            old_fp = str(row["fingerprint"])
            new_fp = self.store.compute_depot_fingerprint(
                depot_id=depot_id,
                epoch_id=row["active_epoch_id"],
                segment_sha256=seg_digest,
                tombstone_version=int(row["tombstone_version"]),
                cache_generation=new_gen,
            )
            conn.execute(
                "UPDATE depot_epochs SET cache_generation = ?, fingerprint = ? WHERE depot_id = ?",
                (new_gen, new_fp, depot_id),
            )
            cur = conn.execute(
                "DELETE FROM query_cache_registry WHERE depot_id = ?",
                (depot_id,),
            )
            deleted_cnt = int(cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0)
        return CacheInvalidationTicket(
            depot_id=depot_id,
            previous_cache_generation=old_gen,
            new_cache_generation=new_gen,
            invalidated_entries=deleted_cnt,
            old_fingerprint=old_fp,
            new_fingerprint=new_fp,
        )

    def list_rollback_journal(self, depot_id: str) -> list[dict[str, Any]]:
        """Return chronological rollback audit events for a depot."""
        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT rollback_id, depot_id, from_epoch_id, to_epoch_id, reason,
                       old_fingerprint, new_fingerprint, invalidated_cache_count, executed_ts
                FROM rollback_journal
                WHERE depot_id = ?
                ORDER BY executed_ts ASC, rollback_id ASC
                """,
                (depot_id,),
            ).fetchall()
        return [dict(row) for row in rows]
