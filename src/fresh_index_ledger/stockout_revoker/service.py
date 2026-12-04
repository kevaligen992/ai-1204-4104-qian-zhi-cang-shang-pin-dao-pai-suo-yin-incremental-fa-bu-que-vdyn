"""Service facade for near-real-time stockout and order-cancel tombstone management."""

from __future__ import annotations

from typing import Any

from fresh_index_ledger.core.epoch_db import EpochLedgerStore

from .contracts import (
    ActiveTombstoneSet,
    RevocationBatchReceipt,
    StockoutNotice,
    TombstoneEntry,
)
from .tombstone_propagator import apply_revocation_batch


class StockoutRevokerService:
    """Applies stockout and order-cancel tombstones across active and scheduled depot epochs."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store

    def revoke_batch(
        self,
        depot_id: str,
        raw_notices: list[dict[str, Any]] | tuple[StockoutNotice, ...],
        propagate_to_scheduled: bool = True,
    ) -> RevocationBatchReceipt:
        """Accept raw dicts or StockoutNotice objects and propagate tombstones atomically."""
        parsed: list[StockoutNotice] = []
        for item in raw_notices:
            if isinstance(item, StockoutNotice):
                parsed.append(item)
            else:
                parsed.append(
                    StockoutNotice(
                        notice_id=str(item["notice_id"]),
                        depot_id=str(item.get("depot_id", depot_id)),
                        sku_id=str(item["sku_id"]),
                        reason=str(item.get("reason", "stockout")),
                        remaining_qty=int(item.get("remaining_qty", 0)),
                        order_id=str(item.get("order_id", "")),
                        sequence_no=int(item.get("sequence_no", 1)),
                        reported_ts=str(item["reported_ts"]),
                    )
                )
        return apply_revocation_batch(
            store=self.store,
            depot_id=depot_id,
            notices=tuple(parsed),
            propagate_to_scheduled=propagate_to_scheduled,
        )

    def get_active_tombstones(self, depot_id: str, epoch_id: str | None = None) -> ActiveTombstoneSet:
        """Fetch currently active (non-restored) tombstones for the given depot and epoch."""
        with self.store.read_session() as conn:
            pointer = conn.execute(
                "SELECT active_epoch_id, tombstone_version FROM depot_epochs WHERE depot_id = ?",
                (depot_id,),
            ).fetchone()
            resolved_epoch = epoch_id or (str(pointer["active_epoch_id"]) if pointer is not None else "")
            tombstone_ver = int(pointer["tombstone_version"]) if pointer is not None else 0
            if not resolved_epoch:
                return ActiveTombstoneSet(
                    depot_id=depot_id,
                    epoch_id="",
                    tombstone_version=0,
                    revoked_sku_ids=frozenset(),
                    entries=(),
                )
            rows = conn.execute(
                """
                SELECT depot_id, epoch_id, sku_id, status, reason,
                       remaining_qty, order_id, sequence_no, reported_ts
                FROM sku_tombstones
                WHERE depot_id = ? AND epoch_id = ? AND status = 'revoked'
                ORDER BY sequence_no ASC, sku_id ASC
                """,
                (depot_id, resolved_epoch),
            ).fetchall()

        entries = tuple(
            TombstoneEntry(
                depot_id=row["depot_id"],
                epoch_id=row["epoch_id"],
                sku_id=row["sku_id"],
                status=row["status"],
                reason=row["reason"],
                remaining_qty=int(row["remaining_qty"]),
                order_id=row["order_id"],
                sequence_no=int(row["sequence_no"]),
                reported_ts=row["reported_ts"],
            )
            for row in rows
        )
        return ActiveTombstoneSet(
            depot_id=depot_id,
            epoch_id=resolved_epoch,
            tombstone_version=tombstone_ver,
            revoked_sku_ids=frozenset(entry.sku_id for entry in entries),
            entries=entries,
        )
