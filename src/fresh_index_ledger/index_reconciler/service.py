"""Service facade for depot reconciliation receipts and rollback audit trail queries."""

from __future__ import annotations

import json
from typing import Any

from fresh_index_ledger.core.epoch_db import EpochLedgerStore, LedgerError
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.shard_rollback.service import ShardRollbackService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService

from .contracts import (
    AuditTrailSummary,
    DepotInventoryTruth,
    ReconciliationReceipt,
    SkuDiscrepancy,
)
from .ledger_auditor import reconcile_segment_against_wms, sign_reconciliation_body


class IndexReconcilerService:
    """Reconciles live searchable postings with WMS inventory and records signed receipts."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store
        self._epochs = EpochActivatorService(store)
        self._segments = InvertedSegmentService(store)
        self._revoker = StockoutRevokerService(store)
        self._rollback = ShardRollbackService(store)

    def reconcile_depot(
        self,
        depot_id: str,
        physical_skus: list[dict[str, Any]] | tuple[DepotInventoryTruth, ...],
        as_of_ts: str,
    ) -> ReconciliationReceipt:
        """Compute, sign, and persist a reconciliation receipt for the depot's active epoch."""
        pointer = self._epochs.get_active_pointer(depot_id)
        if pointer is None:
            raise LedgerError(f"Cannot reconcile depot {depot_id}: no active epoch found")

        segment_payload = self._segments.load_segment_payload(pointer.active_segment_id)
        tombstone_set = self._revoker.get_active_tombstones(depot_id, pointer.active_epoch_id)

        truth_items: list[DepotInventoryTruth] = []
        for row in physical_skus:
            if isinstance(row, DepotInventoryTruth):
                truth_items.append(row)
            else:
                truth_items.append(
                    DepotInventoryTruth(
                        sku_id=str(row["sku_id"]),
                        sellable_qty=int(row["sellable_qty"]),
                        price_cents=int(row["price_cents"]),
                        shelf_life_minutes=int(row["shelf_life_minutes"]),
                    )
                )

        receipt = reconcile_segment_against_wms(
            depot_id=depot_id,
            epoch_id=pointer.active_epoch_id,
            segment_id=pointer.active_segment_id,
            fingerprint=pointer.fingerprint,
            segment_payload=segment_payload,
            revoked_skus=tombstone_set.revoked_sku_ids,
            physical_truth=tuple(truth_items),
            as_of_ts=as_of_ts,
            config=self.store.config,
        )

        with self.store.write_transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO reconciliation_receipts (
                    receipt_id, depot_id, epoch_id, as_of_ts,
                    indexed_visible_count, physical_sellable_count,
                    discrepancy_count, status, receipt_signature, payload_json, created_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt.receipt_id,
                    receipt.depot_id,
                    receipt.epoch_id,
                    receipt.as_of_ts,
                    receipt.indexed_visible_count,
                    receipt.physical_sellable_count,
                    len(receipt.discrepancies),
                    receipt.status,
                    receipt.receipt_signature,
                    json.dumps(receipt.to_dict(), ensure_ascii=False, sort_keys=True),
                    receipt.as_of_ts,
                ),
            )
        return receipt

    def verify_receipt_signature(self, receipt: ReconciliationReceipt) -> bool:
        """Recompute cryptographic digest to confirm a reconciliation receipt has not been altered."""
        expected = sign_reconciliation_body(
            depot_id=receipt.depot_id,
            epoch_id=receipt.epoch_id,
            segment_id=receipt.segment_id,
            fingerprint=receipt.fingerprint,
            as_of_ts=receipt.as_of_ts,
            indexed_visible_count=receipt.indexed_visible_count,
            physical_sellable_count=receipt.physical_sellable_count,
            revoked_count=receipt.revoked_count,
            status=receipt.status,
            discrepancies=receipt.discrepancies,
        )
        return expected == receipt.receipt_signature

    def build_audit_trail(self, depot_id: str, limit: int = 20) -> AuditTrailSummary:
        """Aggregate epoch history, rollbacks, active tombstones, and signed receipts."""
        pointer = self._epochs.get_active_pointer(depot_id)
        if pointer is None:
            raise LedgerError(f"No audit trail available for depot {depot_id}")
        history = self._epochs.list_epoch_history(depot_id)
        rollbacks = self._rollback.list_rollback_journal(depot_id)
        tombstones = self._revoker.get_active_tombstones(depot_id, pointer.active_epoch_id)

        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT payload_json FROM reconciliation_receipts
                WHERE depot_id = ?
                ORDER BY created_ts DESC, receipt_id DESC
                LIMIT ?
                """,
                (depot_id, limit),
            ).fetchall()
        receipts = tuple(json.loads(r["payload_json"]) for r in rows)

        return AuditTrailSummary(
            depot_id=depot_id,
            active_epoch_id=pointer.active_epoch_id,
            active_fingerprint=pointer.fingerprint,
            epoch_history=tuple(history),
            rollback_events=tuple(rollbacks),
            active_tombstones=tuple(entry.to_dict() for entry in tombstones.entries),
            recent_receipts=receipts,
        )

    @staticmethod
    def deserialize_discrepancies(raw_list: list[dict[str, Any]]) -> tuple[SkuDiscrepancy, ...]:
        """Reconstruct typed SkuDiscrepancy records from serialized JSON payloads."""
        return tuple(
            SkuDiscrepancy(
                sku_id=str(item["sku_id"]),
                kind=str(item["kind"]),
                severity=str(item["severity"]),
                indexed_value=item["indexed_value"],
                physical_value=item["physical_value"],
                detail=str(item["detail"]),
            )
            for item in raw_list
        )
