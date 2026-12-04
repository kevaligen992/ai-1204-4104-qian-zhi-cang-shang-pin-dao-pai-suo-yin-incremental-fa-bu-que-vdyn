"""Inventory-vs-segment reconciliation algorithm and cryptographic receipt signing."""

from __future__ import annotations

from typing import Any

from fresh_index_ledger.core.epoch_db import (
    canonical_sha256,
    format_iso_utc,
    parse_iso_utc,
)

from .contracts import DepotInventoryTruth, ReconciliationReceipt, SkuDiscrepancy


def _window_active_at(doc: dict[str, Any], as_of_ts: str) -> bool:
    instant = parse_iso_utc(as_of_ts)
    start_dt = parse_iso_utc(str(doc["effective_start_ts"]))
    end_dt = parse_iso_utc(str(doc["effective_end_ts"]))
    return start_dt <= instant < end_dt


def compute_visible_indexed_skus(
    segment_payload: dict[str, Any],
    revoked_skus: frozenset[str],
    as_of_ts: str,
) -> dict[str, dict[str, Any]]:
    """Extract the exact set of SKUs currently searchable at as_of_ts after tombstones and windows."""
    documents: dict[str, dict[str, Any]] = segment_payload.get("documents", {})
    visible: dict[str, dict[str, Any]] = {}
    for sku_id, doc in documents.items():
        if sku_id in revoked_skus:
            continue
        if int(doc.get("stock_qty", 0)) <= 0:
            continue
        if not _window_active_at(doc, as_of_ts):
            continue
        visible[sku_id] = doc
    return visible


def sign_reconciliation_body(
    depot_id: str,
    epoch_id: str,
    segment_id: str,
    fingerprint: str,
    as_of_ts: str,
    indexed_visible_count: int,
    physical_sellable_count: int,
    revoked_count: int,
    status: str,
    discrepancies: tuple[SkuDiscrepancy, ...],
) -> str:
    """Generate deterministic SHA-256 signature binding receipt counts, fingerprint, and diffs."""
    body = {
        "depot_id": depot_id,
        "epoch_id": epoch_id,
        "segment_id": segment_id,
        "fingerprint": fingerprint,
        "as_of_ts": as_of_ts,
        "indexed_visible_count": indexed_visible_count,
        "physical_sellable_count": physical_sellable_count,
        "revoked_count": revoked_count,
        "status": status,
        "discrepancies": [d.to_dict() for d in discrepancies],
    }
    return canonical_sha256(body)


def reconcile_segment_against_wms(
    depot_id: str,
    epoch_id: str,
    segment_id: str,
    fingerprint: str,
    segment_payload: dict[str, Any],
    revoked_skus: frozenset[str],
    physical_truth: tuple[DepotInventoryTruth, ...],
    as_of_ts: str,
    config: dict[str, Any],
) -> ReconciliationReceipt:
    """Compare live visible inverted segment SKUs against front-depot physical WMS truth."""
    norm_ts = format_iso_utc(parse_iso_utc(as_of_ts))
    rev_cfg = config.get("revocation", {})
    rec_cfg = config.get("reconciliation", {})
    safety_floor = int(rev_cfg.get("safety_stock_floor", 2))
    price_tol = int(rec_cfg.get("price_drift_tolerance_cents", 5))
    shelf_tol = int(rec_cfg.get("shelf_life_drift_minutes", 15))

    visible_docs = compute_visible_indexed_skus(segment_payload, revoked_skus, norm_ts)
    wms_by_sku = {item.sku_id: item for item in physical_truth}
    sellable_wms = {
        sku_id: item for sku_id, item in wms_by_sku.items() if item.sellable_qty > safety_floor
    }

    discrepancies: list[SkuDiscrepancy] = []
    all_sku_ids = sorted(set(visible_docs.keys()) | set(wms_by_sku.keys()))

    for sku_id in all_sku_ids:
        idx_doc = visible_docs.get(sku_id)
        phys = wms_by_sku.get(sku_id)
        phys_sellable = phys is not None and phys.sellable_qty > safety_floor

        if idx_doc is not None and not phys_sellable:
            phys_qty = phys.sellable_qty if phys is not None else 0
            discrepancies.append(
                SkuDiscrepancy(
                    sku_id=sku_id,
                    kind="PHANTOM_SELLABLE",
                    severity="HIGH",
                    indexed_value={"stock_qty": int(idx_doc["stock_qty"]), "visible": True},
                    physical_value={"sellable_qty": phys_qty, "safety_floor": safety_floor},
                    detail=f"SKU {sku_id} is visible in index but WMS sellable_qty={phys_qty} <= floor={safety_floor}",
                )
            )
            continue

        if idx_doc is None and phys_sellable and phys is not None:
            reason = "revoked_by_tombstone" if sku_id in revoked_skus else "absent_or_window_inactive"
            discrepancies.append(
                SkuDiscrepancy(
                    sku_id=sku_id,
                    kind="MISSING_FROM_INDEX",
                    severity="MEDIUM",
                    indexed_value={"visible": False, "reason": reason},
                    physical_value={"sellable_qty": phys.sellable_qty},
                    detail=f"SKU {sku_id} is sellable in WMS (qty={phys.sellable_qty}) but hidden ({reason})",
                )
            )
            continue

        if idx_doc is not None and phys is not None and phys_sellable:
            idx_price = int(idx_doc["price_cents"])
            if abs(idx_price - phys.price_cents) > price_tol:
                discrepancies.append(
                    SkuDiscrepancy(
                        sku_id=sku_id,
                        kind="PRICE_DRIFT",
                        severity="MEDIUM",
                        indexed_value=idx_price,
                        physical_value=phys.price_cents,
                        detail=f"SKU {sku_id} price drift {idx_price} vs WMS {phys.price_cents} cents",
                    )
                )
            idx_shelf = int(idx_doc["shelf_life_minutes"])
            if abs(idx_shelf - phys.shelf_life_minutes) > shelf_tol:
                discrepancies.append(
                    SkuDiscrepancy(
                        sku_id=sku_id,
                        kind="SHELF_LIFE_DRIFT",
                        severity="LOW",
                        indexed_value=idx_shelf,
                        physical_value=phys.shelf_life_minutes,
                        detail=f"SKU {sku_id} shelf life {idx_shelf}m vs WMS {phys.shelf_life_minutes}m",
                    )
                )

    discrepancy_tuple = tuple(discrepancies)
    has_high = any(item.severity == "HIGH" for item in discrepancy_tuple)
    if not discrepancy_tuple:
        status = "RECONCILED_OK"
    elif has_high:
        status = "CRITICAL_DRIFT"
    else:
        status = "MINOR_DRIFT"

    signature = sign_reconciliation_body(
        depot_id=depot_id,
        epoch_id=epoch_id,
        segment_id=segment_id,
        fingerprint=fingerprint,
        as_of_ts=norm_ts,
        indexed_visible_count=len(visible_docs),
        physical_sellable_count=len(sellable_wms),
        revoked_count=len(revoked_skus),
        status=status,
        discrepancies=discrepancy_tuple,
    )
    receipt_id = "rcp-" + signature[:16]
    return ReconciliationReceipt(
        receipt_id=receipt_id,
        depot_id=depot_id,
        epoch_id=epoch_id,
        segment_id=segment_id,
        fingerprint=fingerprint,
        as_of_ts=norm_ts,
        indexed_visible_count=len(visible_docs),
        physical_sellable_count=len(sellable_wms),
        revoked_count=len(revoked_skus),
        status=status,
        discrepancies=discrepancy_tuple,
        receipt_signature=signature,
    )
