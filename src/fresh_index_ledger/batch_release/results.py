"""Delivered release-result contracts for the batch release entry."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .contracts import (
    DECISION_LABELS_ZH,
    STATE_LABELS_ZH,
    STATE_KEPT_OLD,
    STATE_RELEASED_NEW,
)


@dataclass(frozen=True)
class DepotReleaseOutcome:
    """Per-depot delivered verdict: new batch live or previous version retained."""

    depot_id: str
    release_state: str
    release_label: str
    retry_action: str
    idempotent_replay: bool
    included_in_request: bool
    attempt_no: int
    batch_epoch_id: str
    active_epoch_before: str | None
    active_epoch_after: str | None
    version_before: int | None
    version_after: int | None
    segment_id: str | None
    failure_code: str | None
    failure_detail: str | None
    contaminates_shared: bool
    contamination_evidence: tuple[dict[str, Any], ...]
    basis: tuple[str, ...]
    ingest_summary: dict[str, Any] | None = None
    activation: dict[str, Any] | None = None

    @property
    def released_new_batch(self) -> bool:
        return self.release_state == STATE_RELEASED_NEW

    @property
    def kept_previous_version(self) -> bool:
        return self.release_state == STATE_KEPT_OLD

    def to_dict(self) -> dict[str, Any]:
        return {
            "depot_id": self.depot_id,
            # Primary machine-readable mark plus common aliases.
            "release_state": self.release_state,
            "result": self.release_state,
            "state": self.release_state,
            "release_label": self.release_label,
            "label": self.release_label,
            "released_new_batch": self.released_new_batch,
            "kept_previous_version": self.kept_previous_version,
            "on_new_batch": self.released_new_batch,
            "retry_action": self.retry_action,
            "idempotent_replay": self.idempotent_replay,
            "already_released": self.idempotent_replay,
            "included_in_request": self.included_in_request,
            "attempt_no": self.attempt_no,
            "batch_epoch_id": self.batch_epoch_id,
            "epoch_id": self.batch_epoch_id,
            "active_epoch_before": self.active_epoch_before,
            "previous_epoch_id": self.active_epoch_before,
            "active_epoch_after": self.active_epoch_after,
            "version_before": self.version_before,
            "previous_version": self.version_before,
            "version_after": self.version_after,
            "new_version": self.version_after,
            "segment_id": self.segment_id,
            "failure_code": self.failure_code,
            "error_code": self.failure_code,
            "failure_detail": self.failure_detail,
            "detail": self.failure_detail,
            "contaminates_shared": self.contaminates_shared,
            "contamination_evidence": list(self.contamination_evidence),
            "basis": list(self.basis),
            "ingest": self.ingest_summary,
            "activation": self.activation,
        }


@dataclass(frozen=True)
class PriceCaliberItem:
    sku_id: str
    new_price_cents: int | None
    old_price_cents_by_depot: dict[str, int]
    depots_on_new_batch: tuple[str, ...]
    depots_kept_old: tuple[str, ...]
    price_spread_cents: int | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "sku_id": self.sku_id,
            "new_price_cents": self.new_price_cents,
            "old_price_cents_by_depot": dict(self.old_price_cents_by_depot),
            "depots_on_new_batch": list(self.depots_on_new_batch),
            "depots_kept_old": list(self.depots_kept_old),
            "price_spread_cents": self.price_spread_cents,
        }


@dataclass(frozen=True)
class PriceCaliberReport:
    """Cross-depot consistency report for the batch-shared price caliber."""

    caliber_id: str | None
    status: str
    shared_sku_ids: tuple[str, ...]
    items: tuple[PriceCaliberItem, ...]
    basis: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "caliber_id": self.caliber_id,
            "status": self.status,
            "shared_sku_ids": list(self.shared_sku_ids),
            "items": [item.to_dict() for item in self.items],
            "basis": self.basis,
        }


CALIBER_UNIFIED = "UNIFIED_NEW_BATCH"
CALIBER_SPLIT = "SPLIT_DIVERGENCE"
CALIBER_ALL_OLD = "ALL_DEPOTS_RETAIN_OLD"
CALIBER_NO_SCOPE = "NO_SHARED_PRICE_SCOPE"


@dataclass(frozen=True)
class BatchReleaseResult:
    """Top-level delivered release result for one batch invocation."""

    batch_id: str
    batch_name: str
    released_ts: str
    attempt_no: int
    request_digest: str
    decision: str
    decision_label: str
    batch_status: str
    policy: str
    contaminated_shared_data: bool
    arbitration: dict[str, Any]
    decision_basis: tuple[str, ...]
    depots: tuple[DepotReleaseOutcome, ...]
    price_caliber: PriceCaliberReport

    @property
    def summary(self) -> dict[str, int]:
        released = sum(1 for d in self.depots if d.released_new_batch)
        kept = sum(1 for d in self.depots if d.kept_previous_version)
        replays = sum(1 for d in self.depots if d.idempotent_replay)
        failures = sum(1 for d in self.depots if d.failure_code is not None and d.kept_previous_version)
        return {
            "depot_total": len(self.depots),
            "released_new": released,
            "kept_old": kept,
            "idempotent_replays": replays,
            "failed_or_blocked": failures,
            "contaminated_shared": 1 if self.contaminated_shared_data else 0,
        }

    def to_dict(self) -> dict[str, Any]:
        depot_dicts = [d.to_dict() for d in self.depots]
        return {
            "batch_id": self.batch_id,
            "batch_name": self.batch_name,
            "released_ts": self.released_ts,
            "attempt_no": self.attempt_no,
            "request_digest": self.request_digest,
            "decision": self.decision,
            "arbitration_decision": self.decision,
            "decision_label": self.decision_label,
            "batch_status": self.batch_status,
            "policy": self.policy,
            "contaminated_shared_data": self.contaminated_shared_data,
            "decision_basis": list(self.decision_basis),
            "arbitration": self.arbitration,
            "depots": depot_dicts,
            "depot_results": depot_dicts,
            "depot_release_results": depot_dicts,
            "summary": self.summary,
            "price_caliber": self.price_caliber.to_dict(),
        }


def label_for_state(state: str) -> str:
    return STATE_LABELS_ZH.get(state, state)


def label_for_decision(decision: str) -> str:
    return DECISION_LABELS_ZH.get(decision, decision)


__all__ = [
    "BatchReleaseResult",
    "DepotReleaseOutcome",
    "PriceCaliberItem",
    "PriceCaliberReport",
    "CALIBER_ALL_OLD",
    "CALIBER_NO_SCOPE",
    "CALIBER_SPLIT",
    "CALIBER_UNIFIED",
    "label_for_decision",
    "label_for_state",
]
