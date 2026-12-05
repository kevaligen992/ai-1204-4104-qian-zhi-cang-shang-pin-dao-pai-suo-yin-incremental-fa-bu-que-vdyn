"""Public contracts for the multi-depot batch release entry (M8).

A batch envelope carries one shared batch identity (``batch_id``), an optional
batch-shared data scope (uniform price adjustments / catalog master / promotion
caliber) and a list of per-depot submissions.  The release service adjudicates
whether a depot validation failure contaminates the batch-shared caliber,
records the ruling basis, and delivers a per-depot new-batch vs retained-old
result that is safe to retry idempotently.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from fresh_index_ledger.core.epoch_db import LedgerError


# ---------------------------------------------------------------------------
# Ruling decisions for one batch release attempt
# ---------------------------------------------------------------------------

DECISION_RELEASE_ALL = "RELEASE_ALL"
"""Every actionable depot passed validation and was switched to the new batch."""

DECISION_PARTIAL_RELEASE = "PARTIAL_RELEASE"
"""Depot-local failures were isolated: valid depots released, failed depots keep old."""

DECISION_ABORT_BATCH = "ABORT_BATCH"
"""Shared batch data contamination (or all-or-nothing policy): no depot switches."""

DECISION_LABELS_ZH: dict[str, str] = {
    DECISION_RELEASE_ALL: "整批全部仓已上线新批",
    DECISION_PARTIAL_RELEASE: "部分仓上线新批，失败仓保留旧版",
    DECISION_ABORT_BATCH: "整批停发，全部仓保留旧版可售结果",
}

# Aggregate batch status persisted on batch_release.
BATCH_STATUS_RELEASED_ALL = "RELEASED_ALL"
BATCH_STATUS_PARTIAL = "PARTIAL_RELEASED"
BATCH_STATUS_ABORTED = "ABORTED"

# ---------------------------------------------------------------------------
# Per-depot delivered release states (the explicit new-batch / old-version mark)
# ---------------------------------------------------------------------------

STATE_RELEASED_NEW = "RELEASED_NEW_BATCH"
"""The depot's active epoch pointer was switched to this batch's new epoch."""

STATE_KEPT_OLD = "KEPT_OLD_VERSION"
"""The depot keeps its previous active epoch and sellable index untouched."""

STATE_LABELS_ZH: dict[str, str] = {
    STATE_RELEASED_NEW: "已上线新批",
    STATE_KEPT_OLD: "保留旧版可售结果",
}

# Retry action markers recorded on each depot outcome.
ACTION_RELEASED = "RELEASED"
ACTION_KEPT_OLD = "KEPT_OLD"
ACTION_IDEMPOTENT_SKIP = "IDEMPOTENT_SKIP"
ACTION_NOT_RESUBMITTED = "NOT_RESUBMITTED"
ACTION_BLOCKED_ABORT = "BLOCKED_BY_BATCH_ABORT"

# ---------------------------------------------------------------------------
# Arbitration policies and validation gates
# ---------------------------------------------------------------------------

POLICY_ARBITRATE = "arbitrate"
"""Default: system judges shared-data contamination and rules partial vs abort."""

POLICY_ALL_OR_NOTHING = "all_or_nothing"
"""Legacy stop-the-whole-batch semantics: any depot failure aborts every depot."""

POLICY_PARTIAL = "partial"
"""Explicit best-effort: every independently valid depot releases regardless."""

VALID_POLICIES = frozenset({POLICY_ARBITRATE, POLICY_ALL_OR_NOTHING, POLICY_PARTIAL})

GATE_ANY_REJECTED = "any_rejected"
"""Any quarantined (rejected) delta record blocks that depot from the new batch."""

GATE_HARD_ERRORS_ONLY = "hard_errors_only"
"""Per-event quarantine is tolerated; only envelope/guard exceptions block."""

VALID_GATES = frozenset({GATE_ANY_REJECTED, GATE_HARD_ERRORS_ONLY})

# ---------------------------------------------------------------------------
# Failure / evidence codes
# ---------------------------------------------------------------------------

FAIL_BATCH_REQUEST = "BATCH_REQUEST_INVALID"
FAIL_DEPOT_VALIDATION = "DEPOT_VALIDATION_REJECTED"
FAIL_SHARED_DATA = "SHARED_BATCH_DATA_CONTAMINATED"
FAIL_BATCH_ABORT = "BATCH_DECISION_ABORT"
FAIL_EPOCH_CONFLICT = "EPOCH_WINDOW_CONFLICT"
FAIL_STALE_VERSION = "STALE_EXPECTED_VERSION"
FAIL_SEGMENT_INTEGRITY = "SEGMENT_INTEGRITY"
FAIL_PUBLISH = "BATCH_DEPOT_PUBLISH_FAILED"


class BatchRequestError(ValueError):
    """The batch release envelope is malformed (maps to HTTP 400)."""


class BatchReleaseError(LedgerError):
    """Operational failure while executing a batch release (maps to HTTP 422)."""


# ---------------------------------------------------------------------------
# Request contracts
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SharedBlock:
    """One canonical batch-shared data block (e.g. a uniform price adjustment)."""

    block_id: str
    kind: str
    records: tuple[dict[str, Any], ...]
    scope_sku_ids: frozenset[str]
    shared_event_ids: frozenset[str]
    applies_to_depots: frozenset[str] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "block_id": self.block_id,
            "kind": self.kind,
            "record_count": len(self.records),
            "scope_sku_ids": sorted(self.scope_sku_ids),
            "shared_event_ids": sorted(self.shared_event_ids),
            "applies_to_depots": sorted(self.applies_to_depots) if self.applies_to_depots else "*",
        }


@dataclass(frozen=True)
class SharedScope:
    """Declared batch-common caliber: shared event ids / SKU ids / canonical blocks."""

    caliber_id: str | None
    kind: str
    shared_event_ids: frozenset[str]
    shared_sku_ids: frozenset[str]
    blocks: tuple[SharedBlock, ...] = field(default_factory=tuple)

    @property
    def is_empty(self) -> bool:
        return not (self.shared_event_ids or self.shared_sku_ids or self.blocks)

    def digest_payload(self) -> dict[str, Any]:
        return {
            "caliber_id": self.caliber_id,
            "kind": self.kind,
            "shared_event_ids": sorted(self.shared_event_ids),
            "shared_sku_ids": sorted(self.shared_sku_ids),
            "blocks": [
                {
                    "block_id": b.block_id,
                    "kind": b.kind,
                    "records": list(b.records),
                    "scope_sku_ids": sorted(b.scope_sku_ids),
                    "shared_event_ids": sorted(b.shared_event_ids),
                    "applies_to_depots": sorted(b.applies_to_depots) if b.applies_to_depots else None,
                }
                for b in self.blocks
            ],
        }


@dataclass(frozen=True)
class DepotSubmission:
    """One depot's slice of a batch release."""

    depot_id: str
    epoch_id: str
    snapshot_cutoff_ts: str
    window_start_ts: str
    window_end_ts: str
    expected_version: int | None
    events: tuple[dict[str, Any], ...]
    parent_segment_id: str | None
    include_shared_blocks: frozenset[str] | None
    raw: dict[str, Any]


@dataclass(frozen=True)
class BatchReleaseRequest:
    """Normalized multi-depot batch release envelope."""

    batch_id: str
    batch_name: str
    snapshot_cutoff_ts: str
    window_start_ts: str
    window_end_ts: str
    policy: str
    validation_gate: str
    strict_leak_abort: bool
    shared_scope: SharedScope
    depots: tuple[DepotSubmission, ...]
    raw: dict[str, Any]


# ---------------------------------------------------------------------------
# Evaluation / verdict contracts (used internally and by the arbitrator)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RejectedRecordInfo:
    """A single validation-rejected record with shared-scope classification."""

    event_id: str
    sku_id: str
    reason_code: str
    detail: str
    shared_ref: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "sku_id": self.sku_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "shared_ref": self.shared_ref,
        }


@dataclass(frozen=True)
class FailureVerdict:
    """Classification of a depot's validation/execution failure."""

    code: str
    message: str
    rejected: tuple[RejectedRecordInfo, ...] = field(default_factory=tuple)
    contaminates_shared: bool = False
    evidence: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "contaminates_shared": self.contaminates_shared,
            "evidence": list(self.evidence),
            "rejected_records": [item.to_dict() for item in self.rejected],
        }


@dataclass(frozen=True)
class DepotEvaluation:
    """Phase-1 validation result for one submitted depot."""

    submission: DepotSubmission
    valid: bool
    ingest_report: Any = None
    verdict: FailureVerdict | None = None
