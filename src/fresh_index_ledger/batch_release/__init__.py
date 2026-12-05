"""M8 multi-depot batch release entry with contamination arbitration and retry idempotency."""

from .arbitrator import (
    ArbitrationRuling,
    arbitrate,
    build_shared_scope,
    classify_execution_error,
    classify_rejections,
    parse_batch_request,
)
from .contracts import (
    DECISION_ABORT_BATCH,
    DECISION_PARTIAL_RELEASE,
    DECISION_RELEASE_ALL,
    POLICY_ALL_OR_NOTHING,
    POLICY_ARBITRATE,
    POLICY_PARTIAL,
    STATE_KEPT_OLD,
    STATE_RELEASED_NEW,
    BatchReleaseRequest,
    BatchRequestError,
    DepotSubmission,
    SharedScope,
)
from .results import (
    BatchReleaseResult,
    DepotReleaseOutcome,
    PriceCaliberReport,
)
from .service import BatchReleaseService


def release_batch(store, payload) -> BatchReleaseResult:
    """Convenience entry: build a :class:`BatchReleaseService` over ``store`` and release."""
    return BatchReleaseService(store).release_batch(payload)


__all__ = [
    "BatchReleaseService",
    "BatchReleaseResult",
    "BatchReleaseRequest",
    "BatchRequestError",
    "DepotReleaseOutcome",
    "DepotSubmission",
    "PriceCaliberReport",
    "SharedScope",
    "ArbitrationRuling",
    "release_batch",
    "arbitrate",
    "build_shared_scope",
    "classify_execution_error",
    "classify_rejections",
    "parse_batch_request",
    "DECISION_ABORT_BATCH",
    "DECISION_PARTIAL_RELEASE",
    "DECISION_RELEASE_ALL",
    "POLICY_ALL_OR_NOTHING",
    "POLICY_ARBITRATE",
    "POLICY_PARTIAL",
    "STATE_KEPT_OLD",
    "STATE_RELEASED_NEW",
]
