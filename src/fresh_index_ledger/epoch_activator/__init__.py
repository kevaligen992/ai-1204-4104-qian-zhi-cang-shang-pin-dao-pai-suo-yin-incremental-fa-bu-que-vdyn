"""Atomic depot epoch pointer switcher with interval conflict check and optimistic locking."""

from .contracts import (
    EpochActivationReceipt,
    EpochCandidate,
    EpochPointerState,
    WindowConflictDetail,
)
from .service import EpochActivatorService

__all__ = [
    "EpochActivationReceipt",
    "EpochActivatorService",
    "EpochCandidate",
    "EpochPointerState",
    "WindowConflictDetail",
]
