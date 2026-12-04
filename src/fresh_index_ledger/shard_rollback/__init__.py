"""Atomic depot epoch rollback manager and query cache/fingerprint invalidator."""

from .contracts import (
    CacheInvalidationTicket,
    FingerprintSnapshot,
    RollbackDirective,
    RollbackReceipt,
)
from .service import ShardRollbackService

__all__ = [
    "CacheInvalidationTicket",
    "FingerprintSnapshot",
    "RollbackDirective",
    "RollbackReceipt",
    "ShardRollbackService",
]
