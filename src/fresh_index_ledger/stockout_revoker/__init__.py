"""Near-real-time stockout and order-cancel tombstone writer for active depot segments."""

from .contracts import (
    ActiveTombstoneSet,
    RevocationBatchReceipt,
    StockoutNotice,
    TombstoneEntry,
)
from .service import StockoutRevokerService

__all__ = [
    "ActiveTombstoneSet",
    "RevocationBatchReceipt",
    "StockoutNotice",
    "StockoutRevokerService",
    "TombstoneEntry",
]
