"""Front-depot SKU incremental change-stream validator with half-open window and leakage guards."""

from .contracts import (
    EffectiveWindow,
    IngestBatchRequest,
    IngestValidationReport,
    QuarantinedRecord,
    SkuDeltaEvent,
)
from .service import DeltaIngestService

__all__ = [
    "DeltaIngestService",
    "EffectiveWindow",
    "IngestBatchRequest",
    "IngestValidationReport",
    "QuarantinedRecord",
    "SkuDeltaEvent",
]
