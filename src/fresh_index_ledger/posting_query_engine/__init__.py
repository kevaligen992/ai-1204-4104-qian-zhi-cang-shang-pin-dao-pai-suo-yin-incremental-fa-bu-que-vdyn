"""Multi-field BM25 and freshness rank-fusion query engine with cache fingerprint guards."""

from .contracts import (
    DepotSearchRequest,
    DepotSearchResponse,
    FusionScoreBreakdown,
    ScoredSkuHit,
)
from .service import PostingQueryService

__all__ = [
    "DepotSearchRequest",
    "DepotSearchResponse",
    "FusionScoreBreakdown",
    "PostingQueryService",
    "ScoredSkuHit",
]
