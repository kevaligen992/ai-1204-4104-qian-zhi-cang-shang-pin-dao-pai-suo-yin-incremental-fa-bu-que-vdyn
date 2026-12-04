"""Per-depot BM25 inverted posting segment builder with leakage-free IDF and atomic snapshots."""

from .contracts import (
    FieldPosting,
    SegmentBuildRequest,
    SegmentBuildResult,
    SegmentDocMeta,
    SegmentManifest,
    TermPostingEntry,
)
from .service import InvertedSegmentService

__all__ = [
    "FieldPosting",
    "InvertedSegmentService",
    "SegmentBuildRequest",
    "SegmentBuildResult",
    "SegmentDocMeta",
    "SegmentManifest",
    "TermPostingEntry",
]
