"""SQLite WAL state store, atomic JSON segment snapshot I/O, and shared ledger primitives."""

from __future__ import annotations

import contextlib
import copy
import datetime as dt
import hashlib
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, Iterator


class LedgerError(Exception):
    """Base error raised by front-depot index ledger components."""


class WindowBoundaryError(LedgerError):
    """Raised when a half-open effective interval [start, end) is invalid."""


class FutureLeakageError(LedgerError):
    """Raised when an event or price timestamp exceeds the snapshot cutoff."""


class EpochWindowConflictError(LedgerError):
    """Raised when an epoch's effective interval overlaps a conflicting epoch."""


class StaleEpochCommitError(LedgerError):
    """Raised when optimistic concurrency version check fails during epoch activation."""


class SegmentIntegrityError(LedgerError):
    """Raised when a segment snapshot file is missing or fails SHA-256 verification."""


class RollbackTargetError(LedgerError):
    """Raised when no valid rollback target epoch is available for a depot."""


DEFAULT_CONFIG: dict[str, Any] = {
    "service_name": "fresh_index_ledger",
    "bm25": {
        "k1": 1.4,
        "b": 0.72,
        "field_weights": {
            "title": 2.4,
            "category": 1.35,
            "tags": 1.6,
            "sku_code": 3.0,
        },
    },
    "fusion": {
        "bm25_weight": 0.62,
        "freshness_weight": 0.23,
        "rrf_weight": 0.15,
        "rrf_k": 30,
        "half_life_hours": 18.0,
        "min_relevance_floor": 0.08,
    },
    "revocation": {
        "safety_stock_floor": 2,
        "force_cancel_reasons": [
            "stockout",
            "order_cancel_shortage",
            "cold_chain_break",
            "quality_recall",
        ],
    },
    "reconciliation": {
        "price_drift_tolerance_cents": 5,
        "shelf_life_drift_minutes": 15,
    },
    "cache": {
        "max_entries_per_depot": 128,
    },
}


def parse_iso_utc(raw_ts: str) -> dt.datetime:
    """Parse an ISO-8601 timestamp string into a timezone-aware UTC datetime."""
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        raise ValueError("Timestamp must be a non-empty ISO-8601 string")
    text = raw_ts.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def format_iso_utc(value: dt.datetime) -> str:
    """Format a datetime as canonical UTC ISO-8601 with trailing Z."""
    utc_val = value.astimezone(dt.timezone.utc)
    return utc_val.strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_to_epoch_seconds(raw_ts: str) -> float:
    """Convert an ISO-8601 string into POSIX UTC seconds."""
    return parse_iso_utc(raw_ts).timestamp()


def canonical_sha256(payload: Any) -> str:
    """Compute deterministic SHA-256 hex digest over JSON-serializable payloads."""
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def load_depot_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load runtime config JSON merged atop DEFAULT_CONFIG."""
    cfg = copy.deepcopy(DEFAULT_CONFIG)
    if config_path is None:
        env_path = os.environ.get("LEDGER_CONFIG_PATH")
        if env_path:
            config_path = Path(env_path)
    if config_path is not None:
        path = Path(config_path)
        if path.is_file():
            raw = json.loads(path.read_text(encoding="utf-8"))
            for section, value in raw.items():
                if isinstance(value, dict) and isinstance(cfg.get(section), dict):
                    cfg[section].update(value)
                else:
                    cfg[section] = value
    return cfg


def write_segment_atomic(target_path: Path, payload: dict[str, Any]) -> str:
    """Persist a JSON segment payload atomically via temp file + fsync + os.replace."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    fd, tmp_name = tempfile.mkstemp(prefix=".seg_", suffix=".tmp", dir=str(target_path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return digest


def read_segment_verified(segment_path: Path, expected_sha256: str | None = None) -> dict[str, Any]:
    """Read an immutable segment snapshot and verify its SHA-256 digest."""
    if not segment_path.is_file():
        raise SegmentIntegrityError(f"Segment snapshot missing on disk: {segment_path}")
    raw_bytes = segment_path.read_bytes()
    actual_digest = hashlib.sha256(raw_bytes).hexdigest()
    if expected_sha256 and actual_digest != expected_sha256:
        raise SegmentIntegrityError(
            f"Segment digest mismatch for {segment_path.name}: expected={expected_sha256[:12]} actual={actual_digest[:12]}"
        )
    try:
        data = json.loads(raw_bytes.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise SegmentIntegrityError(f"Corrupted segment JSON at {segment_path}: {exc}") from exc
    return data


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS delta_quarantine (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    depot_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    sku_id TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    detail TEXT NOT NULL,
    raw_payload TEXT NOT NULL,
    recorded_ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS segment_catalog (
    segment_id TEXT PRIMARY KEY,
    depot_id TEXT NOT NULL,
    epoch_id TEXT NOT NULL,
    parent_segment_id TEXT,
    snapshot_cutoff_ts TEXT NOT NULL,
    doc_count INTEGER NOT NULL,
    term_count INTEGER NOT NULL,
    segment_path TEXT NOT NULL,
    sha256_digest TEXT NOT NULL,
    created_ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS depot_epochs (
    depot_id TEXT PRIMARY KEY,
    active_epoch_id TEXT NOT NULL,
    active_segment_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    tombstone_version INTEGER NOT NULL DEFAULT 0,
    cache_generation INTEGER NOT NULL DEFAULT 1,
    fingerprint TEXT NOT NULL,
    updated_ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS epoch_history (
    epoch_id TEXT PRIMARY KEY,
    depot_id TEXT NOT NULL,
    segment_id TEXT NOT NULL,
    window_start_ts TEXT NOT NULL,
    window_end_ts TEXT NOT NULL,
    status TEXT NOT NULL,
    version_applied INTEGER NOT NULL,
    previous_epoch_id TEXT,
    committed_ts TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_epoch_history_depot_status
    ON epoch_history (depot_id, status);

CREATE TABLE IF NOT EXISTS sku_tombstones (
    depot_id TEXT NOT NULL,
    epoch_id TEXT NOT NULL,
    sku_id TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    remaining_qty INTEGER NOT NULL,
    order_id TEXT NOT NULL,
    sequence_no INTEGER NOT NULL,
    reported_ts TEXT NOT NULL,
    PRIMARY KEY (depot_id, epoch_id, sku_id)
);

CREATE TABLE IF NOT EXISTS rollback_journal (
    rollback_id TEXT PRIMARY KEY,
    depot_id TEXT NOT NULL,
    from_epoch_id TEXT NOT NULL,
    to_epoch_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    old_fingerprint TEXT NOT NULL,
    new_fingerprint TEXT NOT NULL,
    invalidated_cache_count INTEGER NOT NULL,
    executed_ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS query_cache_registry (
    depot_id TEXT NOT NULL,
    cache_key TEXT NOT NULL,
    epoch_id TEXT NOT NULL,
    tombstone_version INTEGER NOT NULL,
    cache_generation INTEGER NOT NULL,
    fingerprint TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    stored_ts TEXT NOT NULL,
    PRIMARY KEY (depot_id, cache_key)
);

CREATE TABLE IF NOT EXISTS reconciliation_receipts (
    receipt_id TEXT PRIMARY KEY,
    depot_id TEXT NOT NULL,
    epoch_id TEXT NOT NULL,
    as_of_ts TEXT NOT NULL,
    indexed_visible_count INTEGER NOT NULL,
    physical_sellable_count INTEGER NOT NULL,
    discrepancy_count INTEGER NOT NULL,
    status TEXT NOT NULL,
    receipt_signature TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_release (
    batch_id TEXT PRIMARY KEY,
    batch_name TEXT NOT NULL DEFAULT '',
    policy TEXT NOT NULL,
    decision TEXT NOT NULL,
    batch_status TEXT NOT NULL,
    contaminated_shared_data INTEGER NOT NULL DEFAULT 0,
    decision_basis_json TEXT NOT NULL DEFAULT '[]',
    shared_data_digest TEXT,
    request_digest TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    created_ts TEXT NOT NULL,
    updated_ts TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_depot_release (
    batch_id TEXT NOT NULL,
    depot_id TEXT NOT NULL,
    depot_result TEXT NOT NULL,
    release_label TEXT NOT NULL,
    attempt_no INTEGER NOT NULL DEFAULT 1,
    epoch_id TEXT,
    segment_id TEXT,
    previous_epoch_id TEXT,
    previous_version INTEGER,
    new_version INTEGER,
    failure_code TEXT,
    failure_detail TEXT,
    contaminates_shared INTEGER NOT NULL DEFAULT 0,
    contamination_evidence_json TEXT NOT NULL DEFAULT '[]',
    basis_json TEXT NOT NULL DEFAULT '[]',
    request_digest TEXT,
    updated_ts TEXT NOT NULL,
    PRIMARY KEY (batch_id, depot_id)
);

CREATE INDEX IF NOT EXISTS idx_batch_depot_release_depot
    ON batch_depot_release (depot_id);

CREATE TABLE IF NOT EXISTS batch_release_journal (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    depot_id TEXT NOT NULL,
    attempt_no INTEGER NOT NULL,
    action TEXT NOT NULL,
    release_state TEXT,
    epoch_id TEXT,
    detail TEXT NOT NULL DEFAULT '',
    recorded_ts TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_batch_release_journal_batch
    ON batch_release_journal (batch_id, id);
"""


class EpochLedgerStore:
    """Manages SQLite WAL persistence and segment directory lifecycle for front-depot indices."""

    def __init__(self, db_path: str | Path, segment_dir: str | Path, config: dict[str, Any] | None = None) -> None:
        self.db_path = Path(db_path)
        self.segment_dir = Path(segment_dir)
        self.config = config if config is not None else load_depot_config()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.segment_dir.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured for WAL mode and strict concurrency."""
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _init_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)

    @contextlib.contextmanager
    def write_transaction(self) -> Iterator[sqlite3.Connection]:
        """Acquire a SQLite BEGIN IMMEDIATE write lock with commit/rollback guarantees."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @contextlib.contextmanager
    def read_session(self) -> Iterator[sqlite3.Connection]:
        """Open a clean read-only snapshot connection and close it deterministically."""
        conn = self.connect()
        try:
            yield conn
        finally:
            conn.close()

    def compute_depot_fingerprint(
        self,
        depot_id: str,
        epoch_id: str,
        segment_sha256: str,
        tombstone_version: int,
        cache_generation: int,
    ) -> str:
        """Compute deterministic state fingerprint tying epoch, segment digest, tombstones, and cache epoch."""
        return canonical_sha256(
            {
                "depot_id": depot_id,
                "epoch_id": epoch_id,
                "segment_sha256": segment_sha256,
                "tombstone_version": tombstone_version,
                "cache_generation": cache_generation,
            }
        )[:24]
