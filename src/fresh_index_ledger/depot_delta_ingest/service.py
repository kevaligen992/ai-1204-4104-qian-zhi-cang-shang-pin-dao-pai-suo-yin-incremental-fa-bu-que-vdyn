"""Service facade for validating front-depot SKU delta streams and logging quarantine rows."""

from __future__ import annotations

import datetime as dt
import json
from typing import Any

from fresh_index_ledger.core.epoch_db import EpochLedgerStore, format_iso_utc, parse_iso_utc

from .contracts import (
    EffectiveWindow,
    IngestBatchRequest,
    IngestValidationReport,
    QuarantinedRecord,
)
from .window_validator import (
    filter_and_deduplicate_deltas,
    is_instant_in_half_open_window,
    validate_half_open_window,
)


class DeltaIngestService:
    """Validates incoming front-depot SKU delta batches and persists quarantine audit trails."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store

    def ingest_batch(self, request: IngestBatchRequest) -> IngestValidationReport:
        """Validate a batch at snapshot_cutoff_ts and persist quarantined records to SQLite."""
        norm_cutoff = format_iso_utc(parse_iso_utc(request.snapshot_cutoff_ts))
        accepted, quarantined, superseded = filter_and_deduplicate_deltas(
            raw_events=request.raw_events,
            depot_id=request.depot_id,
            snapshot_cutoff_ts=norm_cutoff,
            strict_leak_abort=request.strict_leak_abort,
        )
        if quarantined:
            self._persist_quarantine_records(quarantined, recorded_ts=norm_cutoff)
        return IngestValidationReport(
            depot_id=request.depot_id,
            snapshot_cutoff_ts=norm_cutoff,
            total_received=len(request.raw_events),
            accepted_events=accepted,
            quarantined=quarantined,
            superseded_duplicates=superseded,
        )

    def _persist_quarantine_records(
        self,
        records: tuple[QuarantinedRecord, ...],
        recorded_ts: str,
    ) -> None:
        with self.store.write_transaction() as conn:
            for item in records:
                conn.execute(
                    """
                    INSERT INTO delta_quarantine (
                        depot_id, event_id, sku_id, reason_code, detail, raw_payload, recorded_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        item.depot_id,
                        item.event_id,
                        item.sku_id,
                        item.reason_code,
                        item.detail,
                        json.dumps(item.raw_payload, ensure_ascii=False, sort_keys=True),
                        recorded_ts,
                    ),
                )

    def list_quarantined(self, depot_id: str, limit: int = 100) -> list[dict[str, Any]]:
        """Retrieve recent quarantined delta records for operational inspection."""
        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT depot_id, event_id, sku_id, reason_code, detail, recorded_ts
                FROM delta_quarantine
                WHERE depot_id = ?
                ORDER BY id DESC
                LIMIT ?
                """,
                (depot_id, limit),
            ).fetchall()
        return [dict(row) for row in rows]

    @staticmethod
    def validate_window(start_ts: str, end_ts: str) -> EffectiveWindow:
        """Expose half-open window validation through the public service facade."""
        return validate_half_open_window(start_ts, end_ts)

    @staticmethod
    def window_contains(query_ts: str, window: EffectiveWindow) -> bool:
        """Check whether query_ts lies inside half-open window [start, end)."""
        return is_instant_in_half_open_window(query_ts, window)

    @staticmethod
    def now_utc_iso() -> str:
        """Return current UTC timestamp formatted as canonical ISO-8601."""
        return format_iso_utc(dt.datetime.now(dt.timezone.utc))
