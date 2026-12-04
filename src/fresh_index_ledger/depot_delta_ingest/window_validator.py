"""Half-open effective window validator and future-timestamp leakage guard for SKU deltas."""

from __future__ import annotations

import re
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    FutureLeakageError,
    WindowBoundaryError,
    format_iso_utc,
    parse_iso_utc,
)

from .contracts import EffectiveWindow, QuarantinedRecord, SkuDeltaEvent

VALID_OPS = frozenset({"upsert", "delete"})
SKU_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{2,47}$")


def validate_half_open_window(start_ts: str, end_ts: str) -> EffectiveWindow:
    """Validate half-open effective interval [start_ts, end_ts) where start < end strictly (TRAP-23)."""
    try:
        start_dt = parse_iso_utc(start_ts)
        end_dt = parse_iso_utc(end_ts)
    except ValueError as exc:
        raise WindowBoundaryError(f"Malformed window timestamp: {exc}") from exc
    if end_dt <= start_dt:
        raise WindowBoundaryError(
            f"Half-open window [start, end) requires start < end; got [{start_ts}, {end_ts})"
        )
    return EffectiveWindow(start_ts=format_iso_utc(start_dt), end_ts=format_iso_utc(end_dt))


def is_instant_in_half_open_window(query_ts: str, window: EffectiveWindow) -> bool:
    """Check half-open membership: start <= query_ts < end (TRAP-23 boundary semantics)."""
    instant = parse_iso_utc(query_ts)
    start_dt = parse_iso_utc(window.start_ts)
    end_dt = parse_iso_utc(window.end_ts)
    return start_dt <= instant < end_dt


def check_future_leakage(
    event_ts: str,
    price_effective_ts: str,
    snapshot_cutoff_ts: str,
    sku_id: str,
) -> tuple[str, str]:
    """Reject events whose mutation time or promotional price time exceeds snapshot cutoff (TRAP-42)."""
    cutoff_dt = parse_iso_utc(snapshot_cutoff_ts)
    event_dt = parse_iso_utc(event_ts)
    price_dt = parse_iso_utc(price_effective_ts)
    if event_dt > cutoff_dt:
        raise FutureLeakageError(
            f"SKU {sku_id} event_ts {event_ts} exceeds snapshot_cutoff_ts {snapshot_cutoff_ts}"
        )
    if price_dt > cutoff_dt:
        raise FutureLeakageError(
            f"SKU {sku_id} price_effective_ts {price_effective_ts} leaks future pricing beyond {snapshot_cutoff_ts}"
        )
    return format_iso_utc(event_dt), format_iso_utc(price_dt)


def _normalize_tags(raw_tags: Any) -> tuple[str, ...]:
    if raw_tags is None:
        return ()
    if isinstance(raw_tags, str):
        items = [seg.strip() for seg in re.split(r"[,;/|\s]+", raw_tags) if seg.strip()]
    elif isinstance(raw_tags, (list, tuple)):
        items = [str(seg).strip() for seg in raw_tags if str(seg).strip()]
    else:
        raise ValueError("tags must be a list of strings")
    deduped: list[str] = []
    seen: set[str] = set()
    for token in items:
        key = token.lower()
        if key not in seen:
            seen.add(key)
            deduped.append(token)
    return tuple(deduped)


def validate_single_delta_record(
    raw: dict[str, Any],
    expected_depot_id: str,
    snapshot_cutoff_ts: str,
) -> SkuDeltaEvent:
    """Validate and normalize a single raw SKU delta payload against depot and temporal invariants."""
    event_id = str(raw.get("event_id", "")).strip()
    depot_id = str(raw.get("depot_id", "")).strip()
    sku_id = str(raw.get("sku_id", "")).strip()
    sku_code = str(raw.get("sku_code", sku_id)).strip()
    op = str(raw.get("op", "upsert")).strip().lower()

    if not event_id:
        raise ValueError("event_id is required")
    if depot_id != expected_depot_id:
        raise ValueError(f"depot mismatch: event depot={depot_id!r} != batch depot={expected_depot_id!r}")
    if not SKU_ID_PATTERN.match(sku_id):
        raise ValueError(f"invalid sku_id format: {sku_id!r}")
    if op not in VALID_OPS:
        raise ValueError(f"unsupported op {op!r}; expected one of {sorted(VALID_OPS)}")

    sequence_no = int(raw.get("sequence_no", -1))
    if sequence_no < 0:
        raise ValueError("sequence_no must be a non-negative integer")

    title = re.sub(r"\s+", " ", str(raw.get("title", "")).strip())
    category = re.sub(r"\s+", " ", str(raw.get("category", "")).strip())
    if op == "upsert" and not title:
        raise ValueError("upsert event requires non-empty title")

    price_cents = int(raw.get("price_cents", 0))
    stock_qty = int(raw.get("stock_qty", 0))
    shelf_life_minutes = int(raw.get("shelf_life_minutes", 0))
    if op == "upsert":
        if price_cents <= 0:
            raise ValueError(f"upsert price_cents must be > 0; got {price_cents}")
        if stock_qty < 0:
            raise ValueError(f"stock_qty cannot be negative; got {stock_qty}")
        if shelf_life_minutes <= 0:
            raise ValueError(f"shelf_life_minutes must be > 0; got {shelf_life_minutes}")
    else:
        if stock_qty < 0 or shelf_life_minutes < 0:
            raise ValueError("delete event stock_qty and shelf_life_minutes must be >= 0")

    event_ts_raw = str(raw.get("event_ts", "")).strip()
    price_ts_raw = str(raw.get("price_effective_ts", event_ts_raw)).strip()
    norm_event_ts, norm_price_ts = check_future_leakage(
        event_ts=event_ts_raw,
        price_effective_ts=price_ts_raw,
        snapshot_cutoff_ts=snapshot_cutoff_ts,
        sku_id=sku_id,
    )

    window = validate_half_open_window(
        start_ts=str(raw.get("effective_start_ts", "")).strip(),
        end_ts=str(raw.get("effective_end_ts", "")).strip(),
    )
    tags = _normalize_tags(raw.get("tags"))
    return SkuDeltaEvent(
        event_id=event_id,
        depot_id=depot_id,
        sku_id=sku_id,
        sku_code=sku_code,
        op=op,
        sequence_no=sequence_no,
        title=title,
        category=category,
        tags=tags,
        price_cents=price_cents,
        stock_qty=stock_qty,
        shelf_life_minutes=shelf_life_minutes,
        event_ts=norm_event_ts,
        price_effective_ts=norm_price_ts,
        window=window,
    )


def filter_and_deduplicate_deltas(
    raw_events: tuple[dict[str, Any], ...],
    depot_id: str,
    snapshot_cutoff_ts: str,
    strict_leak_abort: bool = False,
) -> tuple[tuple[SkuDeltaEvent, ...], tuple[QuarantinedRecord, ...], int]:
    """Validate batch records, quarantine violations, and keep highest sequence_no per SKU."""
    latest_by_sku: dict[str, SkuDeltaEvent] = {}
    quarantined: list[QuarantinedRecord] = []
    superseded = 0

    for idx, raw in enumerate(raw_events):
        event_id = str(raw.get("event_id") or f"unknown-{idx}")
        sku_id = str(raw.get("sku_id") or f"unknown-sku-{idx}")
        try:
            validated = validate_single_delta_record(raw, depot_id, snapshot_cutoff_ts)
        except FutureLeakageError as exc:
            if strict_leak_abort:
                raise
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    depot_id=depot_id,
                    sku_id=sku_id,
                    reason_code="FUTURE_TIMESTAMP_LEAK",
                    detail=str(exc),
                    raw_payload=dict(raw),
                )
            )
            continue
        except WindowBoundaryError as exc:
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    depot_id=depot_id,
                    sku_id=sku_id,
                    reason_code="INVALID_EFFECTIVE_WINDOW",
                    detail=str(exc),
                    raw_payload=dict(raw),
                )
            )
            continue
        except (ValueError, TypeError) as exc:
            quarantined.append(
                QuarantinedRecord(
                    event_id=event_id,
                    depot_id=depot_id,
                    sku_id=sku_id,
                    reason_code="SCHEMA_CONSTRAINT_VIOLATION",
                    detail=str(exc),
                    raw_payload=dict(raw),
                )
            )
            continue

        prior = latest_by_sku.get(validated.sku_id)
        if prior is None:
            latest_by_sku[validated.sku_id] = validated
        elif validated.sequence_no > prior.sequence_no:
            latest_by_sku[validated.sku_id] = validated
            superseded += 1
        elif validated.sequence_no == prior.sequence_no and validated.event_ts > prior.event_ts:
            latest_by_sku[validated.sku_id] = validated
            superseded += 1
        else:
            superseded += 1

    ordered = tuple(sorted(latest_by_sku.values(), key=lambda ev: (ev.sequence_no, ev.sku_id)))
    return ordered, tuple(quarantined), superseded
