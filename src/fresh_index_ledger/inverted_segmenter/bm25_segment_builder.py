"""Multi-field tokenizer and snapshot-scoped BM25 inverted segment builder."""

from __future__ import annotations

import math
import re
from collections import Counter
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    FutureLeakageError,
    canonical_sha256,
    format_iso_utc,
    parse_iso_utc,
)
from fresh_index_ledger.depot_delta_ingest.contracts import SkuDeltaEvent

INDEXED_FIELDS = ("title", "category", "tags", "sku_code")
ASCII_TOKEN_RE = re.compile(r"[a-z0-9]+")
CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]+")


def tokenize_fresh_text(text: str) -> list[str]:
    """Tokenize mixed Chinese/ASCII grocery text into lowercase ASCII words plus CJK bigrams/unigrams."""
    if not text:
        return []
    lowered = text.lower()
    tokens: list[str] = []
    for match in ASCII_TOKEN_RE.finditer(lowered):
        tokens.append(match.group(0))
    for match in CJK_RUN_RE.finditer(lowered):
        run = match.group(0)
        if len(run) == 1:
            tokens.append(run)
        else:
            for idx in range(len(run)):
                tokens.append(run[idx])
                if idx + 1 < len(run):
                    tokens.append(run[idx : idx + 2])
    return tokens


def compute_bm25_idf(doc_count: int, doc_freq: int) -> float:
    """Compute non-negative Robertson-Sparck Jones BM25+ IDF strictly over active snapshot corpus."""
    if doc_count <= 0 or doc_freq <= 0:
        return 0.0
    numerator = (doc_count - doc_freq) + 0.5
    denominator = doc_freq + 0.5
    return round(math.log(1.0 + max(numerator, 0.0) / denominator), 6)


def _extract_field_tokens(doc: dict[str, Any]) -> dict[str, list[str]]:
    title_tokens = tokenize_fresh_text(str(doc.get("title", "")))
    category_tokens = tokenize_fresh_text(str(doc.get("category", "")))
    raw_tags = doc.get("tags") or []
    tag_tokens: list[str] = []
    for tag in raw_tags:
        tag_tokens.extend(tokenize_fresh_text(str(tag)))
    code_raw = str(doc.get("sku_code", "")).strip().lower()
    code_tokens = [code_raw] if code_raw else []
    code_tokens.extend(tok for tok in tokenize_fresh_text(code_raw) if tok != code_raw)
    return {
        "title": title_tokens,
        "category": category_tokens,
        "tags": tag_tokens,
        "sku_code": code_tokens,
    }


def _assert_no_future_leak(doc: dict[str, Any], cutoff_dt: Any, sku_id: str) -> None:
    """Guard against future-dated documents contaminating snapshot IDF or postings (TRAP-42)."""
    event_dt = parse_iso_utc(str(doc["event_ts"]))
    price_dt = parse_iso_utc(str(doc["price_effective_ts"]))
    if event_dt > cutoff_dt or price_dt > cutoff_dt:
        raise FutureLeakageError(
            f"Segment builder blocked future-dated SKU {sku_id}: "
            f"event_ts={doc['event_ts']}, price_effective_ts={doc['price_effective_ts']}, "
            f"cutoff={format_iso_utc(cutoff_dt)}"
        )


def merge_base_and_deltas(
    base_documents: dict[str, dict[str, Any]],
    delta_events: tuple[SkuDeltaEvent, ...],
    snapshot_cutoff_ts: str,
) -> tuple[dict[str, dict[str, Any]], int, int, int, int]:
    """Merge delta events onto base snapshot documents while rejecting future-dated entries (TRAP-42)."""
    cutoff_dt = parse_iso_utc(snapshot_cutoff_ts)
    merged: dict[str, dict[str, Any]] = {}
    excluded_future = 0

    for sku_id, doc in base_documents.items():
        ev_dt = parse_iso_utc(str(doc["event_ts"]))
        pr_dt = parse_iso_utc(str(doc["price_effective_ts"]))
        if ev_dt <= cutoff_dt and pr_dt <= cutoff_dt:
            merged[sku_id] = dict(doc)
        else:
            excluded_future += 1

    carried_initial = set(merged.keys())
    upserted_count = 0
    deleted_count = 0

    for event in delta_events:
        doc_payload = {
            "sku_id": event.sku_id,
            "sku_code": event.sku_code,
            "title": event.title,
            "category": event.category,
            "tags": list(event.tags),
            "price_cents": event.price_cents,
            "stock_qty": event.stock_qty,
            "shelf_life_minutes": event.shelf_life_minutes,
            "event_ts": event.event_ts,
            "price_effective_ts": event.price_effective_ts,
            "effective_start_ts": event.window.start_ts,
            "effective_end_ts": event.window.end_ts,
        }
        _assert_no_future_leak(doc_payload, cutoff_dt, event.sku_id)

        if event.op == "delete":
            if event.sku_id in merged:
                del merged[event.sku_id]
            deleted_count += 1
        else:
            merged[event.sku_id] = doc_payload
            upserted_count += 1

    touched = {ev.sku_id for ev in delta_events}
    carried_over = len(carried_initial - touched)
    return merged, upserted_count, deleted_count, carried_over, excluded_future


def compile_inverted_segment_payload(
    depot_id: str,
    epoch_id: str,
    parent_segment_id: str | None,
    snapshot_cutoff_ts: str,
    documents: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Build deterministic per-field inverted postings, field avgdl, and snapshot-strict IDF."""
    norm_cutoff = format_iso_utc(parse_iso_utc(snapshot_cutoff_ts))
    sorted_sku_ids = sorted(documents.keys())
    doc_count = len(sorted_sku_ids)

    field_length_sums: dict[str, int] = {field_name: 0 for field_name in INDEXED_FIELDS}
    term_doc_presence: dict[str, set[str]] = {}
    term_postings: dict[str, dict[str, list[dict[str, Any]]]] = {}
    enriched_docs: dict[str, dict[str, Any]] = {}

    for sku_id in sorted_sku_ids:
        raw_doc = dict(documents[sku_id])
        field_tokens = _extract_field_tokens(raw_doc)
        field_lengths: dict[str, int] = {}
        doc_terms_seen: set[str] = set()

        for field_name in INDEXED_FIELDS:
            toks = field_tokens[field_name]
            flen = len(toks)
            field_lengths[field_name] = flen
            field_length_sums[field_name] += flen
            counts = Counter(toks)
            for term, tf in sorted(counts.items()):
                doc_terms_seen.add(term)
                bucket = term_postings.setdefault(term, {f: [] for f in INDEXED_FIELDS})
                bucket[field_name].append({"sku_id": sku_id, "tf": tf, "field_len": flen})

        for term in doc_terms_seen:
            term_doc_presence.setdefault(term, set()).add(sku_id)

        raw_doc["field_lengths"] = field_lengths
        enriched_docs[sku_id] = raw_doc

    avg_field_lengths: dict[str, float] = {}
    for field_name in INDEXED_FIELDS:
        avg_val = (field_length_sums[field_name] / doc_count) if doc_count > 0 else 0.0
        avg_field_lengths[field_name] = round(avg_val, 4)

    inverted_index: dict[str, dict[str, Any]] = {}
    for term in sorted(term_postings.keys()):
        df = len(term_doc_presence[term])
        idf = compute_bm25_idf(doc_count, df)
        inverted_index[term] = {
            "df": df,
            "idf": idf,
            "postings": term_postings[term],
        }

    segment_id = "seg-" + canonical_sha256(
        {
            "depot_id": depot_id,
            "epoch_id": epoch_id,
            "cutoff": norm_cutoff,
            "sku_ids": sorted_sku_ids,
            "doc_count": doc_count,
        }
    )[:16]

    return {
        "segment_id": segment_id,
        "depot_id": depot_id,
        "epoch_id": epoch_id,
        "parent_segment_id": parent_segment_id,
        "snapshot_cutoff_ts": norm_cutoff,
        "doc_count": doc_count,
        "term_count": len(inverted_index),
        "avg_field_lengths": avg_field_lengths,
        "documents": enriched_docs,
        "inverted_index": inverted_index,
    }
