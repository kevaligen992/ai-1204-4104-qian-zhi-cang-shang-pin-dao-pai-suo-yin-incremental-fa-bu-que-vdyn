"""Runnable multi-depot batch release scenario demonstrating the arbitration story.

Two independent tracks, each with its own temporary SQLite WAL ledger + segment
store seeded by the same three-depot baseline (milk sells at 1990):

* Contamination track: a batch whose shared milk price event is carried with a
  future price timestamp by one depot -> the failure hits the batch-shared
  caliber -> ``ABORT_BATCH`` and every depot keeps the old epoch/price; after
  correcting the shared record and retrying the same ``batch_id`` all depots
  release.
* Partial track: the shared milk adjustment is valid everywhere but one
  depot's private egg record has an inverted window -> ``PARTIAL_RELEASE``; the
  two healthy depots go to the new batch (milk 1890), the failing depot keeps
  old (milk 1990) and the split price caliber is reported; a same-batch retry
  with only the failing depot corrected makes the healthy depots idempotent
  skips (no re-switch / no version bump) and converges the caliber to unified.
"""

from __future__ import annotations

import copy
import json
import tempfile
from pathlib import Path
from typing import Any

from fresh_index_ledger.api import LedgerApplication
from fresh_index_ledger.core.epoch_db import EpochLedgerStore, load_depot_config


def _repo_root() -> Path:
    # demo.py lives at <repo>/src/fresh_index_ledger/batch_release/demo.py
    return Path(__file__).resolve().parents[3]


def _load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _compact_depot(outcome: dict[str, Any]) -> dict[str, Any]:
    return {
        "depot_id": outcome["depot_id"],
        "release_state": outcome["release_state"],
        "release_label": outcome["release_label"],
        "idempotent_replay": outcome["idempotent_replay"],
        "retry_action": outcome["retry_action"],
        "attempt_no": outcome["attempt_no"],
        "epoch_after": outcome["active_epoch_after"],
        "version_before": outcome["version_before"],
        "version_after": outcome["version_after"],
        "failure_code": outcome["failure_code"],
        "contaminates_shared": outcome["contaminates_shared"],
    }


def _milk_price(app: LedgerApplication, depot_id: str, query_ts: str = "2026-12-04T08:30:00Z") -> dict[str, Any]:
    response = app.handle_search(
        {
            "depot_id": depot_id,
            "query": "低温鲜牛奶",
            "query_ts": query_ts,
            "top_k": 10,
            "use_cache": False,
        }
    )
    for hit in response["hits"]:
        if hit["sku_id"] == "SKU-MILK-901":
            return {"epoch_id": response["epoch_id"], "price_cents": hit["price_cents"]}
    return {"epoch_id": response["epoch_id"], "price_cents": None, "empty_hit": response["empty_hit"]}


def _seed_baseline(app: LedgerApplication, samples: Path) -> dict[str, str]:
    baseline = _load_json(samples / "batch_baseline_depots.json")
    baseline_epochs: dict[str, str] = {}
    for depot_payload in baseline["depots"]:
        published = app.handle_publish(depot_payload)
        baseline_epochs[depot_payload["depot_id"]] = published["activation"]["epoch_id"]
    return baseline_epochs


def _fresh_app(track_dir: Path, cfg: dict[str, Any]) -> LedgerApplication:
    track_dir.mkdir(parents=True, exist_ok=True)
    store = EpochLedgerStore(track_dir / "batch_demo.sqlite3", track_dir / "segments", config=cfg)
    return LedgerApplication(store)


def _release_brief(result: dict[str, Any], app: LedgerApplication, depot_ids: list[str]) -> dict[str, Any]:
    return {
        "batch_id": result["batch_id"],
        "attempt_no": result["attempt_no"],
        "decision": result["decision"],
        "decision_label": result["decision_label"],
        "batch_status": result["batch_status"],
        "contaminated_shared_data": result["contaminated_shared_data"],
        "decision_basis": result["decision_basis"],
        "summary": result["summary"],
        "depots": [_compact_depot(d) for d in result["depots"]],
        "price_caliber": result["price_caliber"],
        "milk_prices": {depot: _milk_price(app, depot) for depot in depot_ids},
    }


def _run_contamination_track(root: Path, samples: Path, cfg: dict[str, Any], depot_ids: list[str]) -> dict[str, Any]:
    app = _fresh_app(root / "contamination", cfg)
    baseline_epochs = _seed_baseline(app, samples)
    baseline_prices = {depot: _milk_price(app, depot) for depot in depot_ids}

    contaminated = _load_json(samples / "batch_release_contaminated.json")
    first = app.handle_batch_publish(copy.deepcopy(contaminated))
    first_brief = _release_brief(first, app, depot_ids)

    corrected = copy.deepcopy(contaminated)
    for depot in corrected["depots"]:
        if depot.get("depot_id") == "SH-HZ-XH":
            for event in depot.get("events", []):
                if event.get("event_id") == "evt-shared-milk-01":
                    event["price_effective_ts"] = "2026-12-04T07:50:00Z"
                    event["event_ts"] = "2026-12-04T07:52:00Z"
    retry = app.handle_batch_publish(corrected)
    retry_brief = _release_brief(retry, app, depot_ids)
    ledger = app.handle_batch_release_status(contaminated["batch_id"])

    return {
        "baseline_epochs": baseline_epochs,
        "baseline_milk_prices": baseline_prices,
        "first_attempt_contaminated_abort": first_brief,
        "retry_after_shared_correction": retry_brief,
        "ledger_depot_rows": [
            {
                "depot_id": row["depot_id"],
                "release_state": row["release_state"],
                "attempt_no": row["attempt_no"],
                "epoch_id": row["epoch_id"],
                "failure_code": row["failure_code"],
                "contaminates_shared": bool(row["contaminates_shared"]),
            }
            for row in (ledger["depots"] if ledger else [])
        ],
        "journal_actions": [
            {"depot_id": row["depot_id"], "attempt_no": row["attempt_no"], "action": row["action"],
             "release_state": row["release_state"], "epoch_id": row["epoch_id"]}
            for row in (ledger["journal"] if ledger else [])
        ],
    }


def _run_partial_track(root: Path, samples: Path, cfg: dict[str, Any], depot_ids: list[str]) -> dict[str, Any]:
    app = _fresh_app(root / "partial", cfg)
    baseline_epochs = _seed_baseline(app, samples)
    baseline_prices = {depot: _milk_price(app, depot) for depot in depot_ids}

    partial = _load_json(samples / "batch_release_partial.json")
    first = app.handle_batch_publish(copy.deepcopy(partial))
    first_brief = _release_brief(first, app, depot_ids)

    # Retry the exact same invalid envelope first: the failed depot must stay old
    # and the successful depots must be idempotent skips.
    same_invalid_retry = app.handle_batch_publish(copy.deepcopy(partial))
    same_invalid_brief = _release_brief(same_invalid_retry, app, depot_ids)

    retry_fixed = _load_json(samples / "batch_release_partial_retry_fixed.json")
    fixed_retry = app.handle_batch_publish(copy.deepcopy(retry_fixed))
    fixed_brief = _release_brief(fixed_retry, app, depot_ids)
    ledger = app.handle_batch_release_status(partial["batch_id"])

    return {
        "baseline_epochs": baseline_epochs,
        "baseline_milk_prices": baseline_prices,
        "first_attempt_partial": first_brief,
        "same_invalid_payload_retry": same_invalid_brief,
        "retry_after_depot_correction": fixed_brief,
        "ledger_depot_rows": [
            {
                "depot_id": row["depot_id"],
                "release_state": row["release_state"],
                "attempt_no": row["attempt_no"],
                "epoch_id": row["epoch_id"],
                "failure_code": row["failure_code"],
                "contaminates_shared": bool(row["contaminates_shared"]),
            }
            for row in (ledger["depots"] if ledger else [])
        ],
        "journal_actions": [
            {"depot_id": row["depot_id"], "attempt_no": row["attempt_no"], "action": row["action"],
             "release_state": row["release_state"], "epoch_id": row["epoch_id"]}
            for row in (ledger["journal"] if ledger else [])
        ],
    }


def run_batch_demo_scenario(sample_dir: Path | str | None = None) -> dict[str, Any]:
    """Execute both arbitration tracks and return a JSON-serializable delivery summary."""
    samples = Path(sample_dir) if sample_dir is not None else (_repo_root() / "sample_data")
    cfg = load_depot_config(_repo_root() / "configs" / "depot_index.json")
    depot_ids = ["SH-PD-07", "SH-HZ-XH", "SH-SZ-SIP"]

    with tempfile.TemporaryDirectory(prefix="fresh_batch_demo_") as tmp:
        root = Path(tmp)
        contamination_track = _run_contamination_track(root, samples, cfg, depot_ids)
        partial_track = _run_partial_track(root, samples, cfg, depot_ids)

    return {
        "mode": "batch-demo",
        "batch_entry": "POST /api/batch-publish (CLI: batch-publish)",
        "depot_ids": depot_ids,
        "contamination_track": contamination_track,
        "partial_track": partial_track,
    }
