"""Tests for M8 batch_release: multi-depot arbitration, partial release, and retry idempotency.

Covers the business contract from the batch release entry:

* shared-batch-data contamination (future leakage on the common price event)
  forces ABORT_BATCH with written basis and leaves every depot on its old epoch;
* depot-local validation failure yields PARTIAL_RELEASE: healthy depots take the
  new batch, the failed depot keeps its old sellable result and is never
  overwritten by another depot's index;
* every result marks each depot as ``RELEASED_NEW_BATCH`` (已上线新批) or
  ``KEPT_OLD_VERSION`` (保留旧版可售结果);
* same ``batch_id`` retries never re-switch successful depots, and a failed
  depot only enters the new batch after its corrected payload passes.
"""

from __future__ import annotations

import contextlib
import copy
import io
import json
import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.api import LedgerApplication, invoke_endpoint
from fresh_index_ledger.batch_release import BatchReleaseService, parse_batch_request
from fresh_index_ledger.cli import main as cli_main
from fresh_index_ledger.cli import run_batch_demo_scenario
from fresh_index_ledger.core.epoch_db import EpochLedgerStore, load_depot_config

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = REPO_ROOT / "sample_data"

DEPOT_PD07 = "SH-PD-07"
DEPOT_HZ = "SH-HZ-XH"
DEPOT_SIP = "SH-SZ-SIP"
ALL_DEPOTS = [DEPOT_PD07, DEPOT_HZ, DEPOT_SIP]
SHARED_SKU = "SKU-MILK-901"


def load_sample(name: str) -> dict:
    return json.loads((SAMPLE_DIR / name).read_text(encoding="utf-8"))


def milk_price(app: LedgerApplication, depot_id: str, query_ts: str = "2026-12-04T08:30:00Z") -> tuple[str | None, int | None]:
    response = app.handle_search(
        {"depot_id": depot_id, "query": "低温鲜牛奶", "query_ts": query_ts, "top_k": 10, "use_cache": False}
    )
    for hit in response["hits"]:
        if hit["sku_id"] == SHARED_SKU:
            return response["epoch_id"], int(hit["price_cents"])
    return response["epoch_id"], None


class BatchReleaseTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.cfg = load_depot_config(REPO_ROOT / "configs" / "depot_index.json")
        self.store = EpochLedgerStore(root / "batch.sqlite3", root / "segments", config=self.cfg)
        self.app = LedgerApplication(self.store)
        self.service = self.app.batch_release
        self.baseline = load_sample("batch_baseline_depots.json")
        self.baseline_epochs: dict[str, str] = {}
        for depot_payload in self.baseline["depots"]:
            published = self.app.handle_publish(depot_payload)
            self.baseline_epochs[depot_payload["depot_id"]] = published["activation"]["epoch_id"]

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def release(self, payload: dict) -> dict:
        return self.app.handle_batch_publish(payload)

    def pointer(self, depot_id: str):
        return self.app.activator.get_active_pointer(depot_id)

    def depot_outcome(self, result: dict, depot_id: str) -> dict:
        matches = [item for item in result["depots"] if item["depot_id"] == depot_id]
        self.assertEqual(len(matches), 1)
        return matches[0]


class TestBatchArbitrationAndDelivery(BatchReleaseTestBase):
    def test_clean_batch_releases_all_depots_and_replay_is_idempotent(self) -> None:
        """A fully valid batch switches every depot once; an identical retry only replays."""
        partial = load_sample("batch_release_partial.json")
        clean = copy.deepcopy(partial)
        clean["batch_id"] = "BATCH-CLEAN-001"
        for depot in clean["depots"]:
            depot["events"] = [
                event for event in depot["events"]
                if event.get("sku_id") != "SKU-EGG-404"
            ]

        result = self.release(clean)
        self.assertEqual(result["decision"], "RELEASE_ALL")
        self.assertEqual(result["batch_status"], "RELEASED_ALL")
        self.assertFalse(result["contaminated_shared_data"])
        self.assertEqual(result["summary"]["released_new"], 3)
        self.assertEqual(result["summary"]["kept_old"], 0)
        self.assertEqual(result["price_caliber"]["status"], "UNIFIED_NEW_BATCH")

        for depot_id in ALL_DEPOTS:
            outcome = self.depot_outcome(result, depot_id)
            self.assertEqual(outcome["release_state"], "RELEASED_NEW_BATCH")
            self.assertEqual(outcome["release_label"], "已上线新批")
            self.assertTrue(outcome["released_new_batch"])
            self.assertEqual(outcome["version_before"], 1)
            self.assertEqual(outcome["version_after"], 2)
            epoch_id, price = milk_price(self.app, depot_id)
            self.assertEqual(price, 1890)
            self.assertEqual(epoch_id, outcome["batch_epoch_id"])

        # Identical retry: all three are idempotent skips, pointers do not move.
        retry = self.release(copy.deepcopy(clean))
        self.assertEqual(retry["attempt_no"], 2)
        self.assertEqual(retry["summary"]["idempotent_replays"], 3)
        for depot_id in ALL_DEPOTS:
            outcome = self.depot_outcome(retry, depot_id)
            self.assertTrue(outcome["idempotent_replay"])
            self.assertEqual(outcome["release_state"], "RELEASED_NEW_BATCH")
            pointer = self.pointer(depot_id)
            self.assertEqual(pointer.version, 2)
            self.assertEqual(pointer.active_epoch_id, outcome["batch_epoch_id"])
            history = self.app.activator.list_epoch_history(depot_id)
            same_epoch = [row for row in history if row["epoch_id"] == outcome["batch_epoch_id"]]
            self.assertEqual(len(same_epoch), 1, "retried batch epoch must not be re-registered")
            self.assertEqual(same_epoch[0]["status"], "active")

    def test_shared_contamination_aborts_whole_batch_with_basis(self) -> None:
        """A bad shared-caliber record rules ABORT_BATCH; all depots keep the old version."""
        contaminated = load_sample("batch_release_contaminated.json")
        result = self.release(contaminated)

        self.assertEqual(result["decision"], "ABORT_BATCH")
        self.assertEqual(result["decision_label"], "整批停发，全部仓保留旧版可售结果")
        self.assertTrue(result["contaminated_shared_data"])
        self.assertEqual(result["batch_status"], "ABORTED")
        self.assertEqual(result["summary"]["released_new"], 0)
        self.assertEqual(result["summary"]["kept_old"], 3)
        self.assertTrue(any("共用" in line and "evt-shared-milk-01" in line for line in result["decision_basis"]))
        self.assertEqual(result["price_caliber"]["status"], "ALL_DEPOTS_RETAIN_OLD")

        hz = self.depot_outcome(result, DEPOT_HZ)
        self.assertEqual(hz["release_state"], "KEPT_OLD_VERSION")
        self.assertEqual(hz["release_label"], "保留旧版可售结果")
        self.assertEqual(hz["failure_code"], "SHARED_BATCH_DATA_CONTAMINATED")
        self.assertTrue(hz["contaminates_shared"])
        self.assertTrue(any(ev.get("shared_ref") == "shared_event:evt-shared-milk-01"
                            for ev in hz["contamination_evidence"]))
        self.assertEqual(hz["version_before"], 1)
        self.assertEqual(hz["version_after"], 1)
        self.assertEqual(hz["active_epoch_after"], self.baseline_epochs[DEPOT_HZ])

        for depot_id in (DEPOT_PD07, DEPOT_SIP):
            outcome = self.depot_outcome(result, depot_id)
            self.assertEqual(outcome["release_state"], "KEPT_OLD_VERSION")
            self.assertEqual(outcome["failure_code"], "BATCH_DECISION_ABORT")
            self.assertFalse(outcome["contaminates_shared"], "clean depots are blocked by the ruling, not contaminators")
            pointer = self.pointer(depot_id)
            self.assertEqual(pointer.active_epoch_id, self.baseline_epochs[depot_id])
            self.assertEqual(pointer.version, 1)
            _, price = milk_price(self.app, depot_id)
            self.assertEqual(price, 1990)

        _, hz_price = milk_price(self.app, DEPOT_HZ)
        self.assertEqual(hz_price, 1990, "contaminated depot must keep selling the old price")

        # The future-price shared record was quarantined under the failing depot.
        quarantined = self.app.ingest.list_quarantined(DEPOT_HZ)
        reasons = {row["reason_code"] for row in quarantined}
        self.assertIn("FUTURE_TIMESTAMP_LEAK", reasons)
        bad = [row for row in quarantined if row["event_id"] == "evt-shared-milk-01"]
        self.assertEqual(len(bad), 1)

        # Persisted batch ledger is inspectable.
        status = self.service.get_batch_status(contaminated["batch_id"])
        self.assertIsNotNone(status)
        self.assertEqual(status["decision"], "ABORT_BATCH")
        self.assertEqual(len(status["depots"]), 3)
        self.assertTrue(any(row["action"] == "KEPT_OLD" for row in status["journal"]))

    def test_depot_local_failure_partial_release_keeps_failed_depot_old(self) -> None:
        """Isolated depot-local bad record -> PARTIAL; healthy depots new, failed depot old."""
        partial = load_sample("batch_release_partial.json")
        result = self.release(partial)

        self.assertEqual(result["decision"], "PARTIAL_RELEASE")
        self.assertEqual(result["batch_status"], "PARTIAL_RELEASED")
        self.assertFalse(result["contaminated_shared_data"])
        self.assertEqual(result["summary"]["released_new"], 2)
        self.assertEqual(result["summary"]["kept_old"], 1)

        for depot_id in (DEPOT_PD07, DEPOT_HZ):
            outcome = self.depot_outcome(result, depot_id)
            self.assertEqual(outcome["release_state"], "RELEASED_NEW_BATCH")
            self.assertEqual(outcome["release_label"], "已上线新批")
            self.assertEqual(outcome["version_after"], 2)
            epoch_id, price = milk_price(self.app, depot_id)
            self.assertEqual(price, 1890)
            self.assertEqual(epoch_id, outcome["batch_epoch_id"])

        sip = self.depot_outcome(result, DEPOT_SIP)
        self.assertEqual(sip["release_state"], "KEPT_OLD_VERSION")
        self.assertEqual(sip["release_label"], "保留旧版可售结果")
        self.assertEqual(sip["failure_code"], "DEPOT_VALIDATION_REJECTED")
        self.assertFalse(sip["contaminates_shared"])
        self.assertTrue(any("仓级局部失败" in line for line in sip["basis"]))
        self.assertEqual(sip["active_epoch_after"], self.baseline_epochs[DEPOT_SIP])
        self.assertEqual(sip["segment_id"], self.pointer(DEPOT_SIP).active_segment_id)

        sip_epoch, sip_price = milk_price(self.app, DEPOT_SIP)
        self.assertEqual(sip_price, 1990)
        self.assertEqual(sip_epoch, self.baseline_epochs[DEPOT_SIP])

        # The failed depot never registered the batch epoch and its old segment
        # remains the live one; successful depots never touch its index files.
        history = self.app.activator.list_epoch_history(DEPOT_SIP)
        self.assertNotIn("ep-batch-20261204-am-SHSZSIP", {row["epoch_id"] for row in history})
        caliber = result["price_caliber"]
        self.assertEqual(caliber["status"], "SPLIT_DIVERGENCE")
        item = caliber["items"][0]
        self.assertEqual(item["sku_id"], SHARED_SKU)
        self.assertEqual(item["new_price_cents"], 1890)
        self.assertEqual(item["old_price_cents_by_depot"], {DEPOT_SIP: 1990})
        self.assertEqual(set(item["depots_on_new_batch"]), {DEPOT_PD07, DEPOT_HZ})
        self.assertEqual(item["depots_kept_old"], [DEPOT_SIP])
        self.assertEqual(item["price_spread_cents"], -100)

        # Result payload is fully JSON serializable for delivery/API transport.
        json.dumps(result, ensure_ascii=False)

    def test_unchanged_invalid_retry_keeps_failed_depot_blocked(self) -> None:
        """Retrying the same uncorrected payload must not launch the failed depot."""
        partial = load_sample("batch_release_partial.json")
        first = self.release(partial)
        self.assertEqual(first["summary"]["released_new"], 2)

        retry = self.release(copy.deepcopy(partial))
        self.assertEqual(retry["attempt_no"], 2)
        self.assertEqual(retry["decision"], "PARTIAL_RELEASE")
        self.assertEqual(retry["summary"]["idempotent_replays"], 2)

        for depot_id in (DEPOT_PD07, DEPOT_HZ):
            outcome = self.depot_outcome(retry, depot_id)
            self.assertTrue(outcome["idempotent_replay"])
            self.assertEqual(outcome["retry_action"], "IDEMPOTENT_SKIP")
            self.assertEqual(self.pointer(depot_id).version, 2)

        sip = self.depot_outcome(retry, DEPOT_SIP)
        self.assertEqual(sip["release_state"], "KEPT_OLD_VERSION")
        self.assertEqual(sip["attempt_no"], 2)
        self.assertEqual(sip["failure_code"], "DEPOT_VALIDATION_REJECTED")
        self.assertEqual(self.pointer(DEPOT_SIP).version, 1)
        _, price = milk_price(self.app, DEPOT_SIP)
        self.assertEqual(price, 1990)

        status = self.service.get_batch_status(partial["batch_id"])
        actions = [(row["depot_id"], row["action"], row["attempt_no"]) for row in status["journal"]]
        self.assertIn((DEPOT_PD07, "IDEMPOTENT_SKIP", 2), actions)
        self.assertIn((DEPOT_HZ, "IDEMPOTENT_SKIP", 2), actions)
        self.assertIn((DEPOT_SIP, "KEPT_OLD", 2), actions)

    def test_corrected_retry_switches_only_failed_depot_and_unifies_caliber(self) -> None:
        """After correction the failed depot enters the batch; healthy depots stay put."""
        partial = load_sample("batch_release_partial.json")
        self.release(partial)
        fixed = load_sample("batch_release_partial_retry_fixed.json")
        result = self.release(fixed)

        self.assertEqual(result["attempt_no"], 2)
        self.assertEqual(result["decision"], "RELEASE_ALL")
        self.assertEqual(result["batch_status"], "RELEASED_ALL")
        self.assertEqual(result["summary"]["idempotent_replays"], 2)
        self.assertEqual(result["price_caliber"]["status"], "UNIFIED_NEW_BATCH")

        for depot_id in (DEPOT_PD07, DEPOT_HZ):
            outcome = self.depot_outcome(result, depot_id)
            self.assertTrue(outcome["idempotent_replay"])
            self.assertEqual(outcome["version_after"], 2)
            self.assertEqual(self.pointer(depot_id).active_epoch_id, outcome["batch_epoch_id"])

        sip = self.depot_outcome(result, DEPOT_SIP)
        self.assertEqual(sip["release_state"], "RELEASED_NEW_BATCH")
        self.assertFalse(sip["idempotent_replay"])
        self.assertEqual(sip["attempt_no"], 2)
        self.assertEqual(sip["version_before"], 1)
        self.assertEqual(sip["version_after"], 2)
        self.assertEqual(sip["active_epoch_after"], "ep-batch-20261204-am-SHSZSIP")

        for depot_id in ALL_DEPOTS:
            _, price = milk_price(self.app, depot_id)
            self.assertEqual(price, 1890)

        # The corrected private SKU is now searchable in the Suzhou depot.
        egg = self.app.handle_search(
            {"depot_id": DEPOT_SIP, "query": "散养初生蛋", "query_ts": "2026-12-04T08:30:00Z", "top_k": 5}
        )
        egg_ids = [hit["sku_id"] for hit in egg["hits"]]
        self.assertIn("SKU-EGG-404", egg_ids)

        status = self.service.get_batch_status(fixed["batch_id"])
        self.assertTrue(all(row["release_state"] == "RELEASED_NEW_BATCH" for row in status["depots"]))
        actions = [(row["depot_id"], row["action"]) for row in status["journal"]]
        self.assertIn((DEPOT_SIP, "RELEASED"), actions)

    def test_corrected_shared_contamination_retry_releases_all(self) -> None:
        """A contaminated batch can be retried under the same id after the shared record is fixed."""
        contaminated = load_sample("batch_release_contaminated.json")
        first = self.release(contaminated)
        self.assertEqual(first["decision"], "ABORT_BATCH")

        corrected = copy.deepcopy(contaminated)
        for depot in corrected["depots"]:
            if depot["depot_id"] == DEPOT_HZ:
                for event in depot["events"]:
                    if event["event_id"] == "evt-shared-milk-01":
                        event["price_effective_ts"] = "2026-12-04T07:50:00Z"
                        event["event_ts"] = "2026-12-04T07:52:00Z"
        retry = self.release(corrected)
        self.assertEqual(retry["decision"], "RELEASE_ALL")
        self.assertEqual(retry["batch_status"], "RELEASED_ALL")
        for depot_id in ALL_DEPOTS:
            outcome = self.depot_outcome(retry, depot_id)
            self.assertEqual(outcome["release_state"], "RELEASED_NEW_BATCH")
            self.assertEqual(outcome["version_before"], 1)
            self.assertEqual(outcome["version_after"], 2)
            _, price = milk_price(self.app, depot_id)
            self.assertEqual(price, 1890)

    def test_all_or_nothing_policy_aborts_on_any_local_failure(self) -> None:
        """Explicit legacy policy stops the whole batch even for a depot-private failure."""
        partial = load_sample("batch_release_partial.json")
        partial["policy"] = "all_or_nothing"
        result = self.release(partial)
        self.assertEqual(result["decision"], "ABORT_BATCH")
        self.assertTrue(any("all_or_nothing" in line for line in result["decision_basis"]))
        for depot_id in ALL_DEPOTS:
            outcome = self.depot_outcome(result, depot_id)
            self.assertEqual(outcome["release_state"], "KEPT_OLD_VERSION")
            self.assertEqual(self.pointer(depot_id).version, 1)
            _, price = milk_price(self.app, depot_id)
            self.assertEqual(price, 1990)

    def test_explicit_partial_policy_releases_healthy_even_with_shared_hit(self) -> None:
        """The manual partial mode reports the split caliber instead of aborting."""
        contaminated = load_sample("batch_release_contaminated.json")
        contaminated["policy"] = "partial"
        result = self.release(contaminated)
        self.assertEqual(result["decision"], "PARTIAL_RELEASE")
        self.assertTrue(result["contaminated_shared_data"])
        hz = self.depot_outcome(result, DEPOT_HZ)
        self.assertEqual(hz["release_state"], "KEPT_OLD_VERSION")
        self.assertTrue(hz["contaminates_shared"])
        for depot_id in (DEPOT_PD07, DEPOT_SIP):
            outcome = self.depot_outcome(result, depot_id)
            self.assertEqual(outcome["release_state"], "RELEASED_NEW_BATCH")
        self.assertEqual(result["price_caliber"]["status"], "SPLIT_DIVERGENCE")

    def test_canonical_shared_blocks_are_projected_into_every_depot(self) -> None:
        """A batch-level shared_data.blocks payload is merged into each depot segment."""
        payload = {
            "batch_id": "BATCH-SHARED-BLOCKS-001",
            "snapshot_cutoff_ts": "2026-12-04T08:00:00Z",
            "epoch_window": {"start_ts": "2026-12-04T08:00:00Z", "end_ts": "2026-12-04T12:00:00Z"},
            "shared_data": {
                "caliber_id": "CALIBER-BLOCK-1",
                "kind": "uniform_price_adjustment",
                "blocks": [
                    {
                        "block_id": "SHARED-MILK-BLOCK",
                        "kind": "uniform_price_adjustment",
                        "scope_sku_ids": ["SKU-SHARED-MILK"],
                        "records": [
                            {
                                "event_id": "evt-block-milk",
                                "sku_id": "SKU-SHARED-MILK",
                                "sku_code": "BLKMLK",
                                "op": "upsert",
                                "sequence_no": 7001,
                                "title": "整批共用有机鲜奶 1L",
                                "category": "低温乳品",
                                "tags": ["鲜奶", "共用调价"],
                                "price_cents": 2190,
                                "stock_qty": 10,
                                "shelf_life_minutes": 3600,
                                "event_ts": "2026-12-04T07:45:00Z",
                                "price_effective_ts": "2026-12-04T07:45:00Z",
                                "effective_start_ts": "2026-12-04T08:00:00Z",
                                "effective_end_ts": "2026-12-04T20:00:00Z",
                            }
                        ],
                    }
                ],
            },
            "depots": [
                {
                    "depot_id": DEPOT_PD07,
                    "epoch_id": "ep-block-pd07",
                    "events": [
                        {
                            "event_id": "evt-local-pd07",
                            "depot_id": DEPOT_PD07,
                            "sku_id": "SKU-LOCAL-001",
                            "sku_code": "LOC001",
                            "op": "upsert",
                            "sequence_no": 1,
                            "title": "浦东本地青菜",
                            "category": "新鲜蔬菜",
                            "tags": ["叶菜"],
                            "price_cents": 690,
                            "stock_qty": 20,
                            "shelf_life_minutes": 1800,
                            "event_ts": "2026-12-04T07:40:00Z",
                            "price_effective_ts": "2026-12-04T07:40:00Z",
                            "effective_start_ts": "2026-12-04T08:00:00Z",
                            "effective_end_ts": "2026-12-04T22:00:00Z",
                        }
                    ],
                },
                {
                    "depot_id": DEPOT_HZ,
                    "epoch_id": "ep-block-hz",
                    "events": [
                        {
                            "event_id": "evt-local-hz",
                            "depot_id": DEPOT_HZ,
                            "sku_id": "SKU-LOCAL-002",
                            "sku_code": "LOC002",
                            "op": "upsert",
                            "sequence_no": 1,
                            "title": "西湖本地莲藕",
                            "category": "新鲜蔬菜",
                            "tags": ["根茎"],
                            "price_cents": 890,
                            "stock_qty": 15,
                            "shelf_life_minutes": 2400,
                            "event_ts": "2026-12-04T07:40:00Z",
                            "price_effective_ts": "2026-12-04T07:40:00Z",
                            "effective_start_ts": "2026-12-04T08:00:00Z",
                            "effective_end_ts": "2026-12-04T22:00:00Z",
                        }
                    ],
                },
            ],
        }
        result = self.release(payload)
        self.assertEqual(result["decision"], "RELEASE_ALL")
        for depot_id in (DEPOT_PD07, DEPOT_HZ):
            response = self.app.handle_search(
                {"depot_id": depot_id, "query": "整批共用有机鲜奶", "query_ts": "2026-12-04T08:30:00Z", "top_k": 5}
            )
            prices = {hit["sku_id"]: hit["price_cents"] for hit in response["hits"]}
            self.assertEqual(prices.get("SKU-SHARED-MILK"), 2190)
        self.assertEqual(result["price_caliber"]["status"], "UNIFIED_NEW_BATCH")


class TestBatchHttpAndCli(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.store = EpochLedgerStore(root / "http-batch.sqlite3", root / "segments")
        self.app = LedgerApplication(self.store)
        baseline = load_sample("batch_baseline_depots.json")
        for depot_payload in baseline["depots"]:
            self.app.handle_publish(depot_payload)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_http_batch_publish_aliases_status_and_validation(self) -> None:
        routes_code, routes = invoke_endpoint(self.app, "GET", "/routes")
        self.assertEqual(routes_code, 200)
        paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/batch-publish", paths)
        self.assertIn("/api/batch-release", paths)

        partial = load_sample("batch_release_partial.json")
        code, body = invoke_endpoint(self.app, "POST", "/api/batch-publish", partial)
        self.assertEqual(code, 200, body)
        self.assertEqual(body["decision"], "PARTIAL_RELEASE")
        self.assertEqual(len(body["depots"]), 3)

        batch_id = partial["batch_id"]
        code_get, status_body = invoke_endpoint(
            self.app, "GET", "/api/batch-release", query_params={"batch_id": batch_id}
        )
        self.assertEqual(code_get, 200)
        self.assertEqual(status_body["batch_id"], batch_id)
        self.assertEqual(len(status_body["depots"]), 3)

        code_missing, missing_body = invoke_endpoint(self.app, "GET", "/api/batch-release")
        self.assertEqual(code_missing, 400)
        self.assertEqual(missing_body["error"], "missing_batch_id")

        code_404, not_found = invoke_endpoint(
            self.app, "GET", "/api/batch-release", query_params={"batch_id": "NO-SUCH-BATCH"}
        )
        self.assertEqual(code_404, 404)
        self.assertEqual(not_found["error"], "batch_not_found")

        code_bad, bad_body = invoke_endpoint(
            self.app, "POST", "/api/batch-publish", {"batch_id": "BATCH-BAD", "depots": []}
        )
        self.assertEqual(code_bad, 400)
        self.assertEqual(bad_body["error"], "BatchRequestError")

        # Alternative path alias executes the corrected retry.
        fixed = load_sample("batch_release_partial_retry_fixed.json")
        code_alias, alias_body = invoke_endpoint(self.app, "POST", "/api/batch/publish", fixed)
        self.assertEqual(code_alias, 200, alias_body)
        self.assertEqual(alias_body["batch_status"], "RELEASED_ALL")

    def test_publish_route_delegates_batch_shaped_envelope(self) -> None:
        """A batch envelope posted to the legacy /api/publish entry is routed to M8."""
        partial = load_sample("batch_release_partial.json")
        code, body = invoke_endpoint(self.app, "POST", "/api/publish", partial)
        self.assertEqual(code, 200, body)
        self.assertEqual(body["decision"], "PARTIAL_RELEASE")
        self.assertEqual(len(body["depots"]), 3)

    def test_parse_accepts_shared_alias_and_warehouses_alias(self) -> None:
        payload = load_sample("batch_release_partial.json")
        payload["shared"] = payload.pop("shared_scope")
        payload["warehouses"] = payload.pop("depots")
        request = parse_batch_request(payload)
        self.assertEqual(len(request.depots), 3)
        self.assertIn("SKU-MILK-901", request.shared_scope.shared_sku_ids)

    def test_cli_batch_demo_scenario(self) -> None:
        summary = run_batch_demo_scenario(SAMPLE_DIR)
        self.assertEqual(summary["mode"], "batch-demo")
        contam = summary["contamination_track"]["first_attempt_contaminated_abort"]
        self.assertEqual(contam["decision"], "ABORT_BATCH")
        self.assertTrue(contam["contaminated_shared_data"])
        contam_retry = summary["contamination_track"]["retry_after_shared_correction"]
        self.assertEqual(contam_retry["decision"], "RELEASE_ALL")

        partial = summary["partial_track"]["first_attempt_partial"]
        self.assertEqual(partial["decision"], "PARTIAL_RELEASE")
        self.assertEqual(partial["price_caliber"]["status"], "SPLIT_DIVERGENCE")
        same_invalid = summary["partial_track"]["same_invalid_payload_retry"]
        self.assertEqual(same_invalid["summary"]["idempotent_replays"], 2)
        fixed = summary["partial_track"]["retry_after_depot_correction"]
        self.assertEqual(fixed["batch_status"], "RELEASED_ALL")
        self.assertEqual(fixed["summary"]["idempotent_replays"], 2)
        self.assertEqual(fixed["price_caliber"]["status"], "UNIFIED_NEW_BATCH")

    def test_cli_batch_publish_subcommand(self) -> None:
        root = Path(self._tmp.name)
        db_path = root / "cli-batch.sqlite3"
        seg_dir = root / "cli-segments"
        # Seed baseline through a separate application on the same ledger files.
        seed_store = EpochLedgerStore(db_path, seg_dir)
        seed_app = LedgerApplication(seed_store)
        for depot_payload in load_sample("batch_baseline_depots.json")["depots"]:
            seed_app.handle_publish(depot_payload)

        partial_path = SAMPLE_DIR / "batch_release_partial.json"
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            exit_code = cli_main(
                [
                    "batch-publish",
                    "--db", str(db_path),
                    "--segments", str(seg_dir),
                    "--input", str(partial_path),
                ]
            )
        self.assertEqual(exit_code, 0)
        rendered = json.loads(stdout.getvalue())
        self.assertEqual(rendered["decision"], "PARTIAL_RELEASE")
        self.assertEqual(rendered["summary"]["released_new"], 2)


class TestBatchRequestParsing(unittest.TestCase):
    def test_parse_rejects_duplicate_depots_and_bad_policy(self) -> None:
        base = load_sample("batch_release_partial.json")
        with self.assertRaises(Exception):
            parse_batch_request({"batch_id": "X"})
        dup = copy.deepcopy(base)
        dup["depots"] = [dup["depots"][0], copy.deepcopy(dup["depots"][0])]
        with self.assertRaises(Exception):
            parse_batch_request(dup)
        bad_policy = copy.deepcopy(base)
        bad_policy["policy"] = "magic"
        with self.assertRaises(Exception):
            parse_batch_request(bad_policy)

    def test_service_constructible_directly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = EpochLedgerStore(Path(tmp) / "s.sqlite3", Path(tmp) / "seg")
            service = BatchReleaseService(store)
            self.assertIsNotNone(service.ingest)
            self.assertIsNotNone(service.segmenter)
            self.assertIsNotNone(service.activator)
            self.assertIsNone(service.get_batch_status("never-batch"))


if __name__ == "__main__":
    unittest.main()
