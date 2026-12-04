"""End-to-end integration tests covering HTTP invoke_endpoint, CLI demo/degraded, and SQLite WAL state propagation."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from fresh_index_ledger.api import LedgerApplication, invoke_endpoint
from fresh_index_ledger.cli import run_degraded_scenario, run_demo_scenario
from fresh_index_ledger.core.epoch_db import EpochLedgerStore, load_depot_config


REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = REPO_ROOT / "sample_data"


class TestE2ELedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        cfg = load_depot_config(REPO_ROOT / "configs" / "depot_index.json")
        self.store = EpochLedgerStore(root / "e2e.sqlite3", root / "segments", config=cfg)
        self.app = LedgerApplication(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_healthz_and_routes_endpoints(self) -> None:
        """GET /healthz reports WAL mode and GET /routes enumerates all operational endpoints."""
        code, health = invoke_endpoint(self.app, "GET", "/healthz")
        self.assertEqual(code, 200)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["sqlite_journal_mode"].lower(), "wal")

        code_r, routes = invoke_endpoint(self.app, "GET", "/routes")
        self.assertEqual(code_r, 200)
        paths = {item["path"] for item in routes["routes"]}
        self.assertTrue(
            {"/healthz", "/routes", "/api/publish", "/api/revoke", "/api/rollback", "/api/search", "/api/reconcile"}.issubset(paths)
        )

    def test_full_http_publish_revoke_reconcile_rollback_propagation(self) -> None:
        """Full HTTP API pipeline propagates SQLite WAL state across publish, revoke, search, reconcile, and rollback."""
        v1 = json.loads((SAMPLE_DIR / "depot_delta_batch_v1.json").read_text(encoding="utf-8"))
        v2 = json.loads((SAMPLE_DIR / "depot_delta_batch_v2.json").read_text(encoding="utf-8"))
        rev = json.loads((SAMPLE_DIR / "stockout_revocations.json").read_text(encoding="utf-8"))
        wms = json.loads((SAMPLE_DIR / "wms_inventory_truth.json").read_text(encoding="utf-8"))

        c1, r1 = invoke_endpoint(self.app, "POST", "/api/publish", v1)
        self.assertEqual(c1, 200)
        self.assertEqual(r1["activation"]["new_version"], 1)

        c2, r2 = invoke_endpoint(self.app, "POST", "/api/publish", v2)
        self.assertEqual(c2, 200)
        self.assertEqual(r2["activation"]["new_version"], 2)

        cs1, s1 = invoke_endpoint(
            self.app,
            "POST",
            "/api/search",
            {"depot_id": "SH-PD-07", "query": "鲜牛奶", "query_ts": "2026-12-04T12:10:00Z"},
        )
        self.assertEqual(cs1, 200)
        self.assertEqual([h["sku_id"] for h in s1["hits"][:2]], ["SKU-MILK-901", "SKU-MILK-902"])

        cr, rev_out = invoke_endpoint(self.app, "POST", "/api/revoke", rev)
        self.assertEqual(cr, 200)
        self.assertEqual(sorted(rev_out["revoked_skus"]), ["SKU-FISH-502", "SKU-YOGURT-908"])

        crec, rec_out = invoke_endpoint(self.app, "POST", "/api/reconcile", wms)
        self.assertEqual(crec, 200)
        self.assertEqual(rec_out["receipt"]["status"], "RECONCILED_OK")
        self.assertTrue(rec_out["signature_verified"])

        crb, rb_out = invoke_endpoint(
            self.app,
            "POST",
            "/api/rollback",
            {"depot_id": "SH-PD-07", "reason": "e2e_revert", "executed_ts": "2026-12-04T12:25:00Z"},
        )
        self.assertEqual(crb, 200)
        self.assertEqual(rb_out["to_epoch_id"], "ep-20261204-0800")

        cs2, s2 = invoke_endpoint(
            self.app,
            "POST",
            "/api/search",
            {"depot_id": "SH-PD-07", "query": "鲜牛奶", "query_ts": "2026-12-04T12:10:00Z"},
        )
        self.assertEqual(cs2, 200)
        self.assertFalse(s2["cache_hit"])
        hit_ids = [h["sku_id"] for h in s2["hits"]]
        self.assertEqual(hit_ids[0], "SKU-MILK-901")
        self.assertNotIn("SKU-MILK-902", hit_ids)
        self.assertNotIn("SKU-FISH-502", hit_ids)
        self.assertNotIn("SKU-YOGURT-908", hit_ids)

    def test_http_conflict_and_not_found_error_mapping(self) -> None:
        """HTTP API maps stale commits (TRAP-26) to 409 Conflict and unknown paths to 404."""
        v1 = json.loads((SAMPLE_DIR / "depot_delta_batch_v1.json").read_text(encoding="utf-8"))
        invoke_endpoint(self.app, "POST", "/api/publish", v1)
        stale_v2 = json.loads((SAMPLE_DIR / "depot_delta_batch_v2.json").read_text(encoding="utf-8"))
        stale_v2["expected_version"] = 0

        code_conflict, err = invoke_endpoint(self.app, "POST", "/api/publish", stale_v2)
        self.assertEqual(code_conflict, 409)
        self.assertEqual(err["error"], "StaleEpochCommitError")

        code_404, _ = invoke_endpoint(self.app, "GET", "/api/nonexistent")
        self.assertEqual(code_404, 404)

    def test_cli_demo_scenario_succeeds(self) -> None:
        """CLI demo workflow completes end-to-end with verified reconciliation and rollback cache invalidation."""
        summary = run_demo_scenario(SAMPLE_DIR)
        self.assertEqual(summary["mode"], "demo")
        self.assertTrue(summary["cache_hit_before_revocation"])
        self.assertTrue(summary["post_revocation_salmon_empty_hit"])
        self.assertEqual(summary["reconciliation_status"], "RECONCILED_OK")
        self.assertTrue(summary["reconciliation_signature_verified"])
        self.assertFalse(summary["post_rollback_cache_hit"])

    def test_cli_degraded_scenario_catches_all_guard_conditions(self) -> None:
        """CLI degraded workflow validates TRAP-23, TRAP-25, TRAP-26, TRAP-42, TRAP-43, and TRAP-54."""
        summary = run_degraded_scenario(SAMPLE_DIR)
        self.assertEqual(summary["mode"], "degraded")
        self.assertEqual(summary["quarantined_count"], 3)
        self.assertTrue(summary["window_conflict_blocked"])
        self.assertTrue(summary["stale_commit_blocked"])
        self.assertEqual(summary["boundary_start_hit_count"], 1)
        self.assertTrue(summary["boundary_end_excluded"])
        self.assertEqual(summary["zero_hit_reason"], "NO_MATCHING_POSTINGS")
        self.assertTrue(summary["rollback_fingerprint_rotated"])


if __name__ == "__main__":
    unittest.main()
