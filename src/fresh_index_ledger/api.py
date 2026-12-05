"""Stdlib ThreadingHTTPServer and pure in-process invoke_endpoint router for fresh_index_ledger."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    EpochWindowConflictError,
    FutureLeakageError,
    LedgerError,
    RollbackTargetError,
    SegmentIntegrityError,
    StaleEpochCommitError,
    WindowBoundaryError,
    load_depot_config,
)
from fresh_index_ledger.batch_release.service import BatchReleaseService
from fresh_index_ledger.depot_delta_ingest.contracts import IngestBatchRequest
from fresh_index_ledger.depot_delta_ingest.service import DeltaIngestService
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.index_reconciler.service import IndexReconcilerService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService
from fresh_index_ledger.posting_query_engine.contracts import DepotSearchRequest
from fresh_index_ledger.posting_query_engine.service import PostingQueryService
from fresh_index_ledger.shard_rollback.contracts import RollbackDirective
from fresh_index_ledger.shard_rollback.service import ShardRollbackService
from fresh_index_ledger.stockout_revoker.service import StockoutRevokerService

ROUTE_SPEC: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL readiness probe"},
    {"method": "GET", "path": "/routes", "summary": "List available diagnostic and operational endpoints"},
    {"method": "POST", "path": "/api/publish", "summary": "Validate SKU deltas, build segment, and atomically switch epoch"},
    {"method": "POST", "path": "/api/batch-publish", "summary": "Multi-depot batch release with shared-data contamination arbitration and idempotent retry"},
    {"method": "GET", "path": "/api/batch-release", "summary": "Inspect persisted batch release ruling and per-depot outcomes (?batch_id=...)"},
    {"method": "POST", "path": "/api/revoke", "summary": "Write stockout or order-cancel tombstones for active depot epoch"},
    {"method": "POST", "path": "/api/rollback", "summary": "Roll back depot epoch pointer and invalidate stale query caches"},
    {"method": "POST", "path": "/api/search", "summary": "Run multi-field BM25 + freshness rank fusion against live epoch"},
    {"method": "POST", "path": "/api/reconcile", "summary": "Reconcile live searchable SKUs with WMS physical inventory"},
]

BATCH_PUBLISH_PATHS = frozenset({"/api/batch-publish", "/api/batch-release", "/api/batch/publish", "/api/batches/publish"})


class LedgerApplication:
    """Stateless-facade coordinator wired to an EpochLedgerStore for HTTP and in-process calls."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store
        self.ingest = DeltaIngestService(store)
        self.segmenter = InvertedSegmentService(store)
        self.activator = EpochActivatorService(store)
        self.batch_release = BatchReleaseService(store)
        self.revoker = StockoutRevokerService(store)
        self.rollback = ShardRollbackService(store)
        self.query_engine = PostingQueryService(store)
        self.reconciler = IndexReconcilerService(store)

    def handle_batch_publish(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Release a multi-depot batch with contamination arbitration and retry idempotency."""
        return self.batch_release.release_batch(payload).to_dict()

    def handle_batch_release_status(self, batch_id: str) -> dict[str, Any] | None:
        """Read the persisted ruling and per-depot outcomes for a batch."""
        return self.batch_release.get_batch_status(batch_id)

    def handle_publish(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Validate deltas, build incremental segment, and atomically promote depot epoch."""
        # Compatibility shim: a batch-shaped envelope posted to the single-depot
        # /api/publish entry is routed to the multi-depot batch release engine.
        if isinstance(payload.get("depots"), list) and str(payload.get("batch_id") or "").strip():
            return self.handle_batch_publish(payload)
        depot_id = str(payload["depot_id"])
        epoch_id = str(payload["epoch_id"])
        cutoff_ts = str(payload["snapshot_cutoff_ts"])
        window_obj = payload.get("epoch_window") or {}
        window_start = str(window_obj.get("start_ts", payload.get("window_start_ts", "")))
        window_end = str(window_obj.get("end_ts", payload.get("window_end_ts", "")))
        expected_version = int(payload.get("expected_version", 0))
        strict_leak = bool(payload.get("strict_leak_abort", False))
        raw_events = tuple(payload.get("events") or ())

        ingest_report = self.ingest.ingest_batch(
            IngestBatchRequest(
                depot_id=depot_id,
                snapshot_cutoff_ts=cutoff_ts,
                raw_events=raw_events,
                strict_leak_abort=strict_leak,
            )
        )
        active_ptr = self.activator.get_active_pointer(depot_id)
        parent_seg = payload.get("parent_segment_id")
        if parent_seg is None and active_ptr is not None:
            parent_seg = active_ptr.active_segment_id

        seg_result = self.segmenter.build_segment(
            SegmentBuildRequest(
                depot_id=depot_id,
                epoch_id=epoch_id,
                snapshot_cutoff_ts=cutoff_ts,
                delta_events=ingest_report.accepted_events,
                parent_segment_id=parent_seg,
            )
        )
        activation = self.activator.activate_epoch(
            EpochCandidate(
                depot_id=depot_id,
                epoch_id=epoch_id,
                segment_id=seg_result.manifest.segment_id,
                window_start_ts=window_start,
                window_end_ts=window_end,
                expected_version=expected_version,
                committed_ts=cutoff_ts,
            )
        )
        return {
            "ingest": ingest_report.to_dict(),
            "segment": seg_result.to_dict(),
            "activation": activation.to_dict(),
        }

    def handle_revoke(self, payload: dict[str, Any]) -> dict[str, Any]:
        depot_id = str(payload["depot_id"])
        notices = list(payload.get("revocations") or ())
        propagate = bool(payload.get("propagate_to_scheduled", True))
        receipt = self.revoker.revoke_batch(depot_id, notices, propagate_to_scheduled=propagate)
        return receipt.to_dict()

    def handle_rollback(self, payload: dict[str, Any]) -> dict[str, Any]:
        directive = RollbackDirective(
            depot_id=str(payload["depot_id"]),
            reason=str(payload.get("reason", "api_rollback")),
            executed_ts=str(payload.get("executed_ts") or DeltaIngestService.now_utc_iso()),
            target_epoch_id=payload.get("target_epoch_id"),
            expected_version=(
                int(payload["expected_version"]) if payload.get("expected_version") is not None else None
            ),
            preserve_revocations=bool(payload.get("preserve_revocations", True)),
        )
        receipt = self.rollback.rollback_depot(directive)
        return receipt.to_dict()

    def handle_search(self, payload: dict[str, Any]) -> dict[str, Any]:
        request = DepotSearchRequest(
            depot_id=str(payload["depot_id"]),
            query=str(payload.get("query", "")),
            query_ts=str(payload.get("query_ts") or DeltaIngestService.now_utc_iso()),
            top_k=int(payload.get("top_k", 10)),
            category_filter=payload.get("category_filter"),
            use_cache=bool(payload.get("use_cache", True)),
        )
        response = self.query_engine.search_depot(request)
        return response.to_dict()

    def handle_reconcile(self, payload: dict[str, Any]) -> dict[str, Any]:
        depot_id = str(payload["depot_id"])
        as_of_ts = str(payload.get("as_of_ts") or DeltaIngestService.now_utc_iso())
        physical_skus = list(payload.get("physical_skus") or ())
        receipt = self.reconciler.reconcile_depot(depot_id, physical_skus, as_of_ts)
        audit = self.reconciler.build_audit_trail(depot_id)
        return {
            "receipt": receipt.to_dict(),
            "signature_verified": self.reconciler.verify_receipt_signature(receipt),
            "audit_trail": audit.to_dict(),
        }

    def invoke_endpoint(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        query_params: dict[str, str] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Pure in-process HTTP dispatcher suitable for direct server and unit-test invocation."""
        verb = method.upper()
        clean_path = urlparse(path).path.rstrip("/") or "/"
        payload = body if isinstance(body, dict) else {}

        try:
            if verb == "GET" and clean_path == "/healthz":
                with self.store.read_session() as conn:
                    mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
                return int(HTTPStatus.OK), {
                    "status": "ok",
                    "service": self.store.config.get("service_name", "fresh_index_ledger"),
                    "sqlite_journal_mode": mode,
                }
            if verb == "GET" and clean_path == "/routes":
                return int(HTTPStatus.OK), {"routes": ROUTE_SPEC}
            if verb == "GET" and clean_path in ("/api/batch-release", "/api/batch-publish"):
                batch_id = str((query_params or {}).get("batch_id") or "").strip()
                if not batch_id:
                    return int(HTTPStatus.BAD_REQUEST), {
                        "error": "missing_batch_id",
                        "detail": "query parameter batch_id is required",
                    }
                snapshot = self.handle_batch_release_status(batch_id)
                if snapshot is None:
                    return int(HTTPStatus.NOT_FOUND), {
                        "error": "batch_not_found",
                        "batch_id": batch_id,
                    }
                return int(HTTPStatus.OK), snapshot
            if verb == "POST" and clean_path == "/api/publish":
                return int(HTTPStatus.OK), self.handle_publish(payload)
            if verb == "POST" and clean_path in BATCH_PUBLISH_PATHS:
                return int(HTTPStatus.OK), self.handle_batch_publish(payload)
            if verb == "POST" and clean_path == "/api/revoke":
                return int(HTTPStatus.OK), self.handle_revoke(payload)
            if verb == "POST" and clean_path == "/api/rollback":
                return int(HTTPStatus.OK), self.handle_rollback(payload)
            if verb == "POST" and clean_path == "/api/search":
                return int(HTTPStatus.OK), self.handle_search(payload)
            if verb == "POST" and clean_path == "/api/reconcile":
                return int(HTTPStatus.OK), self.handle_reconcile(payload)
            return int(HTTPStatus.NOT_FOUND), {
                "error": "route_not_found",
                "method": verb,
                "path": clean_path,
                "query_params": query_params or {},
            }
        except (StaleEpochCommitError, EpochWindowConflictError) as exc:
            return int(HTTPStatus.CONFLICT), {"error": type(exc).__name__, "detail": str(exc)}
        except (WindowBoundaryError, FutureLeakageError, ValueError, KeyError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": type(exc).__name__, "detail": str(exc)}
        except (RollbackTargetError, SegmentIntegrityError, LedgerError) as exc:
            return int(HTTPStatus.UNPROCESSABLE_ENTITY), {"error": type(exc).__name__, "detail": str(exc)}


def invoke_endpoint(
    app: LedgerApplication,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    query_params: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    """Module-level wrapper invoking LedgerApplication.invoke_endpoint."""
    return app.invoke_endpoint(method=method, path=path, body=body, query_params=query_params)


def make_http_handler(app: LedgerApplication) -> type[BaseHTTPRequestHandler]:
    """Bind a ThreadingHTTPServer request handler class to a LedgerApplication instance."""

    class LedgerHTTPHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def _dispatch(self, method: str) -> None:
            parsed = urlparse(self.path)
            flat_qs = {k: vals[0] for k, vals in parse_qs(parsed.query).items() if vals}
            body_dict: dict[str, Any] | None = None
            if method == "POST":
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                try:
                    body_dict = json.loads(raw.decode("utf-8"))
                except json.JSONDecodeError as exc:
                    self._send_json(int(HTTPStatus.BAD_REQUEST), {"error": "invalid_json", "detail": str(exc)})
                    return
            status_code, response_body = app.invoke_endpoint(
                method=method,
                path=parsed.path,
                body=body_dict,
                query_params=flat_qs,
            )
            self._send_json(status_code, response_body)

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch("POST")

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return LedgerHTTPHandler


def build_default_app() -> LedgerApplication:
    """Construct a LedgerApplication from environment variables or temporary workspace paths."""
    base_tmp = Path(tempfile.gettempdir()) / "fresh_index_ledger"
    db_path = Path(os.environ.get("LEDGER_DB_PATH", str(base_tmp / "ledger.sqlite3")))
    seg_dir = Path(os.environ.get("SEGMENT_STORE_DIR", str(base_tmp / "segments")))
    cfg = load_depot_config(os.environ.get("LEDGER_CONFIG_PATH"))
    store = EpochLedgerStore(db_path=db_path, segment_dir=seg_dir, config=cfg)
    return LedgerApplication(store)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run fresh_index_ledger stdlib HTTP API server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args(argv)

    app = build_default_app()
    server = ThreadingHTTPServer((args.host, args.port), make_http_handler(app))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
