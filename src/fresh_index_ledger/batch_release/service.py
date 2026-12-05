"""Service facade for the multi-depot batch release entry (M8).

Pipeline for one ``batch_id`` invocation::

    parse envelope
      -> load persisted batch/depot state (retry idempotency)
      -> phase 1: validate every actionable depot stream (quarantine persisted)
      -> arbitrate shared-data contamination (RELEASE_ALL / PARTIAL / ABORT)
      -> phase 3: build segment + atomic epoch switch only for allowed depots
      -> persist batch / per-depot / journal ledger rows
      -> build cross-depot price-caliber consistency report

Invariants enforced here:

* A depot already ``RELEASED_NEW_BATCH`` for this ``batch_id`` is never switched
  again on retry (its stored receipt is replayed as an idempotent skip).
* A depot that fails validation or is blocked by an abort ruling never gets a
  new pointer; its previous active epoch and segment stay live and are never
  touched by another depot's release (segments live under per-depot dirs).
* A failed depot only enters the new batch after a corrected payload passes
  validation on a later retry.
"""

from __future__ import annotations

import json
from typing import Any

from fresh_index_ledger.core.epoch_db import (
    EpochLedgerStore,
    SegmentIntegrityError,
    canonical_sha256,
)
from fresh_index_ledger.depot_delta_ingest.contracts import IngestBatchRequest
from fresh_index_ledger.depot_delta_ingest.service import DeltaIngestService
from fresh_index_ledger.epoch_activator.contracts import EpochCandidate
from fresh_index_ledger.epoch_activator.service import EpochActivatorService
from fresh_index_ledger.inverted_segmenter.contracts import SegmentBuildRequest
from fresh_index_ledger.inverted_segmenter.service import InvertedSegmentService

from .arbitrator import arbitrate, classify_execution_error, classify_rejections, parse_batch_request
from .contracts import (
    ACTION_BLOCKED_ABORT,
    ACTION_IDEMPOTENT_SKIP,
    ACTION_KEPT_OLD,
    ACTION_NOT_RESUBMITTED,
    ACTION_RELEASED,
    DECISION_ABORT_BATCH,
    FAIL_BATCH_ABORT,
    STATE_KEPT_OLD,
    STATE_RELEASED_NEW,
    BatchReleaseRequest,
    DepotEvaluation,
)
from .results import (
    CALIBER_ALL_OLD,
    CALIBER_NO_SCOPE,
    CALIBER_SPLIT,
    CALIBER_UNIFIED,
    BatchReleaseResult,
    DepotReleaseOutcome,
    PriceCaliberItem,
    PriceCaliberReport,
    label_for_decision,
    label_for_state,
)


class BatchReleaseService:
    """Orchestrates contamination-aware, idempotent multi-depot batch releases."""

    def __init__(self, store: EpochLedgerStore) -> None:
        self.store = store
        self.ingest = DeltaIngestService(store)
        self.segmenter = InvertedSegmentService(store)
        self.activator = EpochActivatorService(store)

    # ------------------------------------------------------------------ entry

    def release_batch(self, payload: dict[str, Any] | BatchReleaseRequest) -> BatchReleaseResult:
        """Release (or adjudicate/retry) one multi-depot batch and return the result."""
        request = parse_batch_request(payload) if isinstance(payload, dict) else payload
        return self._execute(request)

    def get_batch_status(self, batch_id: str) -> dict[str, Any] | None:
        """Return the persisted batch ledger snapshot for operational inspection."""
        batch_row = self._load_batch_row(batch_id)
        if batch_row is None:
            return None
        depot_rows = self._load_depot_rows(batch_id)
        journal = self._load_journal(batch_id)
        return {
            "batch_id": batch_row["batch_id"],
            "batch_name": batch_row["batch_name"],
            "policy": batch_row["policy"],
            "decision": batch_row["decision"],
            "batch_status": batch_row["batch_status"],
            "contaminated_shared_data": bool(batch_row["contaminated_shared_data"]),
            "decision_basis": json.loads(batch_row["decision_basis_json"] or "[]"),
            "request_digest": batch_row["request_digest"],
            "attempt_count": int(batch_row["attempt_count"]),
            "created_ts": batch_row["created_ts"],
            "updated_ts": batch_row["updated_ts"],
            "depots": [self._depot_row_to_dict(row) for row in depot_rows.values()],
            "journal": journal,
        }

    # ------------------------------------------------------------- main flow

    def _execute(self, request: BatchReleaseRequest) -> BatchReleaseResult:
        released_ts = DeltaIngestService.now_utc_iso()
        request_digest = canonical_sha256(request.raw)

        prior_batch = self._load_batch_row(request.batch_id)
        batch_attempt = int(prior_batch["attempt_count"]) + 1 if prior_batch else 1
        prior_depot_rows = self._load_depot_rows(request.batch_id)

        outcomes: list[DepotReleaseOutcome] = []
        evaluations: list[DepotEvaluation] = []
        depot_attempts: dict[str, int] = {}

        # Phase 1 + idempotency short-circuit for depots already on the batch.
        for submission in request.depots:
            prior_row = prior_depot_rows.get(submission.depot_id)
            if prior_row is not None and prior_row["depot_result"] == STATE_RELEASED_NEW:
                depot_attempts[submission.depot_id] = int(prior_row["attempt_no"])
                outcome = self._outcome_from_persisted_row(
                    batch_id=request.batch_id,
                    row=prior_row,
                    attempt_no=int(prior_row["attempt_no"]),
                    idempotent_replay=True,
                    included_in_request=True,
                    retry_action=ACTION_IDEMPOTENT_SKIP,
                    basis=(
                        f"批次 {request.batch_id} 第 {prior_row['attempt_no']} 次尝试已将本仓切换至 "
                        f"{prior_row['epoch_id']}；同一批次重试不重复上线，本次跳过且不再切换指针",
                    ),
                )
                outcomes.append(outcome)
                self._append_journal(
                    request.batch_id, submission.depot_id, batch_attempt,
                    ACTION_IDEMPOTENT_SKIP, STATE_RELEASED_NEW, prior_row["epoch_id"],
                    f"idempotent replay of released epoch {prior_row['epoch_id']}",
                )
                continue

            depot_attempt = int(prior_row["attempt_no"]) + 1 if prior_row else 1
            depot_attempts[submission.depot_id] = depot_attempt
            evaluation = self._validate_depot(request, submission)
            evaluations.append(evaluation)

        ruling = arbitrate(evaluations, request.shared_scope, request.policy)

        # Phase 3: execute only the depots the ruling allows.
        for evaluation in evaluations:
            submission = evaluation.submission
            depot_id = submission.depot_id
            attempt_no = depot_attempts[depot_id]

            if depot_id not in ruling.allowed_depot_ids or not evaluation.valid:
                outcome = self._build_retained_outcome(
                    request=request,
                    evaluation=evaluation,
                    ruling=ruling,
                    attempt_no=attempt_no,
                )
            else:
                outcome = self._execute_depot_release(request, evaluation, attempt_no)

            outcomes.append(outcome)
            self._persist_depot_row(request.batch_id, outcome, request_digest)

        # Depots known to the batch but absent from this retry envelope keep their
        # persisted state and are reported as part of the delivered batch result.
        submitted_ids = {sub.depot_id for sub in request.depots}
        for depot_id, row in prior_depot_rows.items():
            if depot_id in submitted_ids:
                continue
            outcome = self._outcome_from_persisted_row(
                batch_id=request.batch_id,
                row=row,
                attempt_no=int(row["attempt_no"]),
                idempotent_replay=(row["depot_result"] == STATE_RELEASED_NEW),
                included_in_request=False,
                retry_action=ACTION_NOT_RESUBMITTED,
                basis=(
                    f"本次重试未提交仓 {depot_id} 的载荷，沿用批次 {request.batch_id} "
                    f"第 {row['attempt_no']} 次尝试的持久化结果（{row['depot_result']}）"
                ),
            )
            outcomes.append(outcome)

        # Stable ordering: request order first, then any ledger-only depots.
        order_index = {sub.depot_id: idx for idx, sub in enumerate(request.depots)}
        outcomes.sort(key=lambda item: (0, order_index[item.depot_id]) if item.depot_id in order_index else (1, item.depot_id))

        price_caliber = self._build_price_caliber(request, outcomes)
        batch_status = self._aggregate_batch_status(outcomes, ruling.decision)

        result = BatchReleaseResult(
            batch_id=request.batch_id,
            batch_name=request.batch_name,
            released_ts=released_ts,
            attempt_no=batch_attempt,
            request_digest=request_digest,
            decision=ruling.decision,
            decision_label=label_for_decision(ruling.decision),
            batch_status=batch_status,
            policy=request.policy,
            contaminated_shared_data=ruling.contaminated_shared_data,
            arbitration=ruling.to_dict(),
            decision_basis=ruling.basis,
            depots=tuple(outcomes),
            price_caliber=price_caliber,
        )

        self._persist_batch_row(result, ruling, request.shared_scope.digest_payload() if not request.shared_scope.is_empty else None)
        return result

    # ------------------------------------------------------------- phase 1

    def _effective_raw_events(self, request: BatchReleaseRequest, submission: Any) -> list[dict[str, Any]]:
        """Project applicable canonical shared blocks ahead of depot-local events."""
        effective: list[dict[str, Any]] = []
        for block in request.shared_scope.blocks:
            if submission.include_shared_blocks is not None and "*" not in submission.include_shared_blocks:
                if block.block_id not in submission.include_shared_blocks:
                    continue
            if block.applies_to_depots is not None and "*" not in block.applies_to_depots:
                if submission.depot_id not in block.applies_to_depots:
                    continue
            for record in block.records:
                stamped = dict(record)
                stamped["depot_id"] = submission.depot_id
                stamped.setdefault("_batch_shared_block_id", block.block_id)
                effective.append(stamped)
        effective.extend(dict(event) for event in submission.events)
        return effective

    def _validate_depot(self, request: BatchReleaseRequest, submission: Any) -> DepotEvaluation:
        """Run the existing ingest guards for one depot and classify rejections."""
        raw_events = tuple(self._effective_raw_events(request, submission))
        report = self.ingest.ingest_batch(
            IngestBatchRequest(
                depot_id=submission.depot_id,
                snapshot_cutoff_ts=submission.snapshot_cutoff_ts,
                raw_events=raw_events,
                strict_leak_abort=False,
            )
        )

        if request.validation_gate == "hard_errors_only" or not report.quarantined:
            return DepotEvaluation(submission=submission, valid=True, ingest_report=report, verdict=None)

        verdict = classify_rejections(submission.depot_id, report.quarantined, request.shared_scope)
        return DepotEvaluation(submission=submission, valid=False, ingest_report=report, verdict=verdict)

    # ------------------------------------------------------------- phase 3

    def _execute_depot_release(
        self,
        request: BatchReleaseRequest,
        evaluation: DepotEvaluation,
        attempt_no: int,
    ) -> DepotReleaseOutcome:
        submission = evaluation.submission
        depot_id = submission.depot_id
        report = evaluation.ingest_report
        assert report is not None

        pointer_before = self.activator.get_active_pointer(depot_id)
        parent_segment_id = submission.parent_segment_id
        if parent_segment_id is None and pointer_before is not None:
            parent_segment_id = pointer_before.active_segment_id

        try:
            seg_result = self.segmenter.build_segment(
                SegmentBuildRequest(
                    depot_id=depot_id,
                    epoch_id=submission.epoch_id,
                    snapshot_cutoff_ts=submission.snapshot_cutoff_ts,
                    delta_events=report.accepted_events,
                    parent_segment_id=parent_segment_id,
                )
            )
            expected_version = submission.expected_version
            if expected_version is None:
                expected_version = pointer_before.version if pointer_before is not None else 0
            activation = self.activator.activate_epoch(
                EpochCandidate(
                    depot_id=depot_id,
                    epoch_id=submission.epoch_id,
                    segment_id=seg_result.manifest.segment_id,
                    window_start_ts=submission.window_start_ts,
                    window_end_ts=submission.window_end_ts,
                    expected_version=expected_version,
                    committed_ts=request.snapshot_cutoff_ts,
                )
            )
        except Exception as exc:  # noqa: BLE001 - batch per-depot isolation must contain failures
            verdict = classify_execution_error(depot_id, exc)
            self._append_journal(
                request.batch_id, depot_id, attempt_no, ACTION_KEPT_OLD,
                STATE_KEPT_OLD, submission.epoch_id, f"{verdict.code}: {verdict.message}",
            )
            return DepotReleaseOutcome(
                depot_id=depot_id,
                release_state=STATE_KEPT_OLD,
                release_label=label_for_state(STATE_KEPT_OLD),
                retry_action=ACTION_KEPT_OLD,
                idempotent_replay=False,
                included_in_request=True,
                attempt_no=attempt_no,
                batch_epoch_id=submission.epoch_id,
                active_epoch_before=pointer_before.active_epoch_id if pointer_before else None,
                active_epoch_after=pointer_before.active_epoch_id if pointer_before else None,
                version_before=pointer_before.version if pointer_before else None,
                version_after=pointer_before.version if pointer_before else None,
                segment_id=pointer_before.active_segment_id if pointer_before else None,
                failure_code=verdict.code,
                failure_detail=verdict.message,
                contaminates_shared=verdict.contaminates_shared,
                contamination_evidence=tuple(item.to_dict() for item in verdict.rejected) or tuple(
                    {"evidence": line} for line in verdict.evidence
                ),
                basis=verdict.evidence,
                ingest_summary=report.to_dict(),
                activation=None,
            )

        self._append_journal(
            request.batch_id, depot_id, attempt_no, ACTION_RELEASED,
            STATE_RELEASED_NEW, activation.epoch_id,
            f"switch {activation.previous_epoch_id} v{activation.previous_version} -> "
            f"{activation.epoch_id} v{activation.new_version} segment={activation.segment_id}",
        )
        return DepotReleaseOutcome(
            depot_id=depot_id,
            release_state=STATE_RELEASED_NEW,
            release_label=label_for_state(STATE_RELEASED_NEW),
            retry_action=ACTION_RELEASED,
            idempotent_replay=False,
            included_in_request=True,
            attempt_no=attempt_no,
            batch_epoch_id=submission.epoch_id,
            active_epoch_before=activation.previous_epoch_id,
            active_epoch_after=activation.epoch_id,
            version_before=activation.previous_version,
            version_after=activation.new_version,
            segment_id=activation.segment_id,
            failure_code=None,
            failure_detail=None,
            contaminates_shared=False,
            contamination_evidence=(),
            basis=(
                f"仓 {depot_id} 校验通过（接受 {len(report.accepted_events)} 条、"
                f"隔离 {len(report.quarantined)} 条），"
                f"已构建段 {activation.segment_id} 并原子切换至新批世代 {activation.epoch_id}（版本 "
                f"{activation.previous_version}->{activation.new_version}）"
            ),
            ingest_summary=report.to_dict(),
            activation=activation.to_dict(),
        )

    def _build_retained_outcome(
        self,
        request: BatchReleaseRequest,
        evaluation: DepotEvaluation,
        ruling: Any,
        attempt_no: int,
    ) -> DepotReleaseOutcome:
        submission = evaluation.submission
        depot_id = submission.depot_id
        pointer = self.activator.get_active_pointer(depot_id)

        if evaluation.verdict is not None and not evaluation.valid:
            verdict = evaluation.verdict
            failure_code = verdict.code
            failure_detail = verdict.message
            evidence = tuple(item.to_dict() for item in verdict.rejected)
            basis_lines = list(verdict.evidence)
            action = ACTION_KEPT_OLD
            journal_action = ACTION_KEPT_OLD
            depot_contaminates_shared = bool(verdict.contaminates_shared)
        else:
            # Validation passed but the batch ruling forbids switching (abort).
            failure_code = FAIL_BATCH_ABORT
            failure_detail = (
                f"批次裁定 {ruling.decision}，本仓虽校验通过但按裁定不切换："
                f"{label_for_decision(ruling.decision)}"
            )
            evidence = ({"ruling_decision": ruling.decision, "basis": list(ruling.basis)},)
            basis_lines = [
                f"本仓数据校验通过，但批次裁定为 {ruling.decision}：" + "；".join(ruling.basis[:3]),
                "失败仓/受阻断仓保留旧版可售结果，待污染排除或补正后随同一 batch_id 重试",
            ]
            action = ACTION_BLOCKED_ABORT
            journal_action = ACTION_BLOCKED_ABORT
            # This depot's own data is clean; contamination is a batch-level fact
            # attributed to the offending depot(s) in the ruling findings.
            depot_contaminates_shared = False

        self._append_journal(
            request.batch_id, depot_id, attempt_no, journal_action,
            STATE_KEPT_OLD, pointer.active_epoch_id if pointer else submission.epoch_id,
            f"{failure_code}: {failure_detail}",
        )
        return DepotReleaseOutcome(
            depot_id=depot_id,
            release_state=STATE_KEPT_OLD,
            release_label=label_for_state(STATE_KEPT_OLD),
            retry_action=action,
            idempotent_replay=False,
            included_in_request=True,
            attempt_no=attempt_no,
            batch_epoch_id=submission.epoch_id,
            active_epoch_before=pointer.active_epoch_id if pointer else None,
            active_epoch_after=pointer.active_epoch_id if pointer else None,
            version_before=pointer.version if pointer else None,
            version_after=pointer.version if pointer else None,
            segment_id=pointer.active_segment_id if pointer else None,
            failure_code=failure_code,
            failure_detail=failure_detail,
            contaminates_shared=depot_contaminates_shared,
            contamination_evidence=evidence,
            basis=tuple(basis_lines),
            ingest_summary=evaluation.ingest_report.to_dict() if evaluation.ingest_report else None,
            activation=None,
        )

    # ------------------------------------------------------------- caliber

    def _read_active_price(self, depot_id: str, sku_id: str) -> int | None:
        pointer = self.activator.get_active_pointer(depot_id)
        if pointer is None:
            return None
        try:
            payload = self.segmenter.load_segment_payload(pointer.active_segment_id)
        except SegmentIntegrityError:
            return None
        doc = payload.get("documents", {}).get(sku_id)
        if not doc:
            return None
        try:
            return int(doc.get("price_cents"))
        except (TypeError, ValueError):
            return None

    def _build_price_caliber(
        self,
        request: BatchReleaseRequest,
        outcomes: tuple[DepotReleaseOutcome, ...] | list[DepotReleaseOutcome],
    ) -> PriceCaliberReport:
        scope = request.shared_scope
        sku_ids = tuple(sorted(scope.shared_sku_ids))
        if not sku_ids:
            return PriceCaliberReport(
                caliber_id=scope.caliber_id,
                status=CALIBER_NO_SCOPE,
                shared_sku_ids=(),
                items=(),
                basis="批次未声明整批共用调价 SKU/事件，各仓价格口径独立，不做跨仓一致性比对",
            )

        items: list[PriceCaliberItem] = []
        split = False
        all_old = True
        all_new = True
        for sku_id in sku_ids:
            on_new: list[str] = []
            kept_old: list[str] = []
            old_prices: dict[str, int] = {}
            new_prices: set[int] = set()
            for outcome in outcomes:
                pointer = self.activator.get_active_pointer(outcome.depot_id)
                price = self._read_active_price(outcome.depot_id, sku_id)
                if pointer is not None and pointer.active_epoch_id == outcome.batch_epoch_id:
                    on_new.append(outcome.depot_id)
                    all_old = False
                    if price is not None:
                        new_prices.add(price)
                else:
                    kept_old.append(outcome.depot_id)
                    all_new = False
                    if price is not None:
                        old_prices[outcome.depot_id] = price
            if on_new and kept_old:
                split = True
            new_price = sorted(new_prices)[0] if new_prices else None
            spread = None
            if new_price is not None and old_prices:
                spread = new_price - min(old_prices.values())
            items.append(
                PriceCaliberItem(
                    sku_id=sku_id,
                    new_price_cents=new_price,
                    old_price_cents_by_depot=old_prices,
                    depots_on_new_batch=tuple(sorted(on_new)),
                    depots_kept_old=tuple(sorted(kept_old)),
                    price_spread_cents=spread,
                )
            )

        if split:
            status = CALIBER_SPLIT
            basis = (
                "同一批共用调价在部分仓已生效新价、在保留旧版的仓仍售卖旧价，口径分裂；"
                "结果已逐仓标注，失败仓补正并同批重试后可收敛为统一口径"
            )
        elif all_new:
            status = CALIBER_UNIFIED
            basis = "全部仓的活跃世代均指向本批新批，共用调价 SKU 跨仓价格口径一致"
        elif all_old:
            status = CALIBER_ALL_OLD
            basis = "批次未发生任何切换（整批停发或全部失败），所有仓继续沿用旧版价格，尚未产生两套口径"
        else:
            status = CALIBER_SPLIT
            basis = "部分仓缺少共用 SKU 价格证据，按口径分裂风险处理并要求人工核对"

        return PriceCaliberReport(
            caliber_id=scope.caliber_id,
            status=status,
            shared_sku_ids=sku_ids,
            items=tuple(items),
            basis=basis,
        )

    # ------------------------------------------------------------- persistence

    def _load_batch_row(self, batch_id: str) -> dict[str, Any] | None:
        with self.store.read_session() as conn:
            row = conn.execute(
                "SELECT * FROM batch_release WHERE batch_id = ?", (batch_id,)
            ).fetchone()
        return dict(row) if row is not None else None

    def _load_depot_rows(self, batch_id: str) -> dict[str, dict[str, Any]]:
        with self.store.read_session() as conn:
            rows = conn.execute(
                "SELECT * FROM batch_depot_release WHERE batch_id = ?", (batch_id,)
            ).fetchall()
        return {row["depot_id"]: dict(row) for row in rows}

    def _load_journal(self, batch_id: str, limit: int = 200) -> list[dict[str, Any]]:
        with self.store.read_session() as conn:
            rows = conn.execute(
                """
                SELECT depot_id, attempt_no, action, release_state, epoch_id, detail, recorded_ts
                FROM batch_release_journal
                WHERE batch_id = ?
                ORDER BY id ASC
                LIMIT ?
                """,
                (batch_id, limit),
            ).fetchall()
        return [dict(row) for row in rows]

    def _append_journal(
        self,
        batch_id: str,
        depot_id: str,
        attempt_no: int,
        action: str,
        release_state: str | None,
        epoch_id: str | None,
        detail: str,
    ) -> None:
        with self.store.write_transaction() as conn:
            conn.execute(
                """
                INSERT INTO batch_release_journal (
                    batch_id, depot_id, attempt_no, action, release_state, epoch_id, detail, recorded_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (batch_id, depot_id, attempt_no, action, release_state, epoch_id, detail,
                 DeltaIngestService.now_utc_iso()),
            )

    def _persist_depot_row(
        self,
        batch_id: str,
        outcome: DepotReleaseOutcome,
        request_digest: str,
    ) -> None:
        with self.store.write_transaction() as conn:
            conn.execute(
                """
                INSERT INTO batch_depot_release (
                    batch_id, depot_id, depot_result, release_label, attempt_no,
                    epoch_id, segment_id, previous_epoch_id, previous_version, new_version,
                    failure_code, failure_detail, contaminates_shared,
                    contamination_evidence_json, basis_json, request_digest, updated_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(batch_id, depot_id) DO UPDATE SET
                    depot_result = excluded.depot_result,
                    release_label = excluded.release_label,
                    attempt_no = excluded.attempt_no,
                    epoch_id = excluded.epoch_id,
                    segment_id = excluded.segment_id,
                    previous_epoch_id = excluded.previous_epoch_id,
                    previous_version = excluded.previous_version,
                    new_version = excluded.new_version,
                    failure_code = excluded.failure_code,
                    failure_detail = excluded.failure_detail,
                    contaminates_shared = excluded.contaminates_shared,
                    contamination_evidence_json = excluded.contamination_evidence_json,
                    basis_json = excluded.basis_json,
                    request_digest = excluded.request_digest,
                    updated_ts = excluded.updated_ts
                """,
                (
                    batch_id,
                    outcome.depot_id,
                    outcome.release_state,
                    outcome.release_label,
                    outcome.attempt_no,
                    outcome.batch_epoch_id,
                    outcome.segment_id,
                    outcome.active_epoch_before,
                    outcome.version_before,
                    outcome.version_after,
                    outcome.failure_code,
                    outcome.failure_detail,
                    1 if outcome.contaminates_shared else 0,
                    json.dumps(list(outcome.contamination_evidence), ensure_ascii=False, sort_keys=True),
                    json.dumps(list(outcome.basis), ensure_ascii=False, sort_keys=True),
                    request_digest,
                    DeltaIngestService.now_utc_iso(),
                ),
            )

    def _persist_batch_row(
        self,
        result: BatchReleaseResult,
        ruling: Any,
        shared_digest: str | None,
    ) -> None:
        with self.store.write_transaction() as conn:
            conn.execute(
                """
                INSERT INTO batch_release (
                    batch_id, batch_name, policy, decision, batch_status,
                    contaminated_shared_data, decision_basis_json, shared_data_digest,
                    request_digest, attempt_count, created_ts, updated_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    batch_name = excluded.batch_name,
                    policy = excluded.policy,
                    decision = excluded.decision,
                    batch_status = excluded.batch_status,
                    contaminated_shared_data = excluded.contaminated_shared_data,
                    decision_basis_json = excluded.decision_basis_json,
                    shared_data_digest = excluded.shared_data_digest,
                    request_digest = excluded.request_digest,
                    attempt_count = excluded.attempt_count,
                    updated_ts = excluded.updated_ts
                """,
                (
                    result.batch_id,
                    result.batch_name,
                    result.policy,
                    result.decision,
                    result.batch_status,
                    1 if result.contaminated_shared_data else 0,
                    json.dumps(list(result.decision_basis), ensure_ascii=False, sort_keys=True),
                    canonical_sha256(shared_digest) if shared_digest is not None else None,
                    result.request_digest,
                    result.attempt_no,
                    result.released_ts,
                    result.released_ts,
                ),
            )

    def _outcome_from_persisted_row(
        self,
        batch_id: str,
        row: dict[str, Any],
        attempt_no: int,
        idempotent_replay: bool,
        included_in_request: bool,
        retry_action: str,
        basis: str,
    ) -> DepotReleaseOutcome:
        state = row["depot_result"]
        evidence = tuple(json.loads(row["contamination_evidence_json"] or "[]"))
        basis_lines = tuple(json.loads(row["basis_json"] or "[]"))
        if basis:
            basis_lines = (basis,) + basis_lines
        return DepotReleaseOutcome(
            depot_id=row["depot_id"],
            release_state=state,
            release_label=row["release_label"] or label_for_state(state),
            retry_action=retry_action,
            idempotent_replay=idempotent_replay,
            included_in_request=included_in_request,
            attempt_no=attempt_no,
            batch_epoch_id=row["epoch_id"] or "",
            active_epoch_before=row["previous_epoch_id"],
            active_epoch_after=row["epoch_id"] if state == STATE_RELEASED_NEW else row["previous_epoch_id"],
            version_before=row["previous_version"],
            version_after=row["new_version"] if state == STATE_RELEASED_NEW else row["previous_version"],
            segment_id=row["segment_id"],
            failure_code=row["failure_code"],
            failure_detail=row["failure_detail"],
            contaminates_shared=bool(row["contaminates_shared"]),
            contamination_evidence=evidence,
            basis=basis_lines,
            ingest_summary=None,
            activation=None,
        )

    @staticmethod
    def _depot_row_to_dict(row: dict[str, Any]) -> dict[str, Any]:
        return {
            "depot_id": row["depot_id"],
            "release_state": row["depot_result"],
            "release_label": row["release_label"],
            "attempt_no": int(row["attempt_no"]),
            "epoch_id": row["epoch_id"],
            "segment_id": row["segment_id"],
            "previous_epoch_id": row["previous_epoch_id"],
            "previous_version": row["previous_version"],
            "new_version": row["new_version"],
            "failure_code": row["failure_code"],
            "failure_detail": row["failure_detail"],
            "contaminates_shared": bool(row["contaminates_shared"]),
            "contamination_evidence": json.loads(row["contamination_evidence_json"] or "[]"),
            "basis": json.loads(row["basis_json"] or "[]"),
            "updated_ts": row["updated_ts"],
        }

    @staticmethod
    def _aggregate_batch_status(outcomes: list[DepotReleaseOutcome], decision: str) -> str:
        total = len(outcomes)
        released = sum(1 for item in outcomes if item.release_state == STATE_RELEASED_NEW)
        if total > 0 and released == total:
            return "RELEASED_ALL"
        if released == 0:
            return "ABORTED" if decision == DECISION_ABORT_BATCH else "PARTIAL_RELEASED"
        return "PARTIAL_RELEASED"
