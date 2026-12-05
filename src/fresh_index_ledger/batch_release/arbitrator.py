"""Contamination-aware arbitration for multi-depot batch releases.

The adjudicator answers the core business question of the batch release entry:

* a depot-local data failure (bad window / future leak / schema issue on a
  depot-private SKU) does not pollute the batch-shared caliber, so the batch
  may proceed as a partial release and the failed depot keeps its old epoch;
* a failure that touches a batch-shared record (the uniform price / catalog
  caliber shared by every depot) means releasing the healthy depots would split
  one batch price into two sellable standards; the ruling is therefore
  ``ABORT_BATCH`` and every depot retains its previous version.

Every ruling carries human-readable evidence so the delivered release result
can state *why* the system decided the way it did.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence

from fresh_index_ledger.core.epoch_db import format_iso_utc, parse_iso_utc
from fresh_index_ledger.depot_delta_ingest.contracts import QuarantinedRecord
from fresh_index_ledger.epoch_activator.epoch_switch_guard import validate_epoch_interval

from .contracts import (
    ACTION_BLOCKED_ABORT,
    ACTION_KEPT_OLD,
    ACTION_RELEASED,
    DECISION_ABORT_BATCH,
    DECISION_PARTIAL_RELEASE,
    DECISION_RELEASE_ALL,
    DECISION_LABELS_ZH,
    GATE_ANY_REJECTED,
    GATE_HARD_ERRORS_ONLY,
    VALID_GATES,
    VALID_POLICIES,
    BatchRequestError,
    BatchReleaseRequest,
    DepotEvaluation,
    DepotSubmission,
    FailureVerdict,
    POLICY_ALL_OR_NOTHING,
    POLICY_ARBITRATE,
    POLICY_PARTIAL,
    RejectedRecordInfo,
    SharedBlock,
    SharedScope,
)


@dataclass(frozen=True)
class ArbitrationRuling:
    """The system's ruling for one batch attempt plus its written basis."""

    decision: str
    policy: str
    contaminated_shared_data: bool
    basis: tuple[str, ...]
    findings: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    allowed_depot_ids: frozenset[str] = frozenset()
    blocked_depot_ids: frozenset[str] = frozenset()

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision": self.decision,
            "decision_label": DECISION_LABELS_ZH[self.decision],
            "policy": self.policy,
            "contaminated_shared_data": self.contaminated_shared_data,
            "basis": list(self.basis),
            "findings": list(self.findings),
            "allowed_depot_ids": sorted(self.allowed_depot_ids),
            "blocked_depot_ids": sorted(self.blocked_depot_ids),
        }


# ---------------------------------------------------------------------------
# Envelope normalization
# ---------------------------------------------------------------------------


def _as_str_set(raw: Any) -> frozenset[str]:
    if raw is None:
        return frozenset()
    if isinstance(raw, str):
        return frozenset({raw.strip()}) if raw.strip() else frozenset()
    if isinstance(raw, (list, tuple, set)):
        return frozenset(str(item).strip() for item in raw if str(item).strip())
    return frozenset()


def build_shared_scope(raw: Any) -> SharedScope:
    """Normalize the optional ``shared_data`` / ``shared_scope`` declaration."""
    if not isinstance(raw, dict):
        return SharedScope(caliber_id=None, kind="shared_data", shared_event_ids=frozenset(), shared_sku_ids=frozenset())

    scope_event_ids: set[str] = set(_as_str_set(raw.get("shared_event_ids")))
    scope_sku_ids: set[str] = set(_as_str_set(raw.get("shared_sku_ids")))
    blocks: list[SharedBlock] = []

    for idx, block_raw in enumerate(raw.get("blocks") or ()):
        if not isinstance(block_raw, dict):
            continue
        records = tuple(r for r in (block_raw.get("records") or ()) if isinstance(r, dict))
        block_event_ids: set[str] = set(_as_str_set(block_raw.get("shared_event_ids")))
        block_sku_ids: set[str] = set(
            _as_str_set(block_raw.get("scope_sku_ids", block_raw.get("shared_sku_ids")))
        )
        for record in records:
            if record.get("event_id"):
                block_event_ids.add(str(record["event_id"]).strip())
            if record.get("sku_id"):
                block_sku_ids.add(str(record["sku_id"]).strip())

        applies_raw = block_raw.get("applies_to_depots")
        if isinstance(applies_raw, str):
            applies = frozenset({"*"}) if applies_raw.strip() == "*" else _as_str_set(applies_raw)
        elif isinstance(applies_raw, (list, tuple, set)):
            applies = _as_str_set(applies_raw)
        else:
            applies = None

        block_id = str(block_raw.get("block_id") or f"shared-block-{idx + 1}").strip()
        kind = str(block_raw.get("kind") or "shared_data").strip()
        blocks.append(
            SharedBlock(
                block_id=block_id,
                kind=kind,
                records=records,
                scope_sku_ids=frozenset(block_sku_ids),
                shared_event_ids=frozenset(block_event_ids),
                applies_to_depots=applies,
            )
        )
        scope_event_ids |= block_event_ids
        scope_sku_ids |= block_sku_ids

    caliber_id = raw.get("caliber_id") or raw.get("caliber_version") or raw.get("price_caliber_id")
    kind = str(raw.get("kind") or ("uniform_price_adjustment" if scope_sku_ids else "shared_data")).strip()
    return SharedScope(
        caliber_id=str(caliber_id) if caliber_id else None,
        kind=kind,
        shared_event_ids=frozenset(scope_event_ids),
        shared_sku_ids=frozenset(scope_sku_ids),
        blocks=tuple(blocks),
    )


def parse_batch_request(payload: Any) -> BatchReleaseRequest:
    """Validate and normalize a multi-depot batch release JSON envelope."""
    if not isinstance(payload, dict):
        raise BatchRequestError("batch release payload must be a JSON object")

    batch_id = str(payload.get("batch_id") or "").strip()
    if not batch_id:
        raise BatchRequestError("batch_id is required for a batch release")

    cutoff_raw = str(payload.get("snapshot_cutoff_ts") or "").strip()
    if not cutoff_raw:
        raise BatchRequestError("snapshot_cutoff_ts is required at batch level")
    try:
        cutoff = format_iso_utc(parse_iso_utc(cutoff_raw))
    except ValueError as exc:
        raise BatchRequestError(f"invalid snapshot_cutoff_ts: {exc}") from exc

    window_obj = payload.get("epoch_window") if isinstance(payload.get("epoch_window"), dict) else {}
    window_start_raw = str(window_obj.get("start_ts", payload.get("window_start_ts", "")) or "").strip()
    window_end_raw = str(window_obj.get("end_ts", payload.get("window_end_ts", "")) or "").strip()
    if not window_start_raw or not window_end_raw:
        raise BatchRequestError("batch-level epoch_window.start_ts and epoch_window.end_ts are required")
    window_start, window_end = validate_epoch_interval(window_start_raw, window_end_raw)

    policy = str(payload.get("policy") or POLICY_ARBITRATE).strip()
    if policy not in VALID_POLICIES:
        raise BatchRequestError(f"unsupported policy {policy!r}; expected one of {sorted(VALID_POLICIES)}")

    gate = str(payload.get("validation_gate") or GATE_ANY_REJECTED).strip()
    if gate not in VALID_GATES:
        raise BatchRequestError(f"unsupported validation_gate {gate!r}; expected one of {sorted(VALID_GATES)}")

    strict_leak_abort = bool(payload.get("strict_leak_abort", False))

    shared_raw = payload.get("shared_data")
    if shared_raw is None and isinstance(payload.get("shared_scope"), dict):
        shared_raw = payload["shared_scope"]
    if shared_raw is None and isinstance(payload.get("shared"), dict):
        shared_raw = payload["shared"]
    if shared_raw is None:
        shared_raw = {
            key: payload[key]
            for key in ("caliber_id", "caliber_version", "kind", "shared_event_ids", "shared_sku_ids")
            if key in payload
        }
    shared_scope = build_shared_scope(shared_raw)

    raw_depots = payload.get("depots")
    if not isinstance(raw_depots, list):
        for alias in ("warehouses", "depot_batches", "items"):
            if isinstance(payload.get(alias), list):
                raw_depots = payload[alias]
                break
    if not isinstance(raw_depots, list) or not raw_depots:
        raise BatchRequestError("depots must be a non-empty list of per-depot submissions")

    submissions: list[DepotSubmission] = []
    seen_depots: set[str] = set()
    for idx, raw_depot in enumerate(raw_depots):
        if not isinstance(raw_depot, dict):
            raise BatchRequestError(f"depots[{idx}] must be a JSON object")
        depot_id = str(raw_depot.get("depot_id") or "").strip()
        if not depot_id:
            raise BatchRequestError(f"depots[{idx}].depot_id is required")
        if depot_id in seen_depots:
            raise BatchRequestError(f"duplicate depot_id {depot_id!r} inside batch {batch_id!r}")
        seen_depots.add(depot_id)

        epoch_id = str(raw_depot.get("epoch_id") or "").strip()
        if not epoch_id:
            raise BatchRequestError(f"depots[{idx}] ({depot_id}) epoch_id is required")

        depot_window = raw_depot.get("epoch_window") if isinstance(raw_depot.get("epoch_window"), dict) else {}
        d_start_raw = str(
            depot_window.get("start_ts", raw_depot.get("window_start_ts", window_start)) or ""
        ).strip()
        d_end_raw = str(depot_window.get("end_ts", raw_depot.get("window_end_ts", window_end)) or "").strip()
        d_start, d_end = validate_epoch_interval(d_start_raw, d_end_raw)

        depot_cutoff_raw = raw_depot.get("snapshot_cutoff_ts")
        if depot_cutoff_raw:
            depot_cutoff = format_iso_utc(parse_iso_utc(str(depot_cutoff_raw)))
        else:
            depot_cutoff = cutoff

        events = raw_depot.get("events")
        if not isinstance(events, list):
            raise BatchRequestError(f"depot {depot_id!r} events must be a list")

        expected_raw = raw_depot.get("expected_version")
        expected_version: int | None
        if expected_raw is None or expected_raw == "":
            expected_version = None
        else:
            try:
                expected_version = int(expected_raw)
            except (TypeError, ValueError) as exc:
                raise BatchRequestError(
                    f"depot {depot_id!r} expected_version must be an integer; got {expected_raw!r}"
                ) from exc
            if expected_version < 0:
                raise BatchRequestError(f"depot {depot_id!r} expected_version cannot be negative")

        include_raw = raw_depot.get("include_shared_blocks")
        if isinstance(include_raw, str):
            include_blocks = frozenset({"*"}) if include_raw.strip() == "*" else _as_str_set(include_raw)
        elif isinstance(include_raw, (list, tuple, set)):
            include_blocks = _as_str_set(include_raw)
        else:
            include_blocks = None

        parent_segment_id = raw_depot.get("parent_segment_id")
        submissions.append(
            DepotSubmission(
                depot_id=depot_id,
                epoch_id=epoch_id,
                snapshot_cutoff_ts=depot_cutoff,
                window_start_ts=d_start,
                window_end_ts=d_end,
                expected_version=expected_version,
                events=tuple(event for event in events if isinstance(event, dict)),
                parent_segment_id=str(parent_segment_id) if parent_segment_id else None,
                include_shared_blocks=include_blocks,
                raw=raw_depot,
            )
        )

    batch_name = str(payload.get("batch_name") or f"批次 {batch_id}").strip()
    return BatchReleaseRequest(
        batch_id=batch_id,
        batch_name=batch_name,
        snapshot_cutoff_ts=cutoff,
        window_start_ts=window_start,
        window_end_ts=window_end,
        policy=policy,
        validation_gate=gate,
        strict_leak_abort=strict_leak_abort,
        shared_scope=shared_scope,
        depots=tuple(submissions),
        raw=payload,
    )


# ---------------------------------------------------------------------------
# Contamination classification
# ---------------------------------------------------------------------------


def match_shared_scope(event_id: str | None, sku_id: str | None, scope: SharedScope) -> str | None:
    """Return the shared-scope reference that a record belongs to, or None."""
    if event_id and event_id in scope.shared_event_ids:
        return f"shared_event:{event_id}"
    if sku_id and sku_id in scope.shared_sku_ids:
        return f"shared_sku:{sku_id}"
    return None


def classify_rejections(
    depot_id: str,
    quarantined: Sequence[QuarantinedRecord],
    scope: SharedScope,
) -> FailureVerdict:
    """Classify a depot's rejected records as depot-local or shared contamination."""
    infos: list[RejectedRecordInfo] = []
    evidence: list[str] = []
    contaminated = False

    for record in quarantined:
        shared_ref = match_shared_scope(record.event_id, record.sku_id, scope)
        infos.append(
            RejectedRecordInfo(
                event_id=record.event_id,
                sku_id=record.sku_id,
                reason_code=record.reason_code,
                detail=record.detail,
                shared_ref=shared_ref,
            )
        )
        if shared_ref is not None:
            contaminated = True
            evidence.append(
                f"仓 {depot_id} 未通过校验的记录 event={record.event_id} sku={record.sku_id} "
                f"（{record.reason_code}）命中整批共用数据口径 {shared_ref}：{record.detail}"
            )

    if contaminated:
        message = (
            f"仓 {depot_id} 的校验失败污染整批共用数据（{len(evidence)} 条共用口径记录异常）；"
            "仅放行成功仓会把同批调价拆成两套价格口径"
        )
        return FailureVerdict(
            code="SHARED_BATCH_DATA_CONTAMINATED",
            message=message,
            rejected=tuple(infos),
            contaminates_shared=True,
            evidence=tuple(evidence),
        )

    reason_codes = sorted({item.reason_code for item in infos})
    message = (
        f"仓 {depot_id} 有 {len(infos)} 条记录未通过校验（{', '.join(reason_codes) or 'validation'}）；"
        "失败范围限于本仓私有数据，不涉及整批共用口径"
    )
    evidence.append(
        f"仓 {depot_id} 的 {len(infos)} 条异常记录均不在批次共用事件/共用 SKU 清单内，"
        f"原因码={reason_codes}，判定为仓级局部失败"
    )
    return FailureVerdict(
        code="DEPOT_VALIDATION_REJECTED",
        message=message,
        rejected=tuple(infos),
        contaminates_shared=False,
        evidence=tuple(evidence),
    )


def classify_execution_error(depot_id: str, exc: BaseException) -> FailureVerdict:
    """Classify a phase-3 segment/activation failure (always depot-local)."""
    name = type(exc).__name__
    code_map = {
        "StaleEpochCommitError": "STALE_EXPECTED_VERSION",
        "EpochWindowConflictError": "EPOCH_WINDOW_CONFLICT",
        "SegmentIntegrityError": "SEGMENT_INTEGRITY",
        "WindowBoundaryError": "EPOCH_WINDOW_CONFLICT",
        "FutureLeakageError": "DEPOT_VALIDATION_REJECTED",
    }
    code = code_map.get(name, "BATCH_DEPOT_PUBLISH_FAILED")
    return FailureVerdict(
        code=code,
        message=f"仓 {depot_id} 新批切换失败：{name}: {exc}",
        contaminates_shared=False,
        evidence=(f"仓 {depot_id} 在构建段或原子切换世代时抛出 {name}：{exc}；"
                  "该错误属于本仓世代/版本状态，不污染其他仓或整批共用数据"),
    )


# ---------------------------------------------------------------------------
# Adjudication
# ---------------------------------------------------------------------------


def arbitrate(
    evaluations: Sequence[DepotEvaluation],
    scope: SharedScope,
    policy: str = POLICY_ARBITRATE,
) -> ArbitrationRuling:
    """Rule the batch action from per-depot validation verdicts and policy."""
    failed = [ev for ev in evaluations if not ev.valid and ev.verdict is not None]
    contaminated_failures = [ev for ev in failed if ev.verdict.contaminates_shared]

    findings: list[dict[str, Any]] = []
    for ev in evaluations:
        if ev.verdict is not None:
            findings.append(
                {
                    "depot_id": ev.submission.depot_id,
                    "valid": False,
                    **ev.verdict.to_dict(),
                }
            )
        else:
            findings.append(
                {
                    "depot_id": ev.submission.depot_id,
                    "valid": True,
                    "accepted_count": len(ev.ingest_report.accepted_events) if ev.ingest_report else 0,
                }
            )

    evaluated_ids = {ev.submission.depot_id for ev in evaluations}
    valid_ids = frozenset(ev.submission.depot_id for ev in evaluations if ev.valid)
    failed_ids = frozenset(ev.submission.depot_id for ev in failed)
    contaminated_ids = frozenset(ev.submission.depot_id for ev in contaminated_failures)

    basis: list[str] = []

    if policy == POLICY_ALL_OR_NOTHING:
        if failed:
            basis.append(
                f"批次策略为 all_or_nothing（整批停发）：{len(failed)} 个仓未通过校验 "
                f"{sorted(failed_ids)}，按策略所有仓均不切换"
            )
            if contaminated_failures:
                basis.append(
                    "同时检测到共用数据污染证据："
                    + "；".join(
                        evidence
                        for ev in contaminated_failures
                        for evidence in ev.verdict.evidence  # type: ignore[union-attr]
                    )
                )
            return ArbitrationRuling(
                decision=DECISION_ABORT_BATCH,
                policy=policy,
                contaminated_shared_data=bool(contaminated_failures),
                basis=tuple(basis),
                findings=tuple(findings),
                allowed_depot_ids=frozenset(),
                blocked_depot_ids=evaluated_ids,
            )
        basis.append(f"批次策略 all_or_nothing：全部 {len(evaluations)} 个受审仓校验通过，允许整批上线")
        return ArbitrationRuling(
            decision=DECISION_RELEASE_ALL,
            policy=policy,
            contaminated_shared_data=False,
            basis=tuple(basis),
            findings=tuple(findings),
            allowed_depot_ids=valid_ids,
            blocked_depot_ids=frozenset(),
        )

    if policy == POLICY_PARTIAL:
        if failed:
            basis.append(
                f"批次策略为 partial（只放行成功仓）：{sorted(valid_ids)} 校验通过可上线；"
                f"{sorted(failed_ids)} 失败仓保留旧版"
            )
            if contaminated_failures:
                basis.append(
                    "警告：失败命中整批共用口径，partial 策略下仍会形成跨仓两套价格；"
                    "发布结果已标出口径分裂，失败仓补正后必须重试收敛"
                )
            return ArbitrationRuling(
                decision=DECISION_PARTIAL_RELEASE,
                policy=policy,
                contaminated_shared_data=bool(contaminated_failures),
                basis=tuple(basis),
                findings=tuple(findings),
                allowed_depot_ids=valid_ids,
                blocked_depot_ids=failed_ids,
            )
        basis.append(f"partial 策略：全部 {len(evaluations)} 个受审仓校验通过，全部上线")
        return ArbitrationRuling(
            decision=DECISION_RELEASE_ALL,
            policy=policy,
            contaminated_shared_data=False,
            basis=tuple(basis),
            findings=tuple(findings),
            allowed_depot_ids=valid_ids,
            blocked_depot_ids=frozenset(),
        )

    # Default contamination-aware adjudication.
    if contaminated_failures:
        basis.append(
            "系统裁定 ABORT_BATCH：失败仓的异常记录命中整批共用数据口径 "
            f"（共用事件 {sorted(scope.shared_event_ids) or '—'} / 共用 SKU {sorted(scope.shared_sku_ids) or '—'}），"
            "失败已污染整批共用数据"
        )
        for ev in contaminated_failures:
            for line in ev.verdict.evidence:  # type: ignore[union-attr]
                basis.append(f"依据·{line}")
        basis.append(
            "若仅放行成功仓，同一批统一调价会在成功仓生效新价、在失败仓继续售卖旧价，"
            "形成两套口径；故本批所有仓一律不切换，全部保留旧版可售结果，待共用数据补正后同批重试"
        )
        return ArbitrationRuling(
            decision=DECISION_ABORT_BATCH,
            policy=POLICY_ARBITRATE,
            contaminated_shared_data=True,
            basis=tuple(basis),
            findings=tuple(findings),
            allowed_depot_ids=frozenset(),
            blocked_depot_ids=evaluated_ids,
        )

    if failed:
        basis.append(
            f"系统裁定 PARTIAL_RELEASE：{sorted(failed_ids)} 的失败仅命中本仓私有数据，"
            "未命中批次共用事件/共用 SKU 清单，未污染整批共用数据"
        )
        for ev in failed:
            for line in ev.verdict.evidence:  # type: ignore[union-attr]
                basis.append(f"依据·{line}")
        basis.append(
            f"{sorted(valid_ids)} 校验通过的仓按新批切换；{sorted(failed_ids)} 保留旧版可售结果且其索引不被其他仓覆盖；"
            "跨仓同批调价的口径差异在 price_caliber 中标注，失败仓补正后用同一 batch_id 重试即可收敛"
        )
        return ArbitrationRuling(
            decision=DECISION_PARTIAL_RELEASE,
            policy=POLICY_ARBITRATE,
            contaminated_shared_data=False,
            basis=tuple(basis),
            findings=tuple(findings),
            allowed_depot_ids=valid_ids,
            blocked_depot_ids=failed_ids,
        )

    basis.append(
        f"系统裁定 RELEASE_ALL：{len(evaluations)} 个受审仓全部通过校验，"
        "未发现共用数据污染，整批多仓增量正常上线"
    )
    if scope.is_empty:
        basis.append("批次未声明共用数据口径，各仓增量相互独立")
    else:
        basis.append(
            f"共用口径 {scope.caliber_id or '未命名'}（共用 SKU {sorted(scope.shared_sku_ids)}）"
            "随各仓新批段一致投影"
        )
    return ArbitrationRuling(
        decision=DECISION_RELEASE_ALL,
        policy=POLICY_ARBITRATE,
        contaminated_shared_data=False,
        basis=tuple(basis),
        findings=tuple(findings),
        allowed_depot_ids=valid_ids,
        blocked_depot_ids=frozenset(),
    )


__all__ = [
    "ArbitrationRuling",
    "arbitrate",
    "build_shared_scope",
    "classify_rejections",
    "classify_execution_error",
    "match_shared_scope",
    "parse_batch_request",
    "ACTION_BLOCKED_ABORT",
    "ACTION_KEPT_OLD",
    "ACTION_RELEASED",
]
