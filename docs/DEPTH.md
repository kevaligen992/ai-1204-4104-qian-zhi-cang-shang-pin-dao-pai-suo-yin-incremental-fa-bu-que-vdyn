# fresh_index_ledger 模块架构与工程深度登记

- 项目名称：`fresh_index_ledger`（即时零售前置仓商品倒排索引增量构建、批次原子切换与缺货撤单回滚引擎）
- 领域：AI/ML - 搜索与推荐
- 交付形态：纯后端（Python 3.11 标准库 CLI + ThreadingHTTPServer HTTP API + SQLite WAL）
- 核心业务对象：前置仓 SKU 增量变更流与倒排段快照版本
- 核心业务产出：仓级可售倒排活跃世代与撤单回滚对账凭证

## 功能模块

| 模块 | 领域子包 | 职责摘要 | 核心源码 | 独立测试 |
| --- | --- | --- | --- | --- |
| M1 | `depot_delta_ingest` | 前置仓 SKU 增量流校验、半开生效窗口约束与未来时间泄漏隔离 | `src/fresh_index_ledger/depot_delta_ingest/window_validator.py` `src/fresh_index_ledger/depot_delta_ingest/service.py` `src/fresh_index_ledger/depot_delta_ingest/contracts.py` | `tests/test_depot_delta_ingest.py` |
| M2 | `inverted_segmenter` | 仓级多字段分词、无未来泄漏快照 IDF 计算与原子倒排段持久化 | `src/fresh_index_ledger/inverted_segmenter/bm25_segment_builder.py` `src/fresh_index_ledger/inverted_segmenter/service.py` `src/fresh_index_ledger/inverted_segmenter/contracts.py` | `tests/test_inverted_segmenter.py` |
| M3 | `epoch_activator` | SQLite WAL 仓级世代指针原子切换、区间冲突校验与乐观锁防旧写 | `src/fresh_index_ledger/epoch_activator/epoch_switch_guard.py` `src/fresh_index_ledger/epoch_activator/service.py` `src/fresh_index_ledger/epoch_activator/contracts.py` | `tests/test_epoch_activator.py` |
| M4 | `stockout_revoker` | 缺货与撤单近实时墓碑写入、有序序列去重及预约世代同步传播 | `src/fresh_index_ledger/stockout_revoker/tombstone_propagator.py` `src/fresh_index_ledger/stockout_revoker/service.py` `src/fresh_index_ledger/stockout_revoker/contracts.py` | `tests/test_stockout_revoker.py` |
| M5 | `shard_rollback` | 仓级世代原子回滚、历史段完整性校验与查询缓存指纹轮换失效 | `src/fresh_index_ledger/shard_rollback/epoch_reverter.py` `src/fresh_index_ledger/shard_rollback/service.py` `src/fresh_index_ledger/shard_rollback/contracts.py` | `tests/test_shard_rollback.py` |
| M6 | `posting_query_engine` | 多字段 BM25 与鲜度衰减融合排序、零命中降级与缓存指纹校验 | `src/fresh_index_ledger/posting_query_engine/bm25_freshness_ranker.py` `src/fresh_index_ledger/posting_query_engine/service.py` `src/fresh_index_ledger/posting_query_engine/contracts.py` | `tests/test_posting_query_engine.py` |
| M7 | `index_reconciler` | 活跃可售倒排与 WMS 物理库存对账、签名凭证落库及回滚审计台账 | `src/fresh_index_ledger/index_reconciler/ledger_auditor.py` `src/fresh_index_ledger/index_reconciler/service.py` `src/fresh_index_ledger/index_reconciler/contracts.py` | `tests/test_index_reconciler.py` |
| M8 | `batch_release` | 多仓批次发布入口：共用数据污染裁定（整批停发 vs 部分放行）、逐仓新批/旧版交付标注、跨仓价格口径一致性报告、`batch_id` 级重试幂等与失败仓补正准入 | `src/fresh_index_ledger/batch_release/arbitrator.py` `src/fresh_index_ledger/batch_release/service.py` `src/fresh_index_ledger/batch_release/contracts.py` `src/fresh_index_ledger/batch_release/results.py` `src/fresh_index_ledger/batch_release/demo.py` | `tests/test_batch_release.py` |

## 深度登记表（TRAP）

| 陷阱编号 | 业务与算法风险场景 | 处理位置 | 验证测试 |
| --- | --- | --- | --- |
| TRAP-23 | 半开生效区间 `[start, end)` 边界精确校验：拒绝 `end <= start`，命中 `t == start`、剔除 `t == end` | `src/fresh_index_ledger/depot_delta_ingest/window_validator.py:22` | `tests/test_depot_delta_ingest.py::TestDepotDeltaIngest::test_half_open_window_boundary_semantics` `tests/test_depot_delta_ingest.py::TestDepotDeltaIngest::test_reject_zero_length_or_inverted_window` |
| TRAP-25 | 同仓活跃/预约世代有效时间区间重叠检测，防止相邻批次错位或双世代并存冲突 | `src/fresh_index_ledger/epoch_activator/epoch_switch_guard.py:54` | `tests/test_epoch_activator.py::TestEpochActivator::test_rejects_overlapping_effective_window` `tests/test_epoch_activator.py::TestEpochActivator::test_scheduled_epoch_overlap_detection_and_promotion` |
| TRAP-26 | 世代切换乐观并发锁（`BEGIN IMMEDIATE` + `expected_version` CAS），拦截并发旧版本回写覆盖 | `src/fresh_index_ledger/epoch_activator/epoch_switch_guard.py:123` | `tests/test_epoch_activator.py::TestEpochActivator::test_rejects_stale_expected_version_commit` |
| TRAP-42 | 未来时间戳与未来促销价泄漏隔离，禁止晚于 `snapshot_cutoff_ts` 的文档污染当前快照 IDF 与倒排表 | `src/fresh_index_ledger/depot_delta_ingest/window_validator.py:49` `src/fresh_index_ledger/inverted_segmenter/bm25_segment_builder.py:71` | `tests/test_depot_delta_ingest.py::TestDepotDeltaIngest::test_future_event_and_price_leakage_quarantined` `tests/test_inverted_segmenter.py::TestInvertedSegmenter::test_blocks_future_dated_delta_from_contaminating_idf` |
| TRAP-43 | 空查询、无命中词条或全量缺货撤单后的零相关查询兜底，杜绝除零与 NaN 并返回明确原因与可售候选 | `src/fresh_index_ledger/posting_query_engine/bm25_freshness_ranker.py:136` | `tests/test_posting_query_engine.py::TestPostingQueryEngine::test_zero_hit_query_returns_calibrated_empty_response_and_fallbacks` `tests/test_posting_query_engine.py::TestPostingQueryEngine::test_all_matching_skus_revoked_reports_revoked_empty_reason` |
| TRAP-50 | 多字段 BM25 饱和归一化 + 货架鲜度衰减 + 倒数排名融合（RRF），避免未校准量纲碾压与非确定性并列 | `src/fresh_index_ledger/posting_query_engine/bm25_freshness_ranker.py:167` | `tests/test_posting_query_engine.py::TestPostingQueryEngine::test_bm25_and_freshness_rank_fusion_calibrated_and_prefers_fresher_sku` |
| TRAP-54 | 世代原子回滚及缺货撤单时强制清空查询缓存表、单调递增 `cache_generation` 并轮换仓指纹，防止旧世代脏缓存继续命中 | `src/fresh_index_ledger/shard_rollback/epoch_reverter.py:229` | `tests/test_shard_rollback.py::TestShardRollback::test_rollback_invalidates_cached_queries_and_rotates_fingerprint` `tests/test_shard_rollback.py::TestShardRollback::test_manual_cache_purge_rotates_generation_and_records_journal` |
| TRAP-57 | 多仓批次部分失败的口径分裂陷阱：仓级失败不得误伤其他仓旧版保留权，命中整批共用调价/主数据的失败必须裁定整批停发并写明依据；同 `batch_id` 重试对已成功仓幂等跳过（不再次 CAS 切换、不递增版本），失败仓只有补正后才进入新批；失败仓指针与段目录按仓隔离，不被成功仓索引覆盖 | `src/fresh_index_ledger/batch_release/arbitrator.py`（污染分类与裁定矩阵） `src/fresh_index_ledger/batch_release/service.py`（两阶段执行、`batch_depot_release` 幂等台账与价格口径报告） | `tests/test_batch_release.py::TestBatchArbitrationAndDelivery::test_shared_contamination_aborts_whole_batch_with_basis` `tests/test_batch_release.py::TestBatchArbitrationAndDelivery::test_depot_local_failure_partial_release_keeps_failed_depot_old` `tests/test_batch_release.py::TestBatchArbitrationAndDelivery::test_unchanged_invalid_retry_keeps_failed_depot_blocked` `tests/test_batch_release.py::TestBatchArbitrationAndDelivery::test_corrected_retry_switches_only_failed_depot_and_unifies_caliber` |

## 模块依赖图（严格 DAG）

```text
core.epoch_db
  ├── M1 depot_delta_ingest
  ├── M2 inverted_segmenter        -> M1.contracts
  ├── M3 epoch_activator           -> (catalog / WAL via core.epoch_db)
  ├── M4 stockout_revoker          -> (WAL via core.epoch_db)
  ├── M5 shard_rollback            -> (WAL via core.epoch_db)
  ├── M6 posting_query_engine      -> M2.service, M3.service, M4.service
  ├── M7 index_reconciler          -> M2.service, M3.service, M4.service, M5.service
  └── M8 batch_release             -> M1.service, M2.service, M3.service (+ batch ledger tables in core schema)
       └── HTTP /api/batch-publish + CLI batch-publish / batch-demo (api.py, cli.py)
```
