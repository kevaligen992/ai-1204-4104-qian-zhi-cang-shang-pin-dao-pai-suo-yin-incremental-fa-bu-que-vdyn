# fresh_index_ledger 契约与接口规范（SPEC）

## 1. 系统边界与存储架构

`fresh_index_ledger` 使用 Python 3.11 纯标准库运行，所有状态由两部分持久化载体承载：

1. **不可变倒排段快照文件（JSON）**：按 `SEGMENT_STORE_DIR/<depot_id>/<segment_id>.json` 落盘，写入时通过临时文件 + `fsync` + `os.replace` 保证原子性，并在 `segment_catalog` 表记录 SHA-256 摘要，读取与回滚前均执行摘要验签。
2. **SQLite WAL 账本数据库**：启用 `PRAGMA journal_mode=WAL` 与 `BEGIN IMMEDIATE` 写事务，维护 11 张核心状态表：
   - `delta_quarantine`：记录被时间窗口与未来泄漏守卫拦截的异常 SKU 增量事件。
   - `segment_catalog`：注册每个不可变倒排段的文档数、词项数、路径与 SHA-256 摘要。
   - `depot_epochs`：每前置仓一行，保存当前 `active_epoch_id`、`active_segment_id`、`version`、`tombstone_version`、`cache_generation` 与 `fingerprint`。
   - `epoch_history`：保存全量 `active` / `scheduled` / `superseded` / `rolled_back` 世代窗口及前置世代指针。
   - `sku_tombstones`：按 `(depot_id, epoch_id, sku_id)` 保存缺货/撤单墓碑与单调序列号 `sequence_no`。
   - `rollback_journal`：记录每次回滚的源世代、目标世代、新旧指纹与失效缓存条数。
   - `query_cache_registry`：按 `(depot_id, cache_key)` 存储查询缓存，命中时严格校验 `epoch_id`、`tombstone_version`、`cache_generation` 与 `fingerprint`。
   - `reconciliation_receipts`：存储带 SHA-256 签名的仓级库存对账凭证。
   - `batch_release`：每个 `batch_id` 一行，保存裁定决策（`RELEASE_ALL` / `PARTIAL_RELEASE` / `ABORT_BATCH`）、批次状态、共用数据污染标志、裁定依据 JSON、请求摘要与尝试次数。
   - `batch_depot_release`：按 `(batch_id, depot_id)` 保存每仓交付结果 `RELEASED_NEW_BATCH`（已上线新批）或 `KEPT_OLD_VERSION`（保留旧版可售结果）、前后世代/版本、失败码、污染证据与逐仓依据，是同批重试幂等的判定依据。
   - `batch_release_journal`：追加式批次操作审计流（`RELEASED` / `KEPT_OLD` / `BLOCKED_BY_BATCH_ABORT` / `IDEMPOTENT_SKIP`）。

## 2. 核心算法与不变式

- **半开有效窗口 `[start, end)`**：`start < end` 为合法区间，判断查询时间 `t` 有效采用 `start <= t < end`。两个相邻世代 `[08:00, 12:00)` 与 `[12:00, 16:00)` 边界相接但不重叠。
- **无未来泄漏快照 IDF**：构建倒排段时只统计 `event_ts <= snapshot_cutoff_ts` 且 `price_effective_ts <= snapshot_cutoff_ts` 的文档，计算 `IDF(t) = ln(1 + (N - df + 0.5) / (df + 0.5))`。
- **多字段 BM25 + 鲜度融合排序**：
  - 分词同时覆盖小写 ASCII/数字货号与中文单字/双字切片；
  - 字段权重默认 `title=2.4, category=1.35, tags=1.6, sku_code=3.0`；
  - BM25 通过饱和函数 `s / (s + 2.5)` 映射至 `[0, 1)`，与基于更新时间半衰期及剩余保质期的鲜度分 `[0, 1]`、归一化 RRF 分加权融合，排序键固定为 `(-final_score, -normalized_bm25, -freshness_score, sku_id)`。
- **缺货撤单传播**：当剩余库存 `remaining_qty <= safety_stock_floor` 或原因为强撤原因（`stockout` / `order_cancel_shortage` / `cold_chain_break` / `quality_recall`）时写入墓碑并同步至预约世代，实时递增 `tombstone_version` 与 `cache_generation`。
- **回滚与缓存失效**：回滚校验目标段 SHA-256 完整性后原子切回旧世代，可选保留活跃缺货墓碑，清空该仓 `query_cache_registry` 并递增 `cache_generation` 与轮换指纹。

## 2.1 多仓批次发布、共用数据污染裁定与重试幂等（M8）

批次入口 `batch_release.BatchReleaseService.release_batch` 接收一个 `batch_id` 信封：批次级 `snapshot_cutoff_ts` / `epoch_window` / `policy` / `validation_gate`、可选 `shared_scope`（`shared_event_ids`、`shared_sku_ids` 与规范 `shared_data.blocks` 共用数据块，例如三仓统一调价）以及 `depots[]` 仓级提交（结构与 `/api/publish` 单仓载荷一致，可覆盖窗口与 `expected_version`）。

- **两阶段执行**：阶段一仅做校验（复用 M1 半开窗口与未来泄漏守卫，异常写入 `delta_quarantine`），产出每仓 `DepotEvaluation`；阶段二先由仲裁器裁定，再只对允许切换的仓执行 M2 建段 + M3 原子切世代。校验失败的仓不会建段或切换指针。
- **污染裁定矩阵**（`policy=arbitrate` 默认）：
  - 失败记录的 `event_id` 命中 `shared_scope.shared_event_ids`，或 `sku_id` 命中 `shared_sku_ids`，或异常来自投影的 `shared_data.blocks` → 判定 `SHARED_BATCH_DATA_CONTAMINATED`，裁定 `ABORT_BATCH`：全部仓不切换，避免成功仓生效新价、失败仓继续旧价的两套口径；裁定依据逐条写入 `decision_basis` 与 `batch_release`。
  - 失败仅命中仓级私有记录 → 裁定 `PARTIAL_RELEASE`：通过仓上线新批，失败仓保持 `KEPT_OLD_VERSION`（其 `depot_epochs` 指针、旧段文件与摘要完全不动；段按 `SEGMENT_STORE_DIR/<depot_id>/` 物理隔离，成功仓索引不可能覆盖失败仓），结果通过 `price_caliber` 显式报出共用调价 SKU 的跨仓 `UNIFIED_NEW_BATCH` / `SPLIT_DIVERGENCE` / `ALL_DEPOTS_RETAIN_OLD` 口径状态。
  - 全部受审仓通过 → `RELEASE_ALL`。
  - 另有显式策略 `all_or_nothing`（任意仓失败即整批停发）与 `partial`（始终只放行成功仓，污染仍上报口径分裂警告）。
- **交付标注**：结果顶层 `decision` / `decision_label`（中文）、`batch_status` 与每仓 `release_state`（`RELEASED_NEW_BATCH` / `KEPT_OLD_VERSION`）、`release_label`（“已上线新批” / “保留旧版可售结果”）、前后世代与版本、失败码、污染证据与逐仓 `basis`；`depots` 与 `depot_results` 为同一列表的兼容别名。
- **同批重试幂等**：`batch_depot_release` 以 `(batch_id, depot_id)` 记录终态。重试时已 `RELEASED_NEW_BATCH` 的仓直接返回 `IDEMPOTENT_SKIP` 回放凭证，**不再调用世代切换**（版本、`cache_generation`、`epoch_history` 均不变）；仍为 `KEPT_OLD_VERSION` 的仓按新提交重新校验，同一无效载荷再次失败则继续保留旧版，只有补正后校验通过才进入新批。每次处理向 `batch_release_journal` 追加审计行，`batch_release.attempt_count` 单调递增。

## 3. HTTP API 契约

默认由 `python3 -m fresh_index_ledger.api --host 0.0.0.0 --port 8000` 提供服务，容器映射 `${PORT:-18204}:8000`：

| Method | Path | 说明 | 错误状态码 |
| --- | --- | --- | --- |
| `GET` | `/healthz` | 存活与 SQLite WAL 模式检查 | `200` |
| `GET` | `/routes` | 列出所有可用接口元信息 | `200` |
| `POST` | `/api/publish` | 增量校验 -> 构建段 -> 原子切换世代（单仓） | `400` / `409` / `422` |
| `POST` | `/api/batch-publish` | 多仓批次发布：共用数据污染裁定 -> 分仓上线/保留旧版 -> 幂等重试（别名 `/api/batch-release`、`/api/batch/publish`、`/api/batches/publish`） | `400` / `409` / `422` |
| `GET` | `/api/batch-release?batch_id=...` | 查询批次裁定、逐仓结果与审计流水 | `400` / `404` |
| `POST` | `/api/revoke` | 写入缺货/撤单墓碑并轮换指纹 | `400` / `422` |
| `POST` | `/api/rollback` | 回滚前置仓世代并使旧缓存失效 | `409` / `422` |
| `POST` | `/api/search` | 执行多字段 BM25 + 鲜度融合检索 | `400` / `422` |
| `POST` | `/api/reconcile` | 对比活跃索引与 WMS 物理库存并签发对账凭证 | `400` / `422` |

> 批次接口对单仓切换异常做仓级隔离：某仓建段/切换失败只记录该仓 `KEPT_OLD_VERSION`，不会让已成功仓回滚；请求信封本身非法（缺 `batch_id`、仓列表为空、重复仓、非法策略/窗口）返回 `400 BatchRequestError`。

## 4. CLI 子命令契约

通过 `PYTHONPATH=src python3 -m fresh_index_ledger.cli <subcommand>` 调用：

- `demo`：在临时目录回放完整发布、检索、缺货撤单、库存对账与回滚流程并输出 JSON。
- `degraded`：在临时目录回放脏数据流（未来价泄漏、无效窗口、世代区间冲突、旧版本写冲突、零命中检索与回滚失效）并输出 JSON。
- `batch-demo`：在临时目录回放三仓多仓批次两条叙事线——共用调价记录污染导致整批停发后补正重试全量上线；仓级脏数据导致部分放行、失败仓保留旧价、同批原样重试不重复切换、补正后收敛统一口径，并输出逐仓标注、价格口径报告与审计动作。
- `publish` / `revoke` / `rollback` / `reconcile`：接受 `--db`、`--segments`、`--input` 执行单步操作。
- `batch-publish`：接受 `--db`、`--segments`、`--config`、`--input` 的多仓批次信封 JSON，执行污染裁定、分仓发布与幂等重试并输出完整发布结果；前置需先为各仓发布旧版基线（样例 `sample_data/batch_baseline_depots.json` 可拆分为单仓 `publish` 输入，或直接运行 `batch-demo` 自动建基线）。
- `search`：接受 `--db`、`--segments`、`--depot`、`--query`、`--query-ts`、`--top-k` 执行实时检索。
