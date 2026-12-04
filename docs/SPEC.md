# fresh_index_ledger 契约与接口规范（SPEC）

## 1. 系统边界与存储架构

`fresh_index_ledger` 使用 Python 3.11 纯标准库运行，所有状态由两部分持久化载体承载：

1. **不可变倒排段快照文件（JSON）**：按 `SEGMENT_STORE_DIR/<depot_id>/<segment_id>.json` 落盘，写入时通过临时文件 + `fsync` + `os.replace` 保证原子性，并在 `segment_catalog` 表记录 SHA-256 摘要，读取与回滚前均执行摘要验签。
2. **SQLite WAL 账本数据库**：启用 `PRAGMA journal_mode=WAL` 与 `BEGIN IMMEDIATE` 写事务，维护 8 张核心状态表：
   - `delta_quarantine`：记录被时间窗口与未来泄漏守卫拦截的异常 SKU 增量事件。
   - `segment_catalog`：注册每个不可变倒排段的文档数、词项数、路径与 SHA-256 摘要。
   - `depot_epochs`：每前置仓一行，保存当前 `active_epoch_id`、`active_segment_id`、`version`、`tombstone_version`、`cache_generation` 与 `fingerprint`。
   - `epoch_history`：保存全量 `active` / `scheduled` / `superseded` / `rolled_back` 世代窗口及前置世代指针。
   - `sku_tombstones`：按 `(depot_id, epoch_id, sku_id)` 保存缺货/撤单墓碑与单调序列号 `sequence_no`。
   - `rollback_journal`：记录每次回滚的源世代、目标世代、新旧指纹与失效缓存条数。
   - `query_cache_registry`：按 `(depot_id, cache_key)` 存储查询缓存，命中时严格校验 `epoch_id`、`tombstone_version`、`cache_generation` 与 `fingerprint`。
   - `reconciliation_receipts`：存储带 SHA-256 签名的仓级库存对账凭证。

## 2. 核心算法与不变式

- **半开有效窗口 `[start, end)`**：`start < end` 为合法区间，判断查询时间 `t` 有效采用 `start <= t < end`。两个相邻世代 `[08:00, 12:00)` 与 `[12:00, 16:00)` 边界相接但不重叠。
- **无未来泄漏快照 IDF**：构建倒排段时只统计 `event_ts <= snapshot_cutoff_ts` 且 `price_effective_ts <= snapshot_cutoff_ts` 的文档，计算 `IDF(t) = ln(1 + (N - df + 0.5) / (df + 0.5))`。
- **多字段 BM25 + 鲜度融合排序**：
  - 分词同时覆盖小写 ASCII/数字货号与中文单字/双字切片；
  - 字段权重默认 `title=2.4, category=1.35, tags=1.6, sku_code=3.0`；
  - BM25 通过饱和函数 `s / (s + 2.5)` 映射至 `[0, 1)`，与基于更新时间半衰期及剩余保质期的鲜度分 `[0, 1]`、归一化 RRF 分加权融合，排序键固定为 `(-final_score, -normalized_bm25, -freshness_score, sku_id)`。
- **缺货撤单传播**：当剩余库存 `remaining_qty <= safety_stock_floor` 或原因为强撤原因（`stockout` / `order_cancel_shortage` / `cold_chain_break` / `quality_recall`）时写入墓碑并同步至预约世代，实时递增 `tombstone_version` 与 `cache_generation`。
- **回滚与缓存失效**：回滚校验目标段 SHA-256 完整性后原子切回旧世代，可选保留活跃缺货墓碑，清空该仓 `query_cache_registry` 并递增 `cache_generation` 与轮换指纹。

## 3. HTTP API 契约

默认由 `python3 -m fresh_index_ledger.api --host 0.0.0.0 --port 8000` 提供服务，容器映射 `${PORT:-18204}:8000`：

| Method | Path | 说明 | 错误状态码 |
| --- | --- | --- | --- |
| `GET` | `/healthz` | 存活与 SQLite WAL 模式检查 | `200` |
| `GET` | `/routes` | 列出所有可用接口元信息 | `200` |
| `POST` | `/api/publish` | 增量校验 -> 构建段 -> 原子切换世代 | `400` / `409` / `422` |
| `POST` | `/api/revoke` | 写入缺货/撤单墓碑并轮换指纹 | `400` / `422` |
| `POST` | `/api/rollback` | 回滚前置仓世代并使旧缓存失效 | `409` / `422` |
| `POST` | `/api/search` | 执行多字段 BM25 + 鲜度融合检索 | `400` / `422` |
| `POST` | `/api/reconcile` | 对比活跃索引与 WMS 物理库存并签发对账凭证 | `400` / `422` |

## 4. CLI 子命令契约

通过 `PYTHONPATH=src python3 -m fresh_index_ledger.cli <subcommand>` 调用：

- `demo`：在临时目录回放完整发布、检索、缺货撤单、库存对账与回滚流程并输出 JSON。
- `degraded`：在临时目录回放脏数据流（未来价泄漏、无效窗口、世代区间冲突、旧版本写冲突、零命中检索与回滚失效）并输出 JSON。
- `publish` / `revoke` / `rollback` / `reconcile`：接受 `--db`、`--segments`、`--input` 执行单步操作。
- `search`：接受 `--db`、`--segments`、`--depot`、`--query`、`--query-ts`、`--top-k` 执行实时检索。
