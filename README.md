> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# fresh_index_ledger

即时零售前置仓商品倒排索引增量构建、批次原子切换与缺货撤单回滚引擎。基于 Python 3.11 纯标准库实现，无任何第三方依赖，提供命令行工具与 `ThreadingHTTPServer` HTTP API，底层使用 SQLite WAL 模式与不可变 JSON 倒排段快照维护仓级活跃世代及可验证对账凭证。

## 核心模块

1. `depot_delta_ingest`：校验前置仓 SKU 增量变更流，执行半开时间窗口 `[start, end)` 检查与未来时间戳/促销价泄漏隔离，按最大 `sequence_no` 去重并将异常记录写入隔离表。
2. `inverted_segmenter`：基于中英文双语分词构建多字段倒排段，严格在快照截止时刻计算无未来泄漏的 BM25 IDF，并通过原子替换写盘与 SHA-256 摘要入库。
3. `epoch_activator`：通过 SQLite `BEGIN IMMEDIATE` 事务完成仓级世代指针原子切换，校验活跃/预约世代区间重叠与 `expected_version` 乐观并发锁。
4. `stockout_revoker`：处理缺货与订单取消触发的近实时 SKU 墓碑写入、序列号保序去重、补货恢复以及向预约世代同步传播。
5. `shard_rollback`：验证历史段完整性后原子回滚活跃世代，保留活跃缺货墓碑，强制清空该仓查询缓存并轮换缓存世代与仓指纹。
6. `posting_query_engine`：执行多字段 BM25 饱和归一化 + 鲜度衰减 + RRF 融合排序，支持零命中与全量撤单诊断兜底及指纹级查询缓存。
7. `index_reconciler`：对比活跃可售倒排集合与前置仓 WMS 物理库存，识别幽灵可售、索引漏录、价格及保质期漂移，输出 SHA-256 签名对账凭证与审计台账。

## 快速运行

### 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 运行 CLI 演示与异常流验证

```bash
PYTHONPATH=src python3 -m fresh_index_ledger.cli demo
PYTHONPATH=src python3 -m fresh_index_ledger.cli degraded
```

### 启动本地 HTTP API 服务

```bash
PYTHONPATH=src python3 -m fresh_index_ledger.api --host 127.0.0.1 --port 8000
```

健康检查与路由清单：

```bash
curl -s http://127.0.0.1:8000/healthz
curl -s http://127.0.0.1:8000/routes
```

### Docker Compose 启动

```bash
docker compose up --build -d
curl -s http://127.0.0.1:${PORT:-18204}/healthz
```

## 文档与配置

- 模块边界与 TRAP 映射见 `docs/DEPTH.md`
- 存储结构与接口契约见 `docs/SPEC.md`
- 默认检索与撤单阈值配置见 `configs/depot_index.json`
- 示例增量批次与异常流样例见 `sample_data/`
