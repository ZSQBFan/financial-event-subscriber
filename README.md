# Financial Event Subscriber

当前维护版本为 **SA1 v0.0.1（分层纯对象）**。SA1 将新闻挂到有稳定 ID 的对象，保留原文与逐字引文。对象目录支持直接查询和包含后代的去重查询。新增对象经过审核后进入正式目录。采集与 SA2 仍处于设计阶段。

## 本地运行

在仓库根目录使用 Python 3.11+，需要 SQLite `Connection.serialize()` 和 `Connection.deserialize()`。以下命令使用固定目录和合成消息，可离线运行。

```bash
run_dir=$(mktemp -d)
python3 -B scripts/sa1_hierarchy_eval.py prepare "$run_dir/fixture"
python3 -B scripts/sa1_hierarchy_eval.py seed "$run_dir/sa1.sqlite"
python3 -B -m demo_superagent1.cli --db "$run_dir/sa1.sqlite" ingest "$run_dir/fixture/fixed.jsonl"
python3 -B -m demo_superagent1.cli --db "$run_dir/sa1.sqlite" objects
```

从目录结果取一个 `object_id`，用 `object-history OBJECT_ID` 查直接挂标的原文，加 `--include-descendants` 汇总下级对象。实时运行需要 `LLM_BASE_URL`、`LLM_API_KEY` 和 `LLM_MODEL`，研究工具使用 `DEEPSEEK_API_KEY`。运行命令和交接流程见 [SA1 运行说明](docs/sa1.md)。

## 验证与版本

```bash
python3 -B -m unittest discover -s demo_superagent1/tests -t .
python3 -B -m unittest discover -s tests -p test_object_store.py
```

`main` 以分层纯对象为开发基线。旧 MVP1、旧 MVP2 和旧分层（含状态）已归档，恢复方式见 [旧版归档索引](docs/sa1-legacy-archive.md)。软件发布使用 `v0.0.1`，评分规范使用 [SA1 Tagging Benchmark v0.0.3](docs/sa1-tagging-benchmark-v0.0.3.md)。
