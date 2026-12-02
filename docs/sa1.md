# SA1 运行说明

`v0.0.1` 使用分层纯对象。对象节点有稳定 ID，目录边描述范围包含。正式挂标保留逐字引文，涨跌、幅度和条件随原文保存。`object-history` 提供直接查询，`--include-descendants` 在当前目录下汇总并按消息去重。

## 持久化处理

以下命令用独立的 SQLite 文件存储源消息和下游交接。先生成一批本地样例，实际运行时可替换为自己的 JSONL 输入。

```bash
run_dir=$(mktemp -d)
python3 -B scripts/sa1_hierarchy_eval.py prepare "$run_dir/fixture"
python3 -B scripts/sa1_hierarchy_eval.py seed "$run_dir/sa1.sqlite"
python3 -B -m demo_superagent1.cli --db "$run_dir/sa1.sqlite" enqueue "$run_dir/fixture/fixed.jsonl"
python3 -B -m demo_superagent1.cli --db "$run_dir/sa1.sqlite" pipeline --sink-db "$run_dir/sink.sqlite" --batch-ordered
python3 -B -m demo_superagent1.cli --db "$run_dir/sa1.sqlite" objects
python3 -B -m demo_superagent1.cli --db "$run_dir/sa1.sqlite" export "$run_dir/handoffs.jsonl"
```

默认目录读取为 `hierarchical`，打标器可按需展开目录或按名称查找对象。`--taxonomy hierarchical-full` 全量读取同一对象目录，供成本对照。`objects --lookup NAME` 查对象，`objects --children OBJECT_ID` 查直接下级。已有旧实验数据库请保留副本，正式回放用独立新库。

## 验证

```bash
python3 -B -m unittest discover -s demo_superagent1/tests -t .
python3 -B -m unittest discover -s tests -p test_object_store.py
```

早期版本与历史实跑证据见 [旧版归档索引](sa1-legacy-archive.md)。评分口径见 [SA1 Tagging Benchmark v0.0.3](sa1-tagging-benchmark-v0.0.3.md)。
