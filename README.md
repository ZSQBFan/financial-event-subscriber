# Financial Event Subscriber

当前维护版本为 **SA1 v0.0.1（分层纯对象）**。SA1 将新闻挂到有稳定 ID 的对象，保留原文与逐字引文。对象目录支持直接查询和包含后代的去重查询。新增对象经过审核后进入正式目录。采集与 SA2 仍处于设计阶段。

## 本地运行

在仓库根目录使用 Python 3.11+，需要 SQLite `Connection.serialize()` 和 `Connection.deserialize()`。以下命令用合成消息和固定对象目录离线运行。

```bash
run_dir=$(mktemp -d)
python3 -B -m scripts.sa1_replay replay \
  --messages demo_superagent1/testdata/examples/messages.jsonl \
  --catalogue demo_superagent1/testdata/examples/catalogue.json \
  --output "$run_dir/replay"
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" objects
```

回放自定义样例包时先用 `inspect` 核对 JSONL 和清单。模型配置、交接和恢复命令见 [SA1 运行说明](docs/sa1.md)。

## 验证与版本

```bash
python3 -B -m unittest discover -s demo_superagent1/tests -t .
```

当前测试、评分规范和历史入口收录在 [文档与测试索引](docs/README.md)。已发布版本及后续开发变化见 [变更日志](CHANGELOG.md)。
