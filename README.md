# Financial Event Subscriber

当前维护版本为 **v0.0.4**。SA1 将新闻挂到有稳定 ID 的对象，保留原文与逐字引文。对象目录支持直接查询和包含后代的去重查询。消息树 MVP 已提供独立 SQLite、订阅调度、任务回流、持久投递和离线时序回放。采集与 SA2 仍处于设计阶段。

## 消息树 MVP

消息树从收到原始消息开始工作。外部消息和到期任务取得的材料走同一入口，保留各次获取记录，并通过持久投递队列交给 SA1。消息树与 SA1 分别使用独立的 SQLite 文件。已有 SA1 单独回放命令仍可直接使用。

消息树新决策的 `evidence` 仅包含必填 `quote` 和可选 `field`，由共享引文算法在原始标题或正文中定位连续片段。历史已存 JSON 保留原字段读回。证据格式与修订规则见 [消息树契约](docs/message-tree-contracts.md)。

当前开发版采用新订阅发现（discovery）→ 已有订阅匹配（matching）两阶段。发现阶段从原文提取未来候选，匹配阶段读取现有活跃订阅，判断兑现、取消、提前、延期或无变动，并吸收已有订阅覆盖的候选。跨消息并行分析完成后即提交，默认 4 个在途模型请求、8 条未完成消息、最多 3 次匹配阶段增量续审。历史补匹配暂缓，晚创建的订阅可能漏配此前已提交的消息，详见[批量分析](docs/message-tree-mvp.md#batch-analysis)。

在仓库根目录运行以下命令即可离线回放开发集和保留集。每次生成新的输出目录，两个集合分别写入 `report.json`，每个场景保留独立的消息树和 SA1 数据库。

```bash
run_dir=$(mktemp -d)
python3 -B -m message_tree.cli replay --split development --mode stub --output "$run_dir/development"
python3 -B -m message_tree.cli replay --split holdout --mode stub --output "$run_dir/holdout"
echo "$run_dir"
```

`stub` 使用固定判断与预录的任务返回，验证状态变化、关系、任务执行和 SA1 收件。评估模型判断时，按[模型配置](docs/message-tree-model.md)设置网关并使用 `--mode llm`。实际到期获取通过 `run-due --executor-factory` 接入。

参阅 [消息树运行说明](docs/message-tree-mvp.md)、[样例来源与回测](docs/message-tree-fixtures.md) 和 [文档与测试索引](docs/README.md)。历史设计讨论与初版验收报告保存在 [消息树归档](docs/archive/message-tree/)。真实模型质量报告属于本地 `artifacts/` 实验产物，不纳入版本控制。

## SA1 本地运行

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
python3 -B -m unittest discover -s fes_shared/tests -t .
python3 -B -m unittest discover -s demo_superagent1/tests -t .
python3 -B -m unittest discover -s message_tree/tests -t .
python3 -B -m unittest discover -s tests
```

当前测试、评分规范和历史入口收录在 [文档与测试索引](docs/README.md)。已发布版本及后续开发变化见 [变更日志](CHANGELOG.md)。
