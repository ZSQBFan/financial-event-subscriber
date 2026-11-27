# Financial Event Subscriber

金融事件订阅器面向美股研究。目标是把带原文和来源的事件交给下游，由下游决定是否追加研究、开新工单或丢弃。当前可运行的是 Superagent-1（SA1）MVP，涵盖打标、标签审核和本地交接回执。采集和 Superagent-2（SA2）仍处于设计阶段。

## 本地试跑

在 macOS 或 Linux 的仓库根目录运行。示例使用 Python 3.11+ 标准库、合成消息和临时 SQLite，无需 API 密钥。离线测试需要 Python 的 `sqlite3` 模块提供 `Connection.serialize()` 和 `Connection.deserialize()`。

```bash
sa1_demo_dir=$(mktemp -d)
python3 -B -m demo_superagent1.cli --db "$sa1_demo_dir/sa1.sqlite" ingest demo_superagent1/testdata/examples/messages.jsonl
python3 -B -m demo_superagent1.cli --db "$sa1_demo_dir/sa1.sqlite" review
python3 -B -m demo_superagent1.cli --db "$sa1_demo_dir/sa1.sqlite" export "$sa1_demo_dir/handoffs.jsonl"
```

导出结果应显示 `records: 3`，三条示例载荷的 `status` 都是 `tagged`。

## SA1 目录

- `demo_superagent1/` 顶层放 CLI、模型适配、业务流水线和 SQLite 存储等实现。
- [`demo_superagent1/tests/`](demo_superagent1/tests/) 放单元测试、集成测试和共享测试辅助代码。
- [`demo_superagent1/testdata/`](demo_superagent1/testdata/README.md) 放 36 条合成消息、生成器和评估标注，`examples/` 子目录放快速试跑和 Terra 评估样例。
- [`demo_superagent1_singel/`](demo_superagent1_singel/README.md) 是 MVP2 实验入口。它用 Router 和单 Worker 试验按事件组织消息的流程。对照范围和结果见 [MVP1 与 MVP2 实验记录](docs/sa1-mvp-comparison.md)。

## 离线验证

核心流程测试和模拟批次使用合成数据，无需配置 API 密钥。

```bash
python3 -B -m unittest -v demo_superagent1.tests.test_mvp demo_superagent1.tests.test_live_mock_batch
python3 -B scripts/run_live.py --dry-run
```

全量测试中的一条财政实体回归依赖本地历史夹具。首次检出可先运行上面的离线检查。

完整运行命令与验收记录见 [SA1 运行与验收](docs/sa1.md)。

实时审核的模型请求使用 `LLM_API_KEY`，网页搜索与抓取使用 `DEEPSEEK_API_KEY`。
