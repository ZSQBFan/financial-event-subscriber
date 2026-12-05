# SA1 文档与测试索引

- 日常开发从 [项目 README](../README.md) 和 [SA1 运行说明](sa1.md) 开始。
- 软件发布和未发布的开发变化见 [变更日志](../CHANGELOG.md)。
- 确认实际样例包及清单格式，见 [夹具说明](../demo_superagent1/testdata/README.md)。
- 评分口径、样例包原则与历次成绩，见 [SA1 Tagging Benchmark v0.3](sa1-tagging-benchmark.md)。
- 旧版本、历史实验及复现说明，见 [归档索引](sa1-legacy-archive.md)。

## 当前脚本与测试

| 路径 | 用途 |
| --- | --- |
| [sa1_replay.py](../scripts/sa1_replay.py) | 检查输入和清单，使用纯对象模式按批回放 |
| [test_replay.py](../demo_superagent1/tests/test_replay.py) | 验证清单、独立回放、配置覆盖、对象目录与交接 |
| [test_object_pipeline.py](../demo_superagent1/tests/test_object_pipeline.py) | 验证目录工具、原文查询、证据校验、审核及目录重组 |
| [test_object_store.py](../demo_superagent1/tests/test_object_store.py) | 验证对象关系、存储和查询 |
| [test_durable_pipeline.py](../demo_superagent1/tests/test_durable_pipeline.py) | 验证纯对象调度、并发到达、故障恢复及交接幂等 |
| [test_tools.py](../demo_superagent1/tests/test_tools.py)、[test_transport_retry.py](../demo_superagent1/tests/test_transport_retry.py) | 验证工具协议与传输重试，使用模拟响应 |
| [test_fixtures.py](../demo_superagent1/tests/test_fixtures.py) | 验证统一样例包的清单、来源、引文和关键标签边界 |
| [test_output_repair.py](../demo_superagent1/tests/test_output_repair.py) | 验证模型输出的字段级修复 |
| [test_prompts.py](../demo_superagent1/tests/test_prompts.py) | 验证提示词独立编辑、请求级重读及 Worker 共享规则和修复拼装 |
