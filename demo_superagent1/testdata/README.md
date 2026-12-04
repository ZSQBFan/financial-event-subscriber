# SA1 样例包

| 文件 | 用途 |
| --- | --- |
| [examples/messages.jsonl](examples/messages.jsonl) 与 [examples/catalogue.json](examples/catalogue.json) | 合成消息和固定对象目录，用于离线冒烟 |
| [messages.jsonl](messages.jsonl) 与 [manifest.json](manifest.json) | 冻结的 A/B/C 合成基线，保留模拟发布、搜索及媒体线索 |
| [expanded_messages.jsonl](expanded_messages.jsonl) 与 [expanded_manifest.json](expanded_manifest.json) | 仓库内冻结的历史扩展包，包含合成基线以及带公开来源的消息 |

日常回放请选用本次测试对应的消息 JSONL 和 manifest。手头有更新的本地样例包时，显式传入它的路径，并从命令输出读取实际消息数和批次。仓库冻结包可用于本地回归和复核历史成绩。

```bash
python3 -B -m scripts.sa1_replay inspect --messages "$messages" --manifest "$manifest"
```

清单可为消息 ID 映射，也可用 `batches[].ids` 定义本轮批次和顺序。历史清单里的 `expected_kind`、`expected_concept` 等字段保留供历史对照。当前纯对象回放依据其中的 ID 或批次检查输入，参考标注留给独立评估。保留 JSONL 中的到达顺序。`.example` 网址是合成数据的占位来源。

[生成器](generate.py)可重建仓库内的合成基线。[运行说明](../../docs/sa1.md)包含离线冒烟、实跑和查询命令。[测试索引](../../docs/README.md)列有夹具校验。
