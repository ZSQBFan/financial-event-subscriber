# SA1 运行说明

`v0.0.1` 使用分层纯对象。对象节点有稳定 ID，目录边描述范围包含。正式挂标保留逐字引文，涨跌、幅度和条件随原文保存。

## 检查样例包

在仓库根目录运行。`messages` 和 `manifest` 分别指向本次的消息 JSONL 和清单，路径可以来自本地扩充包。

```bash
python3 -B -m scripts.sa1_replay inspect --messages "$messages" --manifest "$manifest"
```

`inspect` 从实际 JSONL 推导消息数，核对重复 ID、清单覆盖和有序批次，报告批大小和输入哈希。带 `batches[].ids` 的清单决定批次边界。按消息 ID 编排的参考清单只核对成员，可用 `--batch-size` 指定批大小。省略 manifest 和批大小时，输入按文件顺序作为一批。参考答案在模型输入之外。[样例包说明](../demo_superagent1/testdata/README.md)

## 持久化回放

```bash
run_dir=$(mktemp -d)
python3 -B -m scripts.sa1_replay replay \
  --messages "$messages" --manifest "$manifest" --output "$run_dir/replay"
```

`replay` 创建独立源库、回执库和逐批快照，并保存归一化输入、模型配置与处理统计。默认 `fake` 只匹配已有对象。可用 `--catalogue` 载入固定目录用于离线验证，目录条目包含 `name`、`scope`，以及可选的 `aliases` 和 `parents`。固定目录省略时从空库开始。运行记录里的正式挂标、消息状态和调度错误用于运行诊断，评分口径和盲评独立执行。[评分规范](sa1-tagging-benchmark.md)

### 只回放前 N 条

`inspect` 和 `replay` 都支持 `--limit N`，其中 `N` 为正整数。先校验完整输入与清单，再按文件顺序选择最多 `N` 条，保留批次边界并截短最后一个入选批次。省略 `--limit` 时回放全部消息。限定条数时，运行清单同时记录原包条数、请求上限和实际选中条数。

```bash
run_dir=$(mktemp -d)
python3 -B -m scripts.sa1_replay replay --mode live --limit 5 \
  --messages "$messages" --manifest "$manifest" --output "$run_dir/replay"
```

### 实跑配置

回放命令加 `--mode live`。从环境读取下列配置，每次回放共用一套模型和推理档。

| 配置 | 用途 |
| --- | --- |
| `LLM_BASE_URL`、`LLM_API_KEY`、`LLM_MODEL` | 实跑必填 |
| `LLM_API` | `openai-responses`（默认）或 `openai-chat` |
| `LLM_REASONING_EFFORT` | 默认 `low` |
| `DEEPSEEK_API_KEY` | Worker 使用联网研究工具时配置 |
| `LLM_TAGGER_CONCURRENCY`、`LLM_REVIEW_CONCURRENCY` | 默认各 `4`。`replay` 和 `pipeline` 可用 `--taggers`、`--reviewers` 覆盖，单独运行 `ingest` 或 `review` 可用 `--concurrency` 覆盖 |
| `LLM_TOOL_CONCURRENCY` | 同一模型适配器的联网工具并发默认 `8` |

SA1 不发送模型输出 token 上限，也不设置模型请求超时、工具调用数或工具轮次上限。模型供应商仍可能施加自身限制。每次模型调用及其网络尝试分别记录耗时。客户端读到断流或收到中转的 `upstream_stream_incomplete`，会重试当前模型轮次，最多首次请求加三次重连。

默认目录读取为 `hierarchical`，打标器按需展开目录或按名称查找对象。`--taxonomy hierarchical-full` 全量读取同一对象目录，用于成本对照。

模型收到了可修复的输出错误时，反馈会定位到具体字段或数组项，区分缺失、`null`、类型和值不符。Tagger 和 Worker 修复已有 JSON 草稿时，只能修改 `allowed_paths`。补丁结构有误时，模型会看到补丁本身出错的位置，例如 `/patches/0/op`，以及草稿中仍需修复的字段。真实 Worker 返回的完整审核决定若有未定义的顶层字段，则在相同三轮预算内改为重写整份结果：把含额外字段的原稿、工单证据、已有研究和 `allowed_fields` 交回模型，要求将有依据的信息归入合法字段。程序不自动删除额外字段或将它置为 `null`，重写结果经过原业务检查后才落库。别名列表的语义判断保持不变。Router 的格式、动作及工单选择错误共用一次纠正机会，反馈携带最新的可追加工单，纠正时须在 `new` 和合法的 `attach` 中做最终选择。

正式交付要求路由完成、所有关联工单进入终态，且消息至少有一个有效标签。重连耗尽的工单以 `failed` 结案，保留失败记录。其他工单结案后，消息可带已通过的标签正式交付。若没有有效标签，消息进入 `needs_review`。

## 查询与恢复

```bash
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" objects
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" object-history "$object_id" --include-descendants
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" export "$run_dir/handoffs.jsonl"
```

`objects --lookup NAME` 查对象，`objects --children OBJECT_ID` 查直接下级。`object-history` 默认只查直接挂标，加 `--include-descendants` 汇总后代并按消息去重。要继续处理已有库的队列，用 `pipeline --sink-db "$run_dir/replay/sink.sqlite"`，加 `--retry-failed` 重试失败项。恢复时沿用原运行的 `--mode`、`--taxonomy` 和模型环境。有冻结批次要求的对照运行应使用独立新目录从原清单回放。

[测试与历史归档索引](README.md)
