# SA1 运行与验收

Superagent-1（SA1）是自建的 Python CLI。SQLite 保存原文、标签、工单、阶段状态、模型及工具轨迹和本地回执，JSONL 用于输入与交接导出。模型按消息、工单分别处理。程序汇总交接结果。入门示例见 [项目入口](../README.md)。

## 标签和交接规则

1. **接收与打标。** 同 ID 同内容可重放，同 ID 异内容报错。Tagger 读取消息和全量活跃索引，按定义范围和直接支持该标签的原文引文复用已有标签，也可为值得持续跟进的主体、事件或市场标的提名 `entity`、`theme` 或 `asset`。
2. **路由与审核。** 对可追加的工单按需读取列表、概要或详情，跟进对象与定义范围相同才追加，其余新开 `tag_review`。Worker 可查已有标签及历史消息，必要时调用 DeepSeek Search / Fetch。它可批准、调整名称、映射到已有标签或给出理由后结案拒绝。别名须由 Worker 明确提交，近似概念或附加证据本身不触发别名写入。
3. **写入证据。** 新建、改名、提名合并或别名写入须附独立外部来源和相关片段。仅关联已有标签可基于既有定义与消息原文。提交阶段没有强制二次 Fetch。格式修复和材料补充各最多一次，补充后仍缺材料则业务结案。单次技术请求为首尝试加最多三次传输重试，耗尽时保留失败。
4. **逐消息适用性。** Worker 从标题或正文引用证据，对关联消息分别判断 `applies` 或 `does_not_apply`。原文不足时以 `does_not_apply` 结论记录理由。存在其他有效标签且处理完毕时仍可交接。
5. **生成交接。** 处理完成且有有效标签时，交接台账记为 `ready`，JSONL 载荷为 `tagged` 且 `unresolved` 为空。本地 SA2 回执桩按 `event_id` 幂等接收。无有效标签时，批次业务结论为 `no_effective_tags`，可导出诊断用 `needs_review` 载荷，没有 Ready 或回执。未完成工单及技术失败阻断交接。

## 离线验证

在仓库根目录运行。测试代码集中在 [`demo_superagent1/tests/`](../demo_superagent1/tests/)，全套发现会一并运行 4 项合成数据校验。财政实体回归用例需要本地历史夹具 `artifacts/sa1-four-case-fixtures-20261120/fiscal-entity-audit.json`，该目录由 Git 忽略。单独运行 dry-run 或 loopback mock 无需这份夹具。

```bash
python3 -B -m unittest discover -v
python3 -B scripts/run_live.py --dry-run
python3 -B -m unittest -v demo_superagent1.tests.test_live_mock_batch
```

默认合成批次共 36 条，按冷启动、相关复用、无关或新标签三个阶段分为 6 / 18 / 12。Dry-run 仅打印计划。Mock 使用 HTTP loopback 和临时 SQLite，覆盖完整批次与失败恢复。评分标注仅供评估，运行时不送模型。见 [夹具说明](../demo_superagent1/testdata/README.md)。

## 真实批次与显式恢复

给 [批次 runner](../scripts/run_live.py) 配置 `LLM_BASE_URL`、`LLM_API_KEY` 和 `DEEPSEEK_API_KEY`。固定 `LLM_MODEL=gpt-6.2sol` 或 `gpt-6.2-sol`，`LLM_REASONING_EFFORT=low`，`LLM_CONCURRENCY=1`。Runner 默认 `LLM_API=openai-responses`，也接受 `openai-chat`。Live 缺配置或调用失败会留下记录。

```bash
sa1_run_root=$(mktemp -d)
python3 -B scripts/run_live.py --yes --output-root "$sa1_run_root"
```

先核对该批次内 `run_config.json` 的执行状态和 `first_run.json` 的业务验收结果。脚本退出 `0` 对应执行成功，业务验收以 `first_run.json` 的 `status` 为准。诊断时对照 `REPORT.md`、`handoffs.jsonl`、`run.sqlite` 和 `cost.json`，按消息检查应交接记录、事件、回执与重放结果。

需恢复时，用 SQLite backup 将首跑库复制到独立文件。将 `sa1_recovery_db` 指向副本，并将 `LLM_API` 等环境配置显式设为与首跑一致。独立 CLI 的协议默认值为 `openai-chat`。恢复可能追加模型调用，单独保留结果与费用。

```bash
python3 -B -m demo_superagent1.cli --mode live --db "$sa1_recovery_db" recover
python3 -B -m demo_superagent1.cli --mode live --db "$sa1_recovery_db" review --retry-failed
```

`recover` 续跑消息阶段并重建交接投影。正常 `review` 处理 `queued` / `running` 工单，失败工单通过 `--retry-failed` 显式重试。旧 `--retry-unresolved` 仅为兼容保留，不触发操作。

## 并行度与同机流水线

| 配置 | 批处理默认 | `pipeline` 默认 |
| --- | ---: | ---: |
| `LLM_TOOL_CONCURRENCY`，共用的并行 Search / Fetch 上限 | 2 | 2 |
| `LLM_REVIEW_CONCURRENCY`，待提交审核任务上限 | 1 | 2 |
| `LLM_TAGGER_CONCURRENCY`，待路由打标任务上限 | 1 | 2 |
| `LLM_MAX_RE_REVIEWS`，每次领取允许的过期重审次数 | 2 | 2 |

批处理仍保留先 ingest 和路由、再审核的阶段屏障。`ingest --concurrency`、`review --concurrency` 或对应环境变量可单独调整。三项并发度均设为 `1` 可用原批处理入口做串行对照。`LLM_CONCURRENCY=1` 仍是 live runner 的原参数。

```bash
sa1_source=artifacts/sa1-pipeline/source.sqlite
sa1_sink=artifacts/sa1-pipeline/sink.sqlite
python3 -B -m demo_superagent1.cli --db "$sa1_source" enqueue INPUT.jsonl
python3 -B -m demo_superagent1.cli --db "$sa1_source" pipeline --sink-db "$sa1_sink" --watch
```

`enqueue` 支持另一个进程继续写 inbox。省略 `--watch` 则处理到队列为空后退出。对需要复现旧批处理结果的有限输入，先将同批 JSONL 入队，再以 `pipeline --sink-db "$sa1_sink" --batch-ordered` 完成本批。它划定启动时的 inbox 上界，等该批路由完成后才审核，运行期间的新消息留待下一轮。`--watch` 持续交叠处理各阶段。较早的工单可能先于后续消息完成审核并激活标签，后续消息将直接复用该标签，改变证据来源和交接载荷。`--taggers` 和 `--reviewers` 覆盖流水线并发度，`--delivery-attempts` 默认 4。同一源库运行一个调度器，使用本地文件系统的 SQLite WAL 和 POSIX `flock`。路由和源库业务写入由协调器依序完成。审核开始后追加的证据触发版本校验和有界重审。已有格式修复、材料补充和过期重审会在协调器内串行完成。

重启 `pipeline` 会回收 `running` 项，`--retry-failed` 另行重试明确失败的项。发送方可重放未收到回执的事件。固定使用同一 sink 数据库，接收方的消费记录以 `event_id` 为主键，和接收效果在同一事务中提交。当前 sink 是单机 SQLite 接收端。切换回批处理前先停止调度器，用原 `ingest` / `review` 命令处理相同 JSONL 和待审工单。`pipeline` 产生的投递台账保留在原库。

收到停止信号后，调度器停止领取新任务并等待在途任务。停机时间取决于当前任务，长时间运行的审核会延后退出。审核读取事务覆盖模型调用，慢审核可能延迟 WAL 检查点。常驻运行时应观察 WAL 增长。

## 最近验收（2026-11-24）

并行化的逐阶段命令、固定输入对照与回退配置见 [SA1 并行化验收](sa1-parallel-acceptance.md)。

| 口径 | 结果 |
| --- | --- |
| 并行化离线验收 | 135/135。34 项工具、审核、Tagger 与持久调度用例连续通过五轮。完整 loopback mock 36/36，失败恢复从 35/36 到 36/36。dry-run 确认三阶段共 36 条。 |
| 上一版 36 条 live | 首跑 35/36。随后在副本按新规则恢复到 36/36。 |
| v8 定向 live | 财政实体与主题、TIPS、英伟达同义复用、CPI 四例各有 1 份本地回执，重放零新增。共 15 次模型调用、7 次成功 Search、0 次 Fetch。 |
| CPI 定性验收 | `sim-b-07` 跳过窄标签「美国总体CPI」，保留「通胀即时预测」，新增宽标签「美国消费者价格指数」并交接。定性通过，宽度作为观察项。历史技术门禁仍记 3/4。 |

截至本次验收，v8 全量 36 条 live 尚未执行。现有测试数据为合成消息和历史或构造夹具。定性决策及独立复核记录位于 OpenViking 的 `notes/2026-11-24-sa1-mvp-scope-and-acceptance.md` 和 `notes/2026-11-24-sa1-v8-targeted-independent-review.md`。11 月 20 日的原始验收记录保留在本地归档，未随仓库发布。

## 当前待补能力

- `suspicions` 固定为空。`manifest_ref` 对应阶段台账，`covered_tag_revision` 当前只记录标签名集合。正式标签版本与真实 SA2 的乱序 revision 处理待定义。
- 标签索引用全量读取和名称/别名匹配。Embedding、完整按需检索工具、两个正式标签的批量合并、标签退役及长期治理待实现。
- 当前交接由程序投影。DSH 独立会话编排、Worker 回写后的主模型定稿属于原方案中未实现的环节。真实采集、SA2 断言、常驻调度和部署仍在设计，详见未随仓库发布的本地文档 `docs/architecture.md`。
