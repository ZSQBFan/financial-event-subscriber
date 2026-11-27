# SA1 并行化验收

## 实现与阶段验收

下表的通过数和耗时是各阶段的历史实测。链接和定向测试命令已更新为当前目录，现行全套测试入口见 [SA1 运行与验收](sa1.md#离线验证)。

| 阶段 | 实现与覆盖 | 阶段验证 |
| --- | --- | --- |
| P0 串行基线 | 阅读现有工具、Tagger、审核、交接及 SQLite 事务边界。 | `PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -v`，111 项通过，7.801 秒。 |
| P1 同轮工具 | 相邻且参数已确定的 Search / Fetch 共用适配器级并发额度，结果按模型调用顺序回填。`tag_history` 留在原连接线程。测试用 Barrier / Event 证明重叠、乱序完成、跨回合依赖及单任务故障隔离。见 [model.py](../demo_superagent1/model.py)、[test_transport_retry.py](../demo_superagent1/tests/test_transport_retry.py)、[test_mvp.py](../demo_superagent1/tests/test_mvp.py)。 | `python3 -B -m unittest discover -q`，114 项通过，7.621 秒。 |
| P2 多工单审核 | 单独的批处理入口，有界领取和独立只读连接。协调器按工单顺序提交。提交检查领取令牌、标签和别名索引、实际查询的标签历史、共享提案证据与消息状态。快照过期时有界重审，可将已取得的查证材料带入重审。见 [review_batch.py](../demo_superagent1/review_batch.py)、[pipeline.py](../demo_superagent1/pipeline.py)、[db.py](../demo_superagent1/db.py)、[cli.py](../demo_superagent1/cli.py)、[test_parallel_review.py](../demo_superagent1/tests/test_parallel_review.py)。 | `python3 -B -m unittest -v demo_superagent1.tests.test_parallel_review demo_superagent1.tests.test_worker_materials`，12 项通过。`python3 -B -m unittest discover -q`，117 项通过，7.481 秒。 |
| P3 同阶段 Tagger | 保留批次路由完成后才审核的屏障。Tagger 并行调用模型，按输入顺序提交，索引变化时重新打标。共享提名仍由路由依序归并。见 [pipeline.py](../demo_superagent1/pipeline.py)、[cli.py](../demo_superagent1/cli.py)、[run_live.py](../scripts/run_live.py)、[test_parallel_tagger.py](../demo_superagent1/tests/test_parallel_tagger.py)。 | `python3 -B -m unittest -v demo_superagent1.tests.test_parallel_tagger demo_superagent1.tests.test_run_live`，10 项通过。`python3 -B -m unittest discover -q`，119 项通过，8.342 秒。 |
| P4 同机流水线 | SQLite inbox、审核后的刷新队列和 handoff outbox 均持久化。路由和源库写入由单协调器依序完成。独立 sink 按 `event_id` 去重。定向测试覆盖阶段重叠、证据更新、恢复、事务回滚及丢回执重放。见 [durable_pipeline.py](../demo_superagent1/durable_pipeline.py)、[db.py](../demo_superagent1/db.py)、[pipeline.py](../demo_superagent1/pipeline.py)、[cli.py](../demo_superagent1/cli.py)、[test_durable_pipeline.py](../demo_superagent1/tests/test_durable_pipeline.py)。 | `python3 -B -m unittest discover -v`，135 项通过，9.375 秒。 |

## 最终回归

- `python3 -B -m unittest -q demo_superagent1.tests.test_transport_retry demo_superagent1.tests.test_parallel_review demo_superagent1.tests.test_parallel_tagger demo_superagent1.tests.test_durable_pipeline` 连续五轮各通过 34 项。
- `python3 -B -m unittest -v demo_superagent1.tests.test_live_mock_batch` 通过 2 项。36 条完整 loopback mock 均有 Ready 与接收回执。注入故障后从 35 份回执恢复到 36 份。
- `python3 -B scripts/run_live.py --dry-run` 核对三个阶段分别为 6、18、12 条，共 36 条。
- CLI 临时库烟测中，`enqueue` 后首次 `pipeline --batch-ordered` 消费 1 条，重跑发送 0 次。互斥的 `--watch` 与 `--batch-ordered` 由参数解析器拦截。
- 丢回执夹具将首次接收提交与发送方确认分开，重启后产生两次发送尝试和一条消费记录。新增证据夹具用事件控制 Tagger、路由、审核和投递的交叠，观察到一次工单版本冲突和一次重审。

## 固定输入基准

```bash
python3 -B scripts/benchmark_parallel.py --repeats 3 --delay-ms 1
```

使用 [36 条固定消息](../demo_superagent1/testdata/messages.jsonl) 和确定性模型、工具替身。每次模拟调用注入 1 毫秒延迟。总耗时为独立 Search / Fetch 用例耗时加上从输入到首次 sink 接收的耗时。重放计数另测。工单完成 P95 从领取计到协调器提交，每轮计算 P95 后取三轮均值。批次总耗时的 P95 仅基于三轮，用于本地对照。串行行使用当前代码的 `1/1/1` 配置。

| 模式 | 工具 / Tagger / 审核并发 | 平均总耗时 ms | 总耗时 P95 ms | 工单完成 P95 ms | 每轮冲突 / 重审 | 与串行业务及证据指纹一致 |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 串行 | 1 / 1 / 1 | 1904.32 | 1937.94 | 19.68 | 0 / 0 | 是 |
| P1 | 2 / 1 / 1 | 1777.70 | 1941.83 | 21.36 | 0 / 0 | 是 |
| P2 | 2 / 1 / 2 | 1463.58 | 1508.04 | 17.81 | 79 / 79 | 是 |
| P3 | 2 / 2 / 2 | 1390.83 | 1467.41 | 17.19 | 79 / 79 | 是 |
| P4 阶段交叠 | 2 / 2 / 2 | 918.01 | 924.86 | 37.19 | 79 / 79 | 否 |
| P4 有序批次 | 2 / 2 / 2 | 1023.47 | 1035.73 | 18.49 | 79 / 79 | 是 |

- 均得到 36 条已打标消息、80 个活跃标签、80 张已完成工单、80 条引用、36 个 Ready 事件和 36 条独立消费记录。失败工单为 0。每轮 72 次发送含 36 次主动重放，返回 36 次重复回执，实际重复消费为 0。
- 各模式的独立工具用例每轮各遇到 2 次夹具注入的 HTTP 429，均在个别调用内重试 2 次后成功。工具输出及回填顺序一致。独立同轮工具均值由串行 6.96 ms 降为 P1 的 4.03 ms。
- P2–P4 的重审次数与已完成工单数之比为 79/80（98.75%）。全索引参与版本校验，本夹具的标签创建频繁。重审和额外模型请求的成本需要结合真实工作负载再衡量。
- P4 有序批次总耗时较串行降低 46.3%，完整业务与证据指纹相同。P4 阶段交叠降低 51.8%，工单完成 P95 由 19.68 ms 上升至 37.19 ms。同样得到 36 个 Ready，标签来源、提案及交接载荷有差异。如 `sim-a-03` 的 CPI 相关标签，先前工单批准后，后续 Tagger 可以直接复用。由前 6 条互异主题构成的夹具在各模式下也通过业务和证据指纹对照。

输入 SHA-256 为 `008ee62e6f524e09f4f43223bed88bbf8d5b80ba79573c7c7898bddd83d149c5`。串行业务与证据校验用的完整指纹为 `f23230d77b4626b08e4dea5675a0ffb257f61575d74993d4cf4ca5c6a4679928`。三轮样本的完整输出是本地运行产物 `artifacts/sa1-parallel/benchmark.json`，未随仓库发布。

## 配置、回退与运行边界

`LLM_TOOL_CONCURRENCY` 默认 2。批处理的 `LLM_TAGGER_CONCURRENCY` 与 `LLM_REVIEW_CONCURRENCY` 默认 1，持久化入口默认各为 2。设置三项为 1，并走原 `ingest` 与 `review` 批处理入口可重现串行对照。`LLM_MAX_RE_REVIEWS` 默认 2。投递并发为 1，`--delivery-attempts` 默认 4。完整命令见 [SA1 运行说明](sa1.md)。

`--batch-ordered` 在启动时划定 inbox 上界，该批路由完成后才启动审核。运行中新入队的消息留到下轮。`--watch` 允许审核在后续消息路由前激活标签，导致后续消息直接复用标签，改变证据来源、提案和交接载荷。需要逐项复现旧批处理结果时使用有序批次。持续接入模式的耗时受阶段交叠和执行时序影响。

长时间审核可能延迟 SQLite WAL 检查点。停机等待在途任务完成。跨进程消费去重依赖同一目标库，正式接入 SA2 时也需要按稳定事件 ID 提供幂等接收。性能为本地夹具结果。本轮真实模型和真实网络吞吐未测。

## 工作区

`git status --short --branch` 显示 `## No commits yet on main`。原始初始树和本轮变更均在未跟踪工作区。`git diff` 与 `git diff --cached` 为空，两种 `--check` 均通过。对项目 Python 源码和本轮文档另执行 `git diff --no-index --check /dev/null <path>`，并用 `compile()` 检查 Python 源码。工作区未暂存，未创建提交或推送。
