# 消息树 MVP 独立验收报告

本文保留 `feat/message-tree-mvp` 在 2026-12-14 的历史验收事实。下述 74 项消息树测试、146 项 SA1 测试及 23 项矩阵均属于该 MVP 基线，不代表后续连续 JSON 修订改动的回归结果。当前模型修订协议见 [模型说明](../../message-tree-model.md)；后续修改应另记实际命令和结果，不覆盖本报告的历史成绩。

## 验收口径

本计划依据本目录中的 `design-discussion.md`、当前 `../../message-tree-contracts.md`、`../../architecture.md` 与 `../../sa1.md` 建立。确定性验收调用实际 Store、MessageTreeService、Scheduler、SA1DeliveryAdapter 与 CLI。产品实现代理的自测结果作为参考，最终验收由独立代理实际执行。

本次确定性验收矩阵 23 项均为 `PASS`。消息树完整测试集 74 项通过，其中独立验收 29 项。SA1 既有基线 146 项通过。development 13/13、holdout 8/8 场景通过实际 CLI stub 回放，评分差异为零。真实模型语义评估状态为 `NOT_RUN`。

| ID | 验收行为 | 确定性流程测试期望 | 证据 / 状态 |
| --- | --- | --- | --- |
| PERSIST-01 | SQLite 跨进程重启 | 使用真实临时文件数据库写入消息、订阅、任务、关系、状态事件及 outbox。关闭连接并新进程重开后，字段与关系完整一致 | PASS；新进程读取 raw，真实进程退出与窗口恢复测试 |
| PERSIST-02 | 原文、获取独立性 | 两次独立获取即使内容完全相同，也保存为两个独立 Message，并分别保留来源、时间、原文，均交 SA1 | PASS；equal-content acquisition 与 durable outbox、SA1 delivery 测试 |
| PERSIST-03 | SA1 交付故障 | SA1 暂时不可用时，Message 原文已提交且可靠 outbox 留有待交付记录；恢复后可继续交付，不丢原文 | PASS；接收异常及失 ACK 后真实 inbox 重投 |
| DECISION-01 | 决策原子应用 | 同一决策涉及多个满足/延期/取消/新建订阅与关系时，故意在应用中途注入存储错误，事务整体回滚，不留部分状态 | PASS；第二个事件写入异常，逐表核验零部分业务状态并重试 |
| DECISION-02 | 决策重放幂等 | 对同一已保存决策重放不会重复创建订阅、状态事件、关系或任务；不得将独立获取的同内容消息误合并 | PASS；decision/key 重放及冲突异常 |
| SUB-01 | 相同目标订阅独立 | 两条不同 Message 分别提出相同目标与时间时，产生两条来源各异的 Subscription 和独立计划任务，不语义合并 | PASS；两条订阅及两条独立任务 ID |
| SUB-02 | 结果可共享 | 一条实际消息可满足多条订阅；目标订阅的创建来源与消息来源不同也可满足 | PASS；外部消息满足两条订阅、两条 fulfills edge |
| SUB-03 | 提前满足与原任务 | 外部消息提前满足订阅后，原计划任务仍执行，结果仍保存并交 SA1；其匹配候选排除已满足订阅，仍检查其他活跃订阅并识别新订阅 | PASS；提前满足 A 后 A 原任务回流满足 B 并创建 C，4 条 raw/outbox |
| SUB-04 | 终态隔离 | `fail`、`cancelled`、`fulfilled` 等终态不进入活跃匹配集合，后续输入不自动改变它们；历史关系保持可查 | PASS；三种终态同时存在，后续输入 active 为空且三个事件历史不变 |
| TIME-01 | 取消、改期、迟发 | 有依据的取消写入 `cancelled`；新明确时间写入 `rescheduled` 并安排新任务；说明迟发但无新时间写 `delayed` 且不虚构日期 | PASS；旧任务返回更新、同批取消 B、迟发去除当前计划并保留历史 |
| TIME-02 | 窗口内无结果 | 当前窗口尚未结束、检索尚未实际完成，或任务仍在执行时，均不得把订阅标为业务 `fail` | PASS；窗口内完整空检索保持 pending；END 恢复早期结果仍执行最终获取 |
| TIME-03 | 窗口期满真实无结果 | 订阅期结束且约定检索确实完成、无目标消息时，写业务 `fail`，保存范围/尝试/结果摘要，并移出活跃集合 | PASS；窗口起止两次完整空检索，END 才 fail |
| ERR-01 | 获取工具或模型错误 | 网络、HTTP、工具、模型、结构化响应错误属于执行故障，保留原始错误和尝试记录，不得记业务 `fail` | PASS；HTTP503 重试、model 修复耗尽、invalid retry_at 与分析失败 |
| ERR-02 | 部分结果 | 工具给出部分消息同时出现超时或格式错误时，实际获取到的消息必须入统一入口并保留；尝试标记部分完成/故障，不得把未完成搜索判作完整无结果 | PASS；Executor 合同返回 partial 消息及 network reset，raw/outbox/attempt 持久化 |
| ERR-03 | 分析失败重试和 fail 顺序 | 消息持久化及已获结果先于分析；分析失败重试时保留原失败上下文，不得先写“完整检索无结果”的业务 fail。只有实际检索完成且分析/处理明确成功、确认无目标后才可终结 | PASS；前次结果分析未完成时后次完整空检索保持 pending；成功重试不重建 raw |
| RECOVER-01 | 任务结果落盘后崩溃 | 模拟结果消息已持久化、进程在任务/入口完成前崩溃，恢复后不丢结果、不重复生成业务 Message，任务与回流关系可恢复 | PASS；子进程 os._exit(77)，重开恢复且禁止重复 fetch |
| RECOVER-02 | SA1 ACK 丢失 | 模拟 SA1 已受理但 ACK 丢失，重投使用稳定交付标识实现接收端幂等或明确可审计的至少一次投递，不丢失且不制造重复业务记录 | PASS；真实 SA1 inbox 已提交时注入 ACK 写入异常，租约后重投仍只有一行 |
| API-01 | Claude Messages 协议 | 本地 fake HTTP 捕获请求，核对路径、headers、模型、system/messages、max_tokens 等 schema；以合法响应走完判断链路 | PASS；三协议本地 HTTP，另独立 Claude 修复往返经 service 入库 |
| API-02 | Claude 细节错误修复 | 构造可修复字段错误/结构错误响应，核对修复反馈指明字段与证据、重试次数受限、最终通过完整业务校验；不可修复时保留详细错误且不应用半成品 | PASS；HTTP schema_version 类型错误修复及 lineage 两次请求；repair 耗尽测试 |
| CLI-01 | CLI 真实运行 | 从项目对外 CLI 完成临时 DB 创建、ingest、任务查询/执行及轨迹展示；结果与直接 SQLite 查询一致 | PASS；8 次真实 subprocess 覆盖 init/ingest/process/due/run-due/deliver/show/tree，local Claude HTTP 与真实 SA1 inbox |
| TRACE-01 | 关系与状态可审计 | CLI 能显示 Message 创建订阅、Subscription 任务获得 Message、Message 满足多个订阅及延期/取消/fail 状态历史 | PASS；真实 CLI tree 展示路径、pending→fulfilled 事件及依据消息；其他状态历史由独立 Store 场景验证 |
| GOLD-01 | 未来材料及 gold 不泄漏 | gold 仅存在于评分端，不进入模型请求、系统提示、上下文、业务数据库、CLI 运行输入或日志；模型每次只可见当前消息、当前活跃订阅与当前时间，不得提前注入未来 holdout 材料或其标签 | PASS（入口隔离）；唯一 gold receipt canary 与错误 gold exit 1；捕获本地 HTTP 请求及两库 iterdump 均无 canary；最终包时间顺序另查 GOLD-02 |
| GOLD-02 | 归档 provenance 真实性 | development/holdout 分层明确；每条实际消息标为 real / derived_synthetic / engineering_synthetic，并追溯至 source archive/member/entry 和精确变换；manifest 的源归档哈希及 ZIP entry 数与现场读取一致。gold 独立于 runner 输入文件列表 | PASS；原 ZIP 哈希与计数独立复算，6 条新闻完整快照与字段逐字一致，3 条日历原始四字段及消息 t_event 一致，最终两 split 全场景回放通过 |

## 模型语义评估（与确定性流程分开）

离线模型语义评估检查模型是否按业务判据识别未来可获取信息、明确时间点/窗口和可执行目标；是否排除愿望、预测、无日期候选；是否正确判断满足、延期、迟发、取消；是否保留原文证据并输出合法结构。评分时 gold 必须与模型输入隔离。评估需报告样本数、逐项指标、错误类别、模型/协议/提示词版本、输入哈希及运行配置。

在线真实 LLM 检验单列为独立结果，记录调用时间、服务端/模型标识、协议、请求范围、费用或 token 用量（若可得）、结构错误和逐项语义评分。在线结果不替代确定性流程测试，离线回放 PASS 也不代表 LLM 质量 PASS。凭据只从既有运行环境读取，报告仅记录是否具备运行条件与脱敏后的配置标识，不复制密钥。

当前状态为在线/离线真实模型语义评估均 `NOT_RUN`。本次确定性工程验证使用固定 processor stub 和本地 HTTP 响应，实际线上 LLM 服务未调用。后续语义评估需提供具体模型、运行配置并执行独立逐项评分。

验收代理已直接用 Python `zipfile`、`hashlib` 独立复算原始 ZIP，结果与最终 manifest 一致。News ZIP SHA-256 为 `b43a3c764edb2880ae173aea8fa9c521305ad840c98606743d99d1ec2477b232`，121 个文件；逐文件 `items` 实数合计 1163，归档声明 `item_count` 合计 1161。差异来自 `2026-09-02-1900.json` 与 `2026-09-09-1900.json`，两者各声明 9、实际各含 10。Calendar ZIP SHA-256 为 `3cdf96c1e07730597898352cf58b1cfd75f112e3f1fcbbb4ee9c839fe6b7ae1f`，89 个文件；`events.json` 含 354 条。原始数量与最终消息逐条来源、gold 隔离核验均 PASS。

## 执行顺序与报告

1. 接口冻结后先映射本计划至实际模块/CLI，运行一条真实 SQLite 持久化与 ingest 冒烟，记录命令及接口版本。
2. 按持久化、订阅与状态、任务故障恢复、协议、CLI 顺序执行确定性验收。错误路径用可控注入和本地 fake HTTP，不依赖服务外部状态。
3. 独立验证 fixture provenance 与 gold 隔离，再执行离线语义评估；在线真实 LLM 检验按单独可用性状态记录。
4. 单独运行消息树完整测试集与 SA1 完整基线。最终已独立运行消息树 74 tests、7.207s、OK 与 SA1 146 tests、5.417s、OK。
5. 对每个 FAIL 报告最小复现步骤、影响数据/状态、期望与实际，并通知 lead 与对应实现 owner。修复由 owner 完成，验收代理独立复验。
6. 最终报告列 PASS/FAIL/NOT_RUN、在线与离线验证范围、fixture/gold 核验结果、命令与退出码、残余问题。不得只给笼统的“全部通过”。

## 执行命令

以下命令使用仓库实际入口。CLI 端到端验收由 unittest 内部启动独立子进程和本地 HTTP 服务，在临时目录创建运行数据库与执行器模块。模型输出上限显式设为 128。

```bash
python3 -m unittest discover -s message_tree/tests -v
python3 -m unittest discover -s demo_superagent1/tests -v
python3 -m message_tree.cli --help
python3 -m unittest message_tree.tests.test_acceptance.IndependentMessageTreeAcceptanceTests.test_cli_subprocess_ingest_process_due_execute_deliver_and_tree -v
python3 -m unittest message_tree.tests.test_acceptance.IndependentMessageTreeAcceptanceTests.test_llm_replay_gold_canary_never_reaches_request_or_business_database -v
python3 -m unittest message_tree.tests.test_acceptance.IndependentMessageTreeAcceptanceTests.test_checked_in_package_replays_every_scenario_in_both_splits -v
python3 -m message_tree.cli replay --fixtures message_tree/testdata --split development --output /tmp/message-tree-acceptance-development --mode stub
python3 -m message_tree.cli replay --fixtures message_tree/testdata --split holdout --output /tmp/message-tree-acceptance-holdout --mode stub
```

## 独立执行记录

2026-12-14 最终独立结果如下，所有数据库与接收端均位于独立临时目录。上方回放输出目录是复现示例，实际验收使用新建临时目录。

| 命令 | 结果 | 覆盖 |
| --- | --- | --- |
| `python3 -m unittest discover -s demo_superagent1/tests` | PASS，146 tests，5.417s，退出 0 | SA1 完整既有基线 |
| `python3 -m unittest discover -s message_tree/tests -v` | PASS，74 tests，7.207s，退出 0 | 29 项独立验收加 core/scheduler/delivery/model/CLI/replay/fixtures 全套，含 21 场景真实 CLI 全量回放 |
| CLI 全入口独立测试（上方精确命令） | PASS，1 test，1.223s，退出 0，最终全套再次通过 | init/ingest/process/due/run-due/deliver/show/tree、路径与状态历史、真实 SA1 接收 |
| LLM replay canary 与重复 gold 两项独立测试 | PASS，2 tests，0.709s，退出 0，最终全套再次通过 | 错误 gold 使子进程退出 1；请求和两个 SQLite 库均无 gold canary；重复答案报配置错 |
| development 实际 CLI stub 回放 | PASS，13/13 场景，0 mismatch，退出 0 | 当前分支交付包全量场景 |
| holdout 实际 CLI stub 回放 | PASS，8/8 场景，0 mismatch，退出 0 | 当前分支交付包全量场景 |
| Python 独立 ZIP 来源核验 | PASS，9/9 来源，0 字段差异，退出 0 | 6 条 real 新闻及日历 322、352、353 原始四字段、消息文本与事件时间 |
| `python3 -m compileall -q message_tree scripts/message_tree_fixtures.py scripts/message_tree_replay.py` | PASS，退出 0 | 全部新增 Python 模块语法 |

独立故障注入已验证事务第二个事件写入抛错后的整体回滚、结果落盘后子进程 `os._exit(77)` 的恢复、SA1 实际 inbox 落盘后本地 ACK 写入异常的恢复，以及第二个进程持有 scheduler 锁时的零 claim。

曾独立复现并交给 owner 修复的缺陷已复验通过。

- 即时 SA1 投递缺少 owner 参数、callback 与 adapter 调用面错配，曾中断后续分析。
- 旧任务到期返回 `rescheduled` 或 `delayed`，曾被旧任务完成逻辑覆盖为业务 `fail`。
- 同一批次任务 A 的结果取消任务 B，B 曾仍然获取。
- 前次部分结果分析尚未完成，后次完整空检索曾提前把订阅改为业务 `fail`。

静态检查后通过独立用例复现 gold 重复主键被字典折叠，重复 expected 行曾误判通过。integration owner 修复后独立复验 PASS。评估器最终 7 项回归全部通过，覆盖重复答案、任务状态差异、额外交付、缺少 gold 维度、尝试 ID 唯一性与任务归属和分析未完成。独立测试现共 29 项，新增两个 split 全部交付场景的真实 CLI 回放。有限重试用例验证 `max_attempts=2` 的两次连接故障后任务停止、订阅保持 pending、原始错误完整保留。

已按最终包 provenance 的 ZIP member/item_index 对照 6 条真实新闻，完整 source_record 与 title/body/source_name/URLs 逐字一致。日历 event_index 322、352、353 的原始 title/evidence_summary/start/source_urls 完整快照一致，消息正文与事件时间一致，变换说明保留了 synthetic 归类和获取时间处理。独立复核通过，先前发现的原始 start 覆盖及 322 摘要截断均已修复。

最终确定性验收无未关闭缺陷，23 项矩阵均 PASS。真实模型语义评估仍为 NOT_RUN，具体模型识别质量留待实际运行评分。工作区分支为 `feat/message-tree-mvp`，本次未提交或推送。
