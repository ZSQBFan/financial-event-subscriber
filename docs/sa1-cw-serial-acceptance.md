# CW 文章级串行调度验收

## 本轮范围

本轮按文章内的持久路径顺序组织 CWRouter、CWWorker 和 AW，不增加程序生成相邻关系候选的模块，保留现有工单、目录与文章审核职责。工作分支为 `feat/sa1-dual-worker`，共享工作区既有修改全部保留，未提交、未合并、未推送。

## 实现与业务边界

- 同路径内，后一张 CW 在前张 CW 的 provisional 结果持久化后继续。跨路径时，后一路径等待前一路径的 AW Final Gate 提交或失败，再开始审核并读取当时的正式目录。
- 文章路径按 AW 的持久登记顺序推进。恢复时优先完成已有屏障的在途 AW，提交或失败时原子释放屏障。恢复兼容旧库的终态残留标记，避免显式失败重试与后一路径相互等待。
- 显式批次保留初始 Router 预排，等待所有初始路由完成后再开放 Worker。Worker 始终遵守文章顺序，AW_CHILD_CW 不重开初始批次屏障。
- 不同文章仍可并行。实际目录端点、名称、别名与请求身份冲突保持硬互斥。共同祖先根与 attach/group 研究关系影响软优先级，防饥饿机制沿用现有实现。
- CWRouter 与 CWWorker 默认收到标题、消息标识、可选来源及当前请求引文，原消息通过工具按需读取。Router 新增 `lookup_cw_catalog_objects`，专门查询正式目录定义与范围，原有 `search_cw_tickets` 继续检索研究工单，返回的信息用途不同。
- 本轮没有接入联网搜索或网页抓取。CWWorker 继续使用现有冻结正式目录及研究链只读工具，所有目录写入仍经 Final Gate。

这次保留逐票调用与检查点，没有建立跨票共享模型会话或共享临时目录图。同路径的前序 provisional 对象不会自动进入正式 `object_index`。跨路径正式提交后的可见性已通过生产入口验证。

## 离线验收

新增的文章级调度专项使用真实 `DualTicketStore` 和文件 SQLite 流水线，覆盖同文路径顺序、跨文并行、后续 AW 不抢占、已有 owner 恢复优先、失败释放、显式重试以及 ready/batch 两种入口的正式目录与来源可见性。派生根软排序、研究关联软排序、实际端点硬锁另由调度专项覆盖。

独立复核补出一个恢复死锁。前序 AW 曾领取后失败，后续 AW 已持有屏障，此时显式重试前序 AW，会恢复两个非终态 owner。红测在旧逻辑下得到空就绪集，修复后保留后续在途 owner，前序重试等待其结算。终态释放与旧快照兼容均纳入最终回归。

最终文章级专项 11/11 通过，全仓 1,111/1,111 通过，退出码为 0。`git diff --check` 与暂存区空白检查通过，暂存区保持为空。全仓测试输出含既有的预期失败场景摘要和 `ReplayConfigurationError: single-message: gold keys mismatch` 诊断，unittest 最终状态为 OK。

复跑命令如下。

```bash
python -m unittest -q demo_superagent1.tests.test_cw_article_serial
python -m unittest discover -s . -t . -p 'test*.py' -q
git diff --check
```

## 有限真实回放

从既有标准真实样本中选择 5 条独立消息，分成三个初始小批次。仅对 `real-market-10` 做一次独立空库重试。下表各行使用各自独立数据库，重试与初始运行分开计数。

| 运行 | 消息 | 有效交付 | 目录对象 | 文章路径 | 持久目录边 | HTTP 请求 | Token |
|---|---|---|---|---|---|---|---|
| 基础小批次 | real-market-12、real-market-01 | 2/2 | 5 | 5 | 0 | 19 | 54,422 |
| 关系小批次 | real-market-10、real-market-05 | 1/2 | 1 | 1 | 0 | 9 | 24,898 |
| 独立空库重试 | real-market-10 | 1/1 | 1 | 1 | 0 | 4 | 9,874 |
| 复杂主体样本 | real-c-04 | 1/1 | 5 | 3 | 1 | 19 | 70,359 |

初始样本有 4/5 有效交付，独立重试后 5 条均有成功运行证据。合计 6 次消息输入、51 次物理 HTTP 请求、159,553 Token。所有请求 HTTP 200，全部数据库完整性检查通过且外键错误为 0。逐消息核验包括 `messages.status=tagged`、AW 全部 COMMITTED、最新 handoff ready 且 unresolved 为空、delivery delivered，以及源端与接收端完整 JSON 相等。

`real-market-10` 首次失败为模型把终末对象重复声明到 `placement.new_nodes`，触发现有唯一临时引用与重复目录项校验。独立空库重试成功，初始失败保留在原库。该结果不等于原失败数据库已恢复，也不代表这一类模型结构错误已完全消失。

请求按本机测试配置使用官方 `https://api.deepseek.com`、`deepseek-chat`、OpenAI Chat、`reasoning_effort=none`。51 次响应的 `reported_model` 均为 `deepseek-flash`。本轮没有做耗时或质量 A/B，也没有据此宣称配置名称完全相同。

真实回放在最后补出的终态屏障释放修复之前完成。该恢复修复由可复现的离线红绿测试验证，未追加全量付费回放。

## 实际目录树与质量判断

复杂主体样本形成一条持久目录边，父节点是 Amazon，子节点是 Talen data center。CW 以 Amazon 的范围包含数据中心投资业务与设施，以及原文记载数据中心已出售给 Amazon 为依据，返回 `placement.parent_ids` 和对应 `scope_inclusion` 审核。后一路径首次 CW 的正式目录已经包含前一路径提交的 Amazon 与 Susquehanna nuclear power plant，前一路径的 CW 快照为空，证明跨路径目录可见性已经生效。

本轮产生的文章路径分别为 Amazon 单节点、Susquehanna nuclear power plant 单节点，以及 Talen、Talen data center、behind-the-meter arrangement 三节点路径。文章链顺序与目录边独立保存。

这条目录边有公司设施包含的解释依据，同时还存在质量疑点。Amazon 的定义混入了本篇投资事件，Talen data center 带有历史所有者命名，behind-the-meter arrangement 的定义也绑定具体交易。树建立的工程链路已可观察，长期目录稳定性仍需单独评价，边数增加不作为语义质量通过标准。

现阶段继续保留不生成程序相邻候选的方案。有限样本已能发现并提交关系，尚不足以判断目录边召回率，也不足以证明同路径临时对象可见性问题已全面解决。

## 证据位置

- 机器审计汇总保存于 [audit.json](../artifacts/sa1-cw-serial-20261223/audit.json)。该路径属于本地运行产物，可能被 Git 忽略。
- 基础小批次保存在 `/tmp/sa1-cw-serial-smoke-20261223-2200`。
- 关系小批次保存在 `/tmp/sa1-cw-serial-multipath-20261223-2210`。
- 独立重试保存在 `/tmp/sa1-cw-serial-market10-retry-20261223-2215`。
- 复杂主体样本保存在 `/tmp/sa1-cw-serial-c04-20261223-2217`。
- 各运行目录包含输入、清单、业务库、接收端库与模型审计旁库。临时目录未纳入 Git，不作为长期唯一证据。
