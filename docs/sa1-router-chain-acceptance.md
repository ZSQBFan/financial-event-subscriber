# SA1 工单链与 Ready 调度独立验收

2026-12-17，分支 `feat/sa1-router-chain-ready`，基线 `6ef53da`。按[需求矩阵](sa1-router-chain-ready.md#7-验收矩阵)验收。四名 GPT-6.2 Sol 子代理分别负责链存储与 Worker 门禁、路由读取、调度接入、业务测试。主代理审阅改动，独立补充传输和恢复用例，修复集成问题并重跑。

**工程验收通过。** 基线 333/333。最终工作区 SA1 全量 373/373，耗时 12.132 秒。另将 7 个业务场景重复 15 轮，105/105，耗时 7.869 秒。后者重复使用已有测试，未计入新增用例。测试使用临时 SQLite、事件同步、假模型和模拟 HTTP。未调用外部模型，未评估实际提速、线上 Token 成本或标签质量。

## 关键证据

| 需求 | 复验结果 |
| --- | --- |
| R1 | A 在模型调用中等待，B 可先提交指向 A 的关系，C 独立完成交付。修复模型结果恰好在收集等待列表前完成时导致提前退出的问题。 |
| R2 | 待领取、逆向、同链引用和过期令牌受到拦截。重试保留首次领取顺序，刷新令牌。 |
| R3 | B 先关联 A、A 后关联 X，链位置依次为 X、A、B。独立证据、审核顺序和研究记录均有断言。 |
| R4 | 多个来源追加已结案目标后保持原判。运行中仅追加空组和队尾时冲突为 0，更新真实研究后检出 1 次冲突。 |
| R5 | 模拟 Chat 连续请求中用户消息数依次为 1、2、3。原文标记只出现在详情，已结案目标可读研究，在途目标可读原文且明确尚未建单。详情审计和引用一起提交或回滚，重启后查阅边恰好一条。 |
| R6 | 同消息同口径候选可查阅且排除 `attach`，不同口径可 `group`。独立消息能并审。链尾审核等待链首交付回执后才返回，两条消息都完成交付。 |
| R7 | 覆盖读详情后、写关联时、建单后消息结算前三处中断。失败前已提交的后继无需重新路由。超时和语义错误分别保留 `failed` 与 `needs_review` 消息状态。覆盖旧库最小提案及研究组恢复。 |
| R8 | 单消息 7 提案，消息窗口 1、倍率 2。传输并发分别设为 1 和 2，模拟传输实测峰值为 1 和 2，提案峰值为 2 和 4，每轮只交付 1 次。非法配置在恢复写入前报错。既有监听和排空测试通过。 |
| R9 | 同步入口、显式批次屏障、既有协议和修订用例通过。同步单线程审核可重访比前序更早建单的后继。 |

## 回归口径与复现

两项既有测试按需求第 3 节调整。`test_new_group_member_during_review_keeps_separate_evidence` 与 `test_router_groups_running_review_without_combining_verdicts` 先前预期仅因创建空研究组就重复审核。现在要求零冲突、无多余续审，继续验证独立证据、裁决、研究复用和交付。新增 `test_real_group_research_change_invalidates_running_review` 检查实质变化仍会触发复核。

从仓库根目录运行以下命令。第二条单独复测主代理的六项验收。

```bash
python3 -B -m unittest discover -s demo_superagent1/tests -t . -q
python3 -B -m unittest demo_superagent1.tests.test_chain_wire_recovery -v
```

实现入口见 [链存储与领取](../demo_superagent1/flow/chains.py)、[路由](../demo_superagent1/flow/routing.py)、[持久调度](../demo_superagent1/flow/scheduler.py)。复测用例见 [业务验收](../demo_superagent1/tests/test_chain_acceptance.py)、[传输和恢复](../demo_superagent1/tests/test_chain_wire_recovery.py) 和[测试索引](README.md)。
