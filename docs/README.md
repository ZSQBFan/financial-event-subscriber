# 文档与测试索引

- 日常开发从 [项目 README](../README.md) 和 [SA1 运行说明](sa1.md) 开始。
- SA1 工单链与完成即提交调度见 [需求文档](sa1-router-chain-ready.md)、[独立验收报告](sa1-router-chain-acceptance.md) 和 [官方 Flash 首轮对照回测](sa1-router-chain-flash-comparison.md)。
- 扩大样本的官方 Flash 观察见 [20 条真实消息对照](sa1-router-chain-flash-comparison-20.md)，包括效率、用量与铜产量标签过宽复用的样本复核。
- CW 同文章顺序、恢复屏障、按需工具与有限真实回放结果见 [文章级串行调度验收](sa1-cw-serial-acceptance.md)。
- 第一版消息树的设计讨论、订阅生命周期和 MVP 参考，见 [归档的设计讨论记录](archive/message-tree/design-discussion.md)。
- 消息树的当前入口、新订阅发现（discovery）→ 已有订阅匹配（matching）两阶段、完成即提交和历史补匹配边界见 [运行说明](message-tree-mvp.md)，五类动作、候选吸收、仅引文证据、模型配置与增量续审见 [模型说明](message-tree-model.md)，持久化和 Python 接口见 [契约](message-tree-contracts.md)。
- 消息树样例的来源与隔离规则见 [夹具说明](message-tree-fixtures.md)，历史 MVP 验收结果见 [归档的初版验收报告](archive/message-tree/acceptance-2026-12-14.md)。
- 软件发布和未发布的开发变化见 [变更日志](../CHANGELOG.md)。
- 确认实际样例包及清单格式，见 [夹具说明](../demo_superagent1/testdata/README.md)。
- 评分口径、样例包原则与历次成绩，见 [SA1 Tagging Benchmark v0.3](sa1-tagging-benchmark.md)。
- 旧版本、历史实验及复现说明，见 [归档索引](sa1-legacy-archive.md)。

## 当前脚本与测试

在仓库根目录运行以下命令，分别验证共享基础组件、SA1、消息树和跨模块兼容性。

```bash
python3 -B -m unittest discover -s fes_shared/tests -t .
python3 -B -m unittest discover -s demo_superagent1/tests -t .
python3 -B -m unittest discover -s message_tree/tests -t .
python3 -B -m unittest discover -s tests
```

| 路径 | 用途 |
| --- | --- |
| [fes_shared/tests/test_client.py](../fes_shared/tests/test_client.py) | 验证共享模型传输、三种协议适配和响应归一化 |
| [fes_shared/tests/test_primitives.py](../fes_shared/tests/test_primitives.py) | 验证字段补丁、路径边界、对话历史及旧 SA1 导入兼容 |
| [fes_shared/tests/test_routing.py](../fes_shared/tests/test_routing.py) | 验证显式参数、环节环境变量、全局默认值及密钥隔离的优先级 |
| [fes_shared/tests/test_engine.py](../fes_shared/tests/test_engine.py) | 验证调用方驱动的修订步骤、预算、失败分类及快照恢复 |
| [fes_shared/tests/test_acceptance.py](../fes_shared/tests/test_acceptance.py) | 验证共享模型组件可在不加载 SA1 业务模块时独立导入 |
| [fes_shared/tests/test_quotes.py](../fes_shared/tests/test_quotes.py) | 验证共享引文定位、词语与数字边界、重复原文及有限等价唯一性 |
| [sa1_replay.py](../scripts/sa1_replay.py) | 检查输入和清单，使用纯对象模式按批回放 |
| [test_replay.py](../demo_superagent1/tests/test_replay.py) | 验证清单、独立回放、配置覆盖、对象目录与交接 |
| [test_object_pipeline.py](../demo_superagent1/tests/test_object_pipeline.py) | 验证目录工具、原文查询、证据校验、审核及目录重组 |
| [test_object_store.py](../demo_superagent1/tests/test_object_store.py) | 验证对象关系、存储和查询 |
| [test_durable_pipeline.py](../demo_superagent1/tests/test_durable_pipeline.py) | 验证纯对象调度、并发到达、故障恢复及交接幂等 |
| [test_dual_pipeline_integration.py](../demo_superagent1/tests/test_dual_pipeline_integration.py)、[test_dual_batch_barrier.py](../demo_superagent1/tests/test_dual_batch_barrier.py) | 验证 typed AW/CW 从Tagger入队到最终交付、legacy混合路由、重启及batch_ordered屏障 |
| [test_dual_worker_contract.py](../demo_superagent1/tests/test_dual_worker_contract.py)、[test_dual_final_gate.py](../demo_superagent1/tests/test_dual_final_gate.py) | 验证AW/CW字段隔离、逐字证据、范围/别名/目录冲突与reject零副作用原子提交 |
| [test_dual_intake.py](../demo_superagent1/tests/test_dual_intake.py)、[test_dual_model_roles.py](../demo_superagent1/tests/test_dual_model_roles.py) | 验证Tagger路径到typed票据映射、AW/CW提示词/输出隔离与CW完整目录上下文 |
| [test_dual_aw_validation_repair.py](../demo_superagent1/tests/test_dual_aw_validation_repair.py) | 验证AW临时对象正式ID映射、结构反馈续聊上限及传输错误不重试 |
| [test_dual_aw_binding.py](../demo_superagent1/tests/test_dual_aw_binding.py)、[test_dual_aw_limits.py](../demo_superagent1/tests/test_dual_aw_limits.py) | 验证CW临时创建与文章路径绑定、合法前缀位置、重复请求终止、重启调用预算 |
| [test_dual_cw_review.py](../demo_superagent1/tests/test_dual_cw_review.py) | 验证CW快照校验、目录输出结构修订、工具审计与禁止无证据外引 |
| [test_dual_handoff.py](../demo_superagent1/tests/test_dual_handoff.py)、[test_review_dual_entry.py](../demo_superagent1/tests/test_review_dual_entry.py) | 验证typed终态阻塞、legacy/typed混合交接及ReviewCoordinator单事务入口 |
| [test_cw_routing.py](../demo_superagent1/tests/test_cw_routing.py)、[test_dual_cw_tools.py](../demo_superagent1/tests/test_dual_cw_tools.py) | 验证CW必经语义路由、候选role过滤、读取权限、关联链与目录快照校验 |
| [test_dual_scheduler.py](../demo_superagent1/tests/test_dual_scheduler.py)、[test_dual_stale_rereview.py](../demo_superagent1/tests/test_dual_stale_rereview.py) | 验证typed持久队列、全局模型槽、目录锁、依赖恢复、显式重试和有界stale re-review |
| [test_cw_article_serial.py](../demo_superagent1/tests/test_cw_article_serial.py) | 验证同文章路径串行、跨文章并行、终态屏障释放、恢复 owner 优先，以及 ready/batch 首次审核读取前序正式目录与来源 |
| [test_typed_route_recovery.py](../demo_superagent1/tests/test_typed_route_recovery.py)、[test_config_dual_concurrency.py](../demo_superagent1/tests/test_config_dual_concurrency.py) | 验证重启后typed路由不产生ghost ticket，以及共享模型并发上限和显式CLI覆盖优先级 |
| [test_review_tree_changes.py](../demo_superagent1/tests/test_review_tree_changes.py) | [预置多层目录](../demo_superagent1/testdata/review_trees/README.md)的离线回归与分树验收，核对定义、别名、同名、多父、兄弟与迁移冲突 |
| [test_review_tree_workflows.py](../demo_superagent1/tests/test_review_tree_workflows.py) | 离线验证在审工单成组、驳回后跨树复用和交付 |
| [test_review_scope.py](../demo_superagent1/tests/test_review_scope.py) | 验证 Worker 默认视图、跨树查询命中和查空、快照依赖与恢复 |
| [test_worker_dispatch.py](../demo_superagent1/tests/test_worker_dispatch.py) | 验证动态根、缺父级投票、详情关联双向读取、防饥饿和软避让，以及同消息、同组互斥 |
| [test_worker_ready_pipeline.py](../demo_superagent1/tests/test_worker_ready_pipeline.py) | 验证慢工单让出提交机会、FIFO 回退和批量审核返回顺序 |
| [test_suggested_parents.py](../demo_superagent1/tests/test_suggested_parents.py) | 验证 Tagger 仅建议本轮可见父级、允许导航分组和顶层候选 |
| [test_router_links.py](../demo_superagent1/tests/test_router_links.py) | 验证 Router 详情关联的 schema、随建单持久化、幂等及摘要读取边界 |
| [test_chain_store.py](../demo_superagent1/tests/test_chain_store.py) | 验证工单链登记、顺序、追加、令牌、旧库及审核门禁 |
| [test_chain_routing.py](../demo_superagent1/tests/test_chain_routing.py) | 验证提案池候选、分级读取、合法动作及路由上下文隔离 |
| [test_chain_scheduler.py](../demo_superagent1/tests/test_chain_scheduler.py) | 验证 Router 并发配置及实际请求槽计数 |
| [test_chain_acceptance.py](../demo_superagent1/tests/test_chain_acceptance.py) | 经持久化入口验证并行推理、动态链、跨消息派单、交付及失败恢复 |
| [test_chain_wire_recovery.py](../demo_superagent1/tests/test_chain_wire_recovery.py) | 经模拟 HTTP 验证概要到详情的连续读取、详情关系持久化及建单后中断恢复 |
| [test_inspection_review.py](../demo_superagent1/tests/test_inspection_review.py) | 验证详情关联工单的最终可用对象进入初审或增量复核，以及独立保留和显式复用 |
| [test_inspection_pipeline.py](../demo_superagent1/tests/test_inspection_pipeline.py) | 经真实流水线和模拟 HTTP 验证详情关联仍可并发、双向结果复核、显式复用或独立保留，以及重开库与入队幂等 |
| [test_tools.py](../demo_superagent1/tests/test_tools.py) | 用模拟响应验证联网工具的参数、派发和失败处理 |
| [test_transport_retry.py](../demo_superagent1/tests/test_transport_retry.py) | 用模拟响应验证模型与工具调用的重试、并发和用量记录 |
| [test_fixtures.py](../demo_superagent1/tests/test_fixtures.py) | 验证统一样例包的清单、来源、引文和关键标签边界 |
| [test_output_repair.py](../demo_superagent1/tests/test_output_repair.py) | 验证模型输出的字段级修复 |
| [test_prompts.py](../demo_superagent1/tests/test_prompts.py) | 验证提示词独立编辑、请求级重读及 Worker 共享规则和修复拼装 |
| [test_pending_group_review.py](../demo_superagent1/tests/test_pending_group_review.py) | 验证同组依次审核、共享资料与独立判决，以及结案续审的时间窗和幂等性 |
| [test_pending_tagger.py](../demo_superagent1/tests/test_pending_tagger.py) | 验证 Tagger 双空复查、候选修复和引文唯一匹配 |
| [test_pending_worker_repairs.py](../demo_superagent1/tests/test_pending_worker_repairs.py) | 验证 Worker 补丁及整稿的允许修改路径、越界改动与删除校验 |
| [test_prompt_audit.py](../demo_superagent1/tests/test_prompt_audit.py) | 核对提示词对对象粒度、证据补充及格式错误定位的要求 |
| [test_shared_intake.py](../demo_superagent1/tests/test_shared_intake.py) | 验证 Tagger 初始结果及复查接入共享修订逻辑 |
| [test_shared_route.py](../demo_superagent1/tests/test_shared_route.py) | 验证 Router 与共享环节模型路由的兼容接入 |
| [test_shared_review.py](../demo_superagent1/tests/test_shared_review.py) | 验证 Worker 审核和替代研究使用共享修订会话及恢复状态 |
| [test_worker_replacement.py](../demo_superagent1/tests/test_worker_replacement.py) | 验证对象提案驳回后的替代标签研究流程 |
| [test_worker_evidence_reuse.py](../demo_superagent1/tests/test_worker_evidence_reuse.py) | 验证复用已有对象时沿用 Tagger 已提交引文及省略额外 citations |
| [test_repair_transport.py](../demo_superagent1/tests/test_repair_transport.py) | 验证三协议原生续聊、可见回复和工具配对、旧检查点恢复、并发隔离与新任务独立上下文 |
| [test_tag_route_repair.py](../demo_superagent1/tests/test_tag_route_repair.py) | 验证 Tagger 整稿兼容和 Router 字段补丁及上一轮结果传递 |
| [test_worker_conversation.py](../demo_superagent1/tests/test_worker_conversation.py) | 验证 Worker 对话快照落盘恢复与替代阶段修订续聊 |
| [SA1 test_repair_acceptance.py](../demo_superagent1/tests/test_repair_acceptance.py) | 独立验证三协议多轮修订、整稿允许差异、越界/删除反馈和新任务隔离 |
| [message_tree_replay.py](../scripts/message_tree_replay.py) | 从消息树 CLI 同等入口运行独立场景回放 |
| [message_tree_fixtures.py](../scripts/message_tree_fixtures.py) | 构建与校验消息树时序样例包 |
| [消息树 test_model.py](../message_tree/tests/test_model.py) | 验证模型配置、三协议 HTTP、字段反馈、引文和修订耗尽 |
| [test_discovery_matching.py](../message_tree/tests/test_discovery_matching.py) | 验证独立 discovery/matching 输入、候选编号及未吸收候选合并 |
| [test_tree_field_repair.py](../message_tree/tests/test_tree_field_repair.py) | 验证字段增改与精确删除、关联证据/时间字段授权、整稿差异及 regenerate |
| [test_quote_evidence.py](../message_tree/tests/test_quote_evidence.py) | 验证 quote-only 证据、标题/正文定位、有限等价、旧字段精确删除和历史 JSON 读回 |
| [消息树 test_shared_intake.py](../message_tree/tests/test_shared_intake.py) | 验证 Message Tree 使用共享修订会话保留草稿并传递字段反馈 |
| [消息树 test_repair_acceptance.py](../message_tree/tests/test_repair_acceptance.py) | 独立验证三协议完整前缀、连续修订、整稿限制和新消息隔离 |
| [test_core.py](../message_tree/tests/test_core.py) | 验证原文持久化、决策原子性、获取独立性与订阅状态 |
| [test_discovery_store.py](../message_tree/tests/test_discovery_store.py) | 验证订阅增量、五类动作、时间任务变更、无变动关系和旧状态兼容 |
| [test_scheduler.py](../message_tree/tests/test_scheduler.py) | 验证到期执行、窗口、获取错误、部分结果与重启恢复 |
| [test_delivery.py](../message_tree/tests/test_delivery.py) | 验证持久投递和 SA1 接收幂等 |
| [test_mt_compatibility.py](../tests/test_mt_compatibility.py) | 验证消息树独立投递、共享收件箱初始化和 SA1 实际消费 |
| [test_fifo.py](../message_tree/tests/test_fifo.py) | 验证消息树完成即提交、发现阶段后读取最新清单及增量续审，沿用历史文件名 |
| [test_parallel_acceptance.py](../message_tree/tests/test_parallel_acceptance.py) | 通过 CLI 和本地 HTTP 验证在途请求上限、待处理窗口、乱序提交及增量续审 |
| [消息树 test_cli.py](../message_tree/tests/test_cli.py) | 验证 CLI 入口、分析修订及消息树查询 |
| [消息树 test_replay.py](../message_tree/tests/test_replay.py) | 验证时序回放、评分输入隔离及报告 |
| [消息树 test_fixtures.py](../message_tree/tests/test_fixtures.py) | 验证 development/holdout 样例、来源和预期数据 |
| [test_acceptance.py](../message_tree/tests/test_acceptance.py) | 历史 MVP 独立验收入口，覆盖持久化、故障恢复、真实 CLI、本地 HTTP 和 gold 隔离 |

消息树测试集中在 [message_tree/tests/](../message_tree/tests/)，涵盖模型协议与修订、持久化、订阅状态、任务恢复、投递、CLI、时序回放及独立验收。模型判断质量与确定性工程验证分别报告，固定响应的流程测试不作为真实模型语义成绩。
