# SA1 Worker 架构失败复盘与改进建议

## 1. 结论摘要

SA1 当前的双职责 Worker 已经把文章路径判断和目录边判断拆开，AW、CW、Router/Coordinator、Final Gate 的边界也有明确契约。离线工程测试覆盖了设备主体、后建父级、CDU 与歧管并列、冷板与耐压测试并列、合理目录边、`edge_checks`、路径隔离和恢复幂等，相关套件保持全绿。

真实回放仍暴露出四个结构性缺口。

1. **文章路径完整性没有闭环。** Tagger 漏掉设备主体或中层节点后，`build_typed_path_work()` 只能照着已有 path 建工单，AW 只会处理待解析前缀或显式冲突，遗漏节点没有进入任何工单。
2. **父级详情的“已展示”和“已登记”分离。** 真实回放中，完整父级已经出现在输入上下文，程序却没有登记到 `full_detail_reads`。后续校验把它当成未读，修订轮又重复同一个错误。
3. **目录边候选没有闭合。** CW 能证明“覆盖成立但关系不成立”，也能用 `edge_checks` 记录有意不建的边。对于合理边，当前流程依赖模型主动提出 placement，缺少候选边全集和“每个候选必须 build 或 no-edge”的最终闭环，因此会出现文章路径成立、对象已创建、合理父边仍漏建。
4. **失败反馈与调度预算之间缺少语义去重。** 外引守卫、`reparent.child_id`、重复 `new_nodes` 等格式反馈已经变得精确，但模型连续提交同一种语义错误时，系统仍会消耗修订轮和付费请求，最终把局部失败放大成整批失败。双职责版本已改善失败隔离，仍需阻止同错重唤醒。

推荐顺序是先补文章路径完整性和父级详情登记，再补目录候选闭环，随后加入语义错误去重和停机条件，最后用新保留样本验证业务质量。双职责拆分本身保留，当前证据支持低侵入地补控制面和 Final Gate，而不是重新合并两个 Worker。

## 2. 证据与范围

本复盘依据以下材料。

- `docs/sa1-dual-worker-requirements.md` 的双职责边界、状态机、`edge_checks`、九次 AW 调用上限和验收矩阵。
- `docs/sa1-tag-paths-acceptance.md` 的历史真实回放、Worker 质量修订回放和 B/C/D 修订回放。
- `demo_superagent1/flow/dual_intake.py`、`path_review.py`、`dual_final_gate.py`、`review_scope.py`、`dual_scheduler.py`、`edge_review.py`、`review.py`。
- `demo_superagent1/prompts/object-tagging-prompt.txt`、`object-tagging-output.txt`、`aw-prompt.txt`、`cw-prompt.txt`、`worker-object-intro.txt`、`worker-review-rules.txt`、`worker-rewrite-suffix.txt`。
- `demo_superagent1/tests/test_dual_intake.py`、`test_paths_acceptance.py`、`test_worker_ancestor_evidence.py`、`test_dual_model_roles.py`、`test_dual_cw_review.py`、`test_semantic_review.py`、`test_dual_aw_limits.py`、`test_dual_batch_barrier.py`。
- 2026-12-20 八条样本的只读路径审计，以及 2026-12-21 B/C/D Flash 回放。

当前工作区为 `feat/sa1-dual-worker`，存在用户和协作者的未提交改动。本报告只新增文档，不清理、覆盖、重置、提交或合并其他改动。

## 3. 失败矩阵

| 编号 | 失败表现 | 直接证据 | 根因归属 | 影响 |
|---|---|---|---|---|
| F1 | 设备主体遗漏 | `path-h` 最终只挂“英伟达”，未展开“英伟达 GPU 架构” | Tagger 输出不完整，后续 intake 没有缺失节点发现机制 | 文章覆盖和订阅入口漏收 |
| F2 | 已有上级漏挂 | `path-a` 只保存“英伟达 GPU 架构 → Hopper 架构”，公司层消失 | AW 默认沿用已有前缀，但没有检查输入 path 是否已经丢级 | 同一对象的多篇消息无法形成完整链 |
| F3 | 中层节点被当作背景 | `path-b` 中产业研发投入和 GPU 架构研发投入被驳回 | AW 只看到当前候选 path，没有独立的“原文支持节点清单” | 三级路径退化为末端或孤立对象 |
| F4 | CDU、歧管、冷板、耐压测试关系误判 | CDU 共同入口通过，冷板/测试与设备主体的范围关系仍出现冲突 | 文章路径和目录边分离后，边候选生成仍依赖模型主动发现 | 目录边误挂或合理边漏建 |
| F5 | 后建父级回查重复失败 | 两张真实失败工单的完整父级已展示，旧程序未登记 `full_detail_reads`，六次续轮重复同错 | 运行时上下文与证据登记表不一致 | 修订轮浪费，局部失败耗尽预算 |
| F6 | 合理目录边漏建 | 文章路径保存，对象已存在，但没有 placement，也没有针对候选边的 `edge_checks` | 没有候选边全集和最终边闭合断言 | 目录树稀疏，后续查询只能依赖文章直挂 |
| F7 | 路径结构错误反复出现 | 自指、同一 child 同时 `parent_ids` 与 `reparent`、缺 `reparent.child_id`、重复 `new_nodes` | 反馈已经精确，但修订会话缺少同错指纹和可终止条件 | 失败请求增加，旧版本曾拖累整批交付 |
| F8 | Final Gate 证据丢失 | 旧 `dual_final_gate.py` 对 create/reuse/merge 清除 source/quote/reason，后续 `path_review.py` 要求这些字段 | 候选归一化时丢失 AW 证据 | 结构合法的结果在终审阶段失败 |
| F9 | 外引守卫放大失败 | `worker-quality` 回放 20/20 intake 但 0/20 交付，7 条因外引不可核验 | 外引是可选能力，却曾作为默认闭环门槛，失败后修订路径不完整 | 质量守卫从局部证据问题扩大为全局阻塞 |
| F10 | 调度重复唤醒 | 一张 AW 工单曾出现 300 次调用，2,772 次 HTTP 尝试，20 条消息均未交付 | 逻辑请求、传输重试、结构修订和恢复唤醒缺少统一语义账本 | 成本、耗时和缓存统计失真 |

## 4. 逐项根因分析

### F1 设备主体遗漏

#### 具体情况

`path-h` 的原文是“英伟达披露新一轮 GPU 架构的研发预算，未公布具体型号”。审计结果只保存了“英伟达”。“未公布具体型号”约束的是继续细分到具体型号或 Hopper，它没有抹掉公司到 GPU 架构的原文支持。

#### 根因

Tagger 是路径节点的唯一入口。`dual_intake.py:174-200` 的 `build_typed_path_work()` 只映射已经产出的 path。`dual_intake.py:94-127` 只检查 path 内已有对象的状态、父级缺失和名称冲突，未检查原文中是否存在“候选路径少了一个可跟踪主体”的情况。

AW 的默认策略是保留已有有效前缀，只处理待解析或有明确冲突的前缀。这条策略可以保护已经提交的路径，却没有输入“疑似漏级”时的审查入口。

#### 可选方案

**方案 A，推荐，增加低侵入的路径完整性预检。**

- 在 Tagger 输出进入 `build_typed_path_work()` 前，生成 `path_completeness_candidates`。
- 候选只来自当前消息的连续引文、已知对象目录命中和显式并列结构，不自动创建对象。
- 对“已命中公司，正文又明确命中产品族或技术类别”的情况生成结构化补审项，交给 AW 复核。
- AW 只需返回 `keep_path_nodes`、`add_path_node` 或 `evidence_insufficient`，最终仍由现有 path validator 和 Final Gate 提交。

**方案 B，修改 Tagger 提示词并增加一次受限复查。**

- 首轮保持现有输出。
- 只在路径层级计数异常、主体词和具体对象同时出现、或并列节点被压成单链时触发结构复查。
- 复查只允许修正 `paths`，不允许重新搜索目录和改动 catalog request。

**方案 C，完全依赖 AW。**

- 将原文全文和 Tagger 路径交给 AW，要求 AW 主动寻找遗漏节点。
- 实现成本最低，但模型每轮承担更多开放式判断，回放稳定性和 Token 成本更难控制。

推荐 A+B。A 提供确定性候选，B 负责语义裁决，C 作为兼容兜底，不作为主要门禁。

### F2 已有上级漏挂

#### 具体情况

`path-a` 的原文是“英伟达公布了旗下 GPU 架构的维护安排。其中，Hopper 架构将延长支持周期”。最终只保存“英伟达 GPU 架构 → Hopper 架构”，漏掉有原文证据的公司层。

#### 根因

这里的对象本身已经存在，问题发生在 Tagger path 形成阶段。Worker 的“已有正式 ID 且有当前引文时默认保留”规则只保护传入的前缀。它没有能力恢复已经从数组中删除的前缀。

#### 可选方案

- 复用 F1 的 `path_completeness_candidates`，将公司层作为“原文支持但 path 未携带”的候选。
- 为每个路径记录 `source_node_mentions`，保存候选对象、连续引文、候选位置和是否已进入 path。
- Final Gate 要求 `source_node_mentions` 中被判为 `supported` 的节点必须出现在某一条文章路径，或者有 `evidence_insufficient` 的明确记录。

推荐把 F1、F2 合并成同一条路径完整性协议，避免分别维护“设备主体漏挂”和“已有上级漏挂”两套规则。

### F3 中层节点被当作背景

#### 具体情况

历史回放中的 `path-b` 曾包含“半导体产业研发投入 → 英伟达 GPU 架构研发投入 → Hopper”。Worker 把前两级判为背景或过渡描述。独立审计又发现 `path-h` 的“未公布具体型号”被错误解释为不得保留 GPU 架构层。

#### 根因

AW 同时承担末端适用性和已有前缀替换判断。提示词要求保留中层，但输入中没有机器可核验的“原文支持层级表”。当模型把“背景”与“稳定主体”混淆时，validator 只能检查字段和引文格式，无法判断一个稳定对象是否被错误降级为背景。

#### 可选方案

- 让 Tagger 输出每个节点的 `node_role`，取值为 `subject`、`product_family`、`specific_object`、`metric_or_event`、`background_only`。这属于路径证据元数据，不改变对外 tag 结构。
- AW 只对 `background_only` 节点给出显式驳回理由，且驳回已有节点须提供 source、quote、reason。
- 增加“原文支持父级、末端也支持”的 Final Gate 断言，驳回父级时要求 `evidence_insufficient` 或冲突证据落库。

推荐先采用不改变公开 JSON 的内部 ledger 字段，等新保留样本证明稳定后再考虑升级协议。

### F4 CDU、歧管、冷板和耐压测试

#### 具体情况

CDU 五条共同入口已经达到 5/5，冷板 `path-e` 被排除，说明并列路径分流已经基本生效。仍有两类问题。

- CDU 定义排除泵，但历史结果出现“CDU → 冗余泵”子级。
- “服务器液冷冷板 → 服务器液冷冷板耐压测试”形成了中层路径，但父定义对独立部件的排除范围和测试对象的持续跟踪范围仍有冲突。

#### 根因

文章路径和目录边的分离已经写入需求和提示词，但目录候选仍由模型从有限的 placement 上下文主动提出。父级定义、排除项、子级定义和关系类型没有在一个候选边表中统一呈现。

#### 可选方案

- 文章层继续保留并列路径，`path_adjustments` 负责拆链。
- 目录层为每个可能边建立候选记录，至少包含 `child_id`、`parent_id`、`scope_supported`、`relation_supported`、`exclusion_conflict` 和 `candidate_source`。
- CW 对每个候选必须提交 `placement` 或 `edge_checks`。已有错误边使用 `withdrawn_edges`。
- 对测试对象增加稳定的范围模板，明确“测试对象是否独立可订阅”和“设备父级是否覆盖测试对象”，两项分别判断。

推荐先做候选闭环和 Final Gate 断言，测试对象模板作为后续目录数据治理工作。这样可以先保证理由可追溯，再逐步修正历史定义。

### F5 后建父级回查

#### 具体情况

2026-12-21 回放中，两张终态失败工单的完整父级已经展示在原始请求里，旧程序没有登记读取记录。后续六次续轮都没有提供模型要求的工具，最终重复同一个错误。历史错误表现为“未读取非建议父级完整详情”，实际问题是证据登记缺失。

#### 根因

`review_scope.py:153-182` 只把特定读取路径写入 `full_detail_reads`。输入上下文中已经完整展示的父级详情没有统一登记接口。`validate_new_parent_scope()` 依据登记表判断是否读过，导致“上下文有证据”和“审计表无证据”出现分叉。

#### 可选方案

**方案 A，推荐，统一详情来源登记。**

- 为每个完整对象详情生成 `detail_receipt`，字段包括 object_id、snapshot_id、source、field set、content hash。
- 详情来自初始上下文、`object_details` 工具或恢复快照时，都调用同一个登记函数。
- `validate_new_parent_scope()` 只检查 receipt 的 snapshot、字段集和内容 hash，不再区分“输入展示”和“工具读取”。

**方案 B，缺登记时自动回填。**

- Final Gate 从冻结上下文解析已完整展示的对象详情，自动补写 receipt。
- 需要严格定义“完整详情”的字段集合，解析失败时走结构化反馈。

**方案 C，放宽校验。**

- 只要有名称、定义和范围文本就视为读过。
- 成本最低，但审计强度下降，容易把摘要误当完整详情。

推荐 A，B 作为兼容旧快照的迁移路径，C 不纳入最终方案。

### F6 合理目录边漏建

#### 具体情况

部分回放已经保存了文章路径和对象，却没有保存合理的父子边。当前 `edge_checks` 只在模型明确提交某个候选边时有记录，模型从未提出的合理边没有进入审计范围。

#### 根因

当前流程有“写入边必须有 `edge_reviews`”的约束，却缺少“候选边集合必须完整”的约束。`dual_final_gate.py:241-257` 对正式引用和 reviewed edge 做 drift 检查，但没有比较候选边全集。于是“模型没提边”和“模型审查后决定不建边”在数据库中都表现为空。

#### 可选方案

- Router/Coordinator 根据 `suggested_parent_ids`、已有直接父级、`placement_objects`、同树共同祖先和显式 catalog request 生成 `edge_candidates`。
- CW 对候选逐边输出 `build_edge` 或 `no_edge`。
- Final Gate 断言每个候选都落在 `placement`、`withdrawn_edges` 或 `edge_checks` 之一，三者互斥。
- 对没有可靠候选的对象记录 `candidate_source=[]`，避免把“没有候选”误记成“漏审”。

推荐先覆盖直接父级和显式 `suggested_parent_ids`，再扩展到共同祖先。共同祖先只作为候选来源，仍需 CW 独立证明永久包含或组成关系。

### F7 结构错误反复出现

#### 具体情况

历史版本出现自指、同一 child 同时使用 `parent_ids` 和 `reparent`、重复 `new_nodes`、缺少 `reparent.child_id`。D 修订已把反馈指向具体 JSON Pointer，真实回放证明模型可以据此完成修订，但重复结构错误仍会发生。

#### 根因

结构反馈是字段级的，调度器却把每一轮视为新的普通修订，没有记录“相同候选在相同上下文下已经收到相同语义错误”。因此同一错误可以跨修订、恢复和重试路径再次触发。

#### 可选方案

- 计算 `semantic_error_fingerprint`，至少覆盖 ticket_id、catalog snapshot、错误类型、JSON pointer 集合和相关对象集合。
- 相同 fingerprint 的修订只允许一次。再次出现时进入局部 `FAILED` 或 `needs_review`，释放后续独立工单。
- 结构错误修订成功后，用归一化 JSON 与上轮比较，若无有效差异则直接终止该轮。
- 保留现有九次 AW 总预算，把预算用于真正不同的修订，而不是同错重复。

推荐先在 `dual_scheduler.py` 的 `reserve_aw_call()` 和 recovery 分支加入 fingerprint 去重，不改变数据库状态机。

### F8 Final Gate 证据丢失

#### 具体情况

旧 `dual_final_gate.py` 在 create/reuse/merge 归一化时删除 source、quote、reason，而 `path_review.py` 要求替换已有前缀时同行提供这些字段。独立复现中 AW 和 CW wire validation 都通过，Final Gate 却抛 `WorkerFormatError`。

#### 根因

候选归一化把“文章证据字段”和“目录操作字段”混在同一清洗逻辑中。字段被清除后，后续校验无法区分模型遗漏和程序丢失。

#### 可选方案

- 在 `build_dual_candidate()` 的每个归一化阶段保留不可变 `evidence_ledger`，字段包括原始 quote、source、reason、path_id、position。
- 归一化只生成派生视图，Final Gate 从 ledger 读取证据。
- 增加一条回归断言，create/reuse/merge、path_review、reparent 全部完成后 source/quote/reason 仍可追溯。

推荐保留当前已修复的字段行为，并增加 ledger 级回归，防止下一次结构重构重新丢证据。

### F9 外引守卫放大失败

#### 具体情况

`worker-quality` 回放中 20 条 intake 完成，但 8 条 Worker 失败，7 条由外引核验触发，最终 0/20 交付。B 修订改为条件式外引后，同一冻结样本恢复到 19/20，证明守卫本身有效，原先闭环策略过于僵硬。

#### 根因

外引只应服务于名称、定义和范围核对，当前消息适用性必须由消息原文支持。旧流程却把模型提交的无效外引当作整个 Worker 判决的必修项，并把修订失败传播到消息级交付。

#### 可选方案

- 保持 B 的条件式外引规则。
- 外引失败时删除无效引用，若消息原文和目录足以支持判决，则继续 Final Gate。
- 只有判决明确依赖外部范围且没有可核验正文时，才把当前对象标为 `needs_review`。
- 将 citation gate 结果从 Worker 业务失败中分离，单独统计 `citation_unverified`。

推荐沿用 B，并为“外引失败后继续交付”和“外引必需但缺失”各增加一条真实入口测试。

### F10 调度重复唤醒

#### 具体情况

一次审计显示同一 AW 工单被调用 300 次，2,772 次 HTTP 尝试，20 条消息均未交付。虽然当前双职责需求已加入 AW 九次总调用上限和持久扣减，旧回放说明逻辑请求、传输重试、结构修订和恢复唤醒仍需使用同一套账本。

#### 根因

不同失败路径分别维护重试计数。调度器知道“还有一个请求名额”，修订会话知道“还有一个修订轮”，恢复逻辑又可能把未结算状态重新入队，三者相加后突破业务预期。

#### 可选方案

- 为每个 typed ticket 建立统一 `attempt_ledger`，区分 logical_attempt、transport_attempt、format_repair、catalog_rereview、recovery_resume。
- 所有入口在 dispatch 前调用同一预算函数，预算按逻辑模型请求计数，传输重试单独限额。
- 相同候选、相同快照和相同错误 fingerprint 直接复用最近结果或标记终态，不再次付费调用。
- 回放报告同时输出消息数、逻辑请求数、HTTP 尝试数、修订轮数和恢复次数，避免把这些口径相加后误判。

推荐先完成账本和恢复去重，再做性能 A/B。当前 0/20 回放和重复调用审计不适合用于速度或价格结论。

## 5. 推荐实施顺序

### P0，先恢复语义闭环

1. **统一详情 receipt。** 覆盖初始上下文、工具读取和恢复快照，修复 F5。
2. **增加路径完整性候选。** 先覆盖已知对象、公司→产品族→具体对象、显式并列结构，修复 F1、F2、F3。
3. **保留证据 ledger。** 防止 Final Gate 清洗掉 source、quote、reason，修复 F8。
4. **增加同错 fingerprint。** 接入 `reserve_aw_call()`、恢复和显式 retry，修复 F7、F10 的重复唤醒部分。

P0 完成条件是新增离线断言全部通过，且路径漏级会进入可观察的 AW 或结构复查工单，不再静默消失。

### P1，闭合目录边审查

1. 生成 `edge_candidates`，首版只纳入直接父级、显式父级建议、已有直接边和显式目录请求。
2. CW 对每个候选输出 placement 或 `edge_checks`。
3. Final Gate 检查候选覆盖、边字段互斥、父级 receipt、排除范围和 CAS。
4. 增加 CDU/歧管、冷板/耐压测试、父级排除和合理边漏建的真实回放专项。

P1 完成条件是每个候选边都有 build 或 no-edge 结论，且覆盖成立与关系成立的混合状态可在审计中区分。

### P2，重新测量真实质量与成本

1. 保留当前离线套件和历史回放作为回归基线。
2. 新建未参与提示调试的保留样本，至少包含设备主体、后建父级、CDU/歧管、冷板/测试、合理边和跨路径同名对象。
3. 使用官方 `deepseek-flash`、关闭思考、空库和同一输入顺序，单独记录逻辑请求、HTTP 尝试、Token、缓存命中、修订轮、交付、路径覆盖、合理边 recall、错误边和孤立率。
4. 只有在六类业务硬断言 100% 通过后，再比较耗时和 Token。现有重复调试样本只适合回归，不适合宣称新方案的总体质量提升。

## 6. 验收增补

建议新增以下测试组。

| 测试组 | 关键断言 |
|---|---|
| `test_path_completeness_gate.py` | Tagger 漏掉公司或设备主体时生成补审项，未获证据时明确记录 `evidence_insufficient`，不得静默交付 |
| `test_detail_receipts.py` | 初始上下文、工具读取、恢复快照产生等价 receipt，父级范围校验只接受当前 snapshot 的完整 receipt |
| `test_edge_candidate_closure.py` | 每个候选边必须落到 placement、withdrawn_edges 或 edge_checks，且三者互斥 |
| `test_error_fingerprint_budget.py` | 同一语义错误不重复唤醒，真正不同修订仍可使用剩余预算，重启不会重置预算 |
| `test_final_gate_evidence_ledger.py` | create/reuse/merge、path_review、reparent 经过归一化后仍保留 source、quote、reason |
| `test_partial_failure_isolation.py` | 一条路径或一个 CW 子工单终态失败时，其他独立路径继续交付，失败细节进入审计 |

## 7. 最终判断

双职责拆分解决了“文章适用性”和“目录边维护”混在同一模型输出中的主要架构问题。当前主要缺陷位于控制面，它尚未把原文路径完整性、详情读取凭证、目录候选闭合和重复失败预算统一成一个可审计的 Final Gate 输入。

因此推荐继续沿用 AW/CW 拆分和现有单事务写入边界，优先补 P0 的四项控制面能力，再补 P1 的目录边闭环。完成后用新保留样本复验，重点看设备主体召回、完整多级路径、合理边 recall、错误边率、孤立率和重复调用数。

