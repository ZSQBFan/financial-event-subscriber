# SA1 双职责 Worker 实施需求与验收契约

## 1. 目标与边界

本变更把当前混合 Worker 的两个语义问题拆开：

- **ArticleScopeWorker（AW）**只判断一篇消息应挂哪些正式对象、哪些文章路径成立、末端对象是否适用，以及文章路径的拆分/重排/替换/删除。
- **CatalogPlacementWorker（CW）**只判断正式对象的新建/复用/合并、父子目录边、reparent 和旧边撤销。
- **Router/Coordinator**保留控制平面职责：建立和领取工单、冻结目录快照、生成 CW 子工单、隔离上下文、执行 CAS/证据/边级矛盾校验，并在 Final Gate 通过后单事务提交。

AW、CW 和 CWResearchRouter 都只返回候选结果，不直接写 SQLite。现有 `objects.apply_placement()`、`ReviewCoordinator.commit_steps()` 和环防御仍是最终写入边界。

文章路径不是目录边的隐式来源。CDU 与歧管、冷板与耐压测试默认可形成并列文章路径；只有显式、可验证的目录关系请求才进入 CW。先建子级、后建父级通过显式 `add_parent`/`reparent` 回挂，不删除历史文章路径。

## 2. 票据与上下文契约

### 2.1 票据类型

| ticket_type | origin | 目标 | Router LLM |
| --- | --- | --- | --- |
| `TAGGER_AW` | `tagger` | 当前消息的一条 path | 不调用；代码直达 AW |
| `TAGGER_CW` | `tagger` | 单个未知对象/目录提案 | 必须调用 CWResearchRouter |
| `AW_CHILD_CW` | `aw` | AW 提交的一个原子目录请求 | 必须调用 CWResearchRouter |

每张票据携带 `ticket_id`、`parent_ticket_id`、`message_id`、`path_id`、`catalog_snapshot_id`、`catalog_fingerprint`、`context_policy`、`origin` 和 `worker_role`。`parent_ticket_id` 只表示 AW→CW 的父子关系；`new/attach/group` 只表示 CW 研究复用关系，二者不能混用。

### 2.2 路由状态

```text
READY(path)
  -> CLAIMED -> RUNNING_AW
  -> PATH_ONLY -> READY_FOR_FINAL_GATE
  -> CATALOG_FIRST/CATALOG_CHILD -> WAITING_CATALOG
  -> RUNNING_CW_ROUTER -> RUNNING_CW
  -> PROVISIONAL_SNAPSHOT -> RESUME_AW
  -> READY_FOR_FINAL_GATE -> COMMITTED | FAILED
```

`TAGGER_CW` 的 root 按文章路径独立创建，不得因同消息中两个不同 path 的相同请求而共用；`AW_CHILD_CW` 只按 `(message_id, path_id, catalog_request_fingerprint)` 幂等去重。同一 path 的重复请求复用原子票据；不同 path 的证据保持隔离。Router 的 `attach/group` 研究关系与 AW→CW 的 `parent_ticket_id` 完全分离。AW 在 `WAITING_CATALOG` 期间释放模型槽，只保留可恢复的父工单记录。

重启默认恢复未结算的 typed 领取与依赖，不自动重跑终态 `FAILED`。显式 `retry_failed=True` 才重开失败 typed 工作，并复用原 CW ticket、保留已完成依赖，不重新 Tagger 或重复交付。若 typed AW 已终态失败，重启需将对应 legacy `waiting_review` 投影结算为 `needs_review`，不得因等待标记而重复审查或投递。

## 3. 路由规则

Router 先由确定性代码检查 active 对象、未知对象、别名碰撞、缺失父级、显式目录操作、范围冲突、目录 fingerprint 变化和 `catalog_requests`。模型路由只能输出编排结果，不能输出文章判决或目录边。

- **PATH_ONLY**：全部对象是 active 正式对象，且没有新对象、父级缺失、碰撞、新边、reparent、改名、合并、中间层或范围冲突。
- **CATALOG_FIRST**：Tagger 阶段已经暴露未知对象、缺失父级、碰撞或目录意图，先走 CW，再把 provisional snapshot 交给 AW。
- **CATALOG_CHILD**：AW 发现目录请求，Router 创建带 `parent_ticket_id` 的 CW child ticket；CW 完成后只恢复对应 AW continuation。

`TAGGER_CW` 和 `AW_CHILD_CW` 每张票据都必须经过 CWResearchRouter 的 `new|attach|group` 语义判断，即使代码精确候选为空。代码只负责候选检索、CW 类型硬过滤、合法 ID 限制、route_hint、状态/权限/幂等校验；LLM 仍可使用 CW-only 搜索。最终只能选 `new` 或合法 CW 候选中的 `attach/group`。

候选集合可以包含 `TAGGER_CW` 和 `AW_CHILD_CW`，必须排除 `TAGGER_AW`、文章 tag-chain 和其他非 CW 工单。`group` 只表示研究可复用，不表示对象合并或目录边成立。

## 4. 角色输出

### 统一校验与修订

对同一份可解析的候选，按原始 JSON 指针收集所有可独立判定的问题，再一次反馈。同指针保留首个诊断；缺少必要前提时跳过依赖检查，不将猜测当作错误。例如：根 ID 无效不妨碍检查另一条边的排除冲突；越界的位置不参与补充对象查重。非法顶层字段记入反馈，不把值交给旧结构检查。修订稿重新完整校验；统一反馈不等于只准修一次，也不替代提交时对实时目录、原子性和并发变化的检查。

- Tagger：数组或节点损坏不遮蔽其他行、引文及可独立辨认的目录请求。路径未确定时不校验依赖完整路径的指纹。
- Router：动作、目标的类型、理由类型与多余字段独立检查。动作无效时不推测该动作要求的目标。CWResearchRouter 的解析错误和业务输出错误共用一次整稿纠正，仍对原候选名单验证。工具或传输故障不走业务纠正。
- AW：`reuse.object_id` 必须来自当前可用正式身份，名称和临时引用不等于 ID。旁路只展示名称和引文，不授权借用其引用。一个原位置只允许一个动作，同时保留和驳回时要在同一次反馈中说明对应的拆链选择；仅拆分不必驳回。只有全部可修项都是证据字段时才给字段补丁，混合错误要求整稿。
- CW：按原数组下标汇总对象、名称/别名、根、边的错误。对新建请求仅返回复用决定、正式 ID、理由及可选根清单时，接收层核对冻结目录中的可赋标对象，绑定原请求引用；不覆盖显式错绑，不改写原始审计与旧票。

### 回放失败归因

首轮完整交付是主指标；另报一次副本恢复及增量成本。区分独立根因、依赖传播、同票修订、快照重算以及传输失败。每个阻断项先核对实际模型输入、输出、逐轮反馈、冻结证据和程序结果：

1. 同一原稿能确定性复现误拒、误放或异常，归为代码；缺少必需信息、派错工单、漏掉纠正机会等归为流程。模型收到的说明相互矛盾或遗漏必要规则，归为提示词。
2. 若上下文充分、规则清晰一致、校验正确、有可执行反馈且模型仍反复出错，先记模型侧嫌疑；在独立样本或控制变量对照中获得稳定证据后才归因于模型能力，并暂缓工程修复。
3. 单次失误、恢复成功、相似题在不同目录下结果不同，均不足以确证能力问题。证据不足记待确认。只为可推广的工程缺陷加回归，不写针对特定资讯、名称、票号或参考答案的生产分支。

### AW

新模型协议只给一次 `article_assessment: {applicability, reason, quote?}`。`applies` 接受末端；`does_not_apply` / `unresolved` 不挂末端但分别保留不适用与证据不足的审核原稿，有依据的前缀仍独立保留；`reject` 驳回整条路径，不请求目录工作、不写业务数据。程序适配为原有 `decision` 和单行 `message_assessments`，拒绝新旧混报。旧审计稿仍可读取。

按需提供 `path_review`、`path_adjustments`、`extra_nodes`、`catalog_requests`。未变化的正式前缀，以及同组有唯一、精确引用及相同原文证据的前序 CW create / reuse / reuse_provisional，可默认沿用；显式删除或替换仍要求证据。当前消息和路径标识由程序绑定，错绑不得被覆盖成正确值。不同的原位置经各自 CW 明确复用同一正式 ID 时，仅在单条输出路径内保留一次（优先保留末端）；原始工单和引文仍可查。同名本身不证明是同一对象。

`path_adjustments[i].paths` 必须正好覆盖本稿批准的原位置和该项 `extra_nodes` 的全部位置。原位置不因驳回而重排，补充位置从原节点数量开始编号。目录请求不占位置；拆链使用的独立新增对象必须通过同组 CW 审核，随文章路径一起落库或回滚。

禁止：`parent_ids`、`new_nodes`、`reparent`、`edge_reviews`、`withdrawn_edges` 和任何直接 placement 写入。

`catalog_requests` 给操作类型、对象引用、连续 quote、reason 和具体操作参数，程序补 message/path/source；改名、合并、加父级、reparent、插入中间层不能隐藏在 `path_adjustments`。

AW 原有修订环最多两次，CW 最多一次。仅缺少或填错 reason/source/quote 时限定字段补丁；结构变化明确切换到整稿并保留已修正的草稿。两种角色共用逐次审计。传输错误按原错误路径处理。仅 Final Gate 提交路径与目录。

原路径节点已获批准且沿用唯一 Tagger CW 结果时，重复声明该节点的 create（同引用、同引文、原名或已确认的新建规范名）不再作为新的目录请求。冲突名称或引文必须修订。其余 AW 目录请求按 request fingerprint 与当前 path 已完成的依赖去重。混合请求只派新项；所有请求都已完成时，在剩余额度内给一次 AW 纠正，不 park、不重复派 CW。纠正仍失败则终止。未派发的纠正可恢复原反馈；已预扣的纠正中断不重复调用。每个 AW 工单以 SQLite 预扣方式累计最多九次模型调用，覆盖格式修订、目录发现续审、stale re-review、崩溃重启和显式重试。

### CW

对象 `decision` 为 `create|reuse|reuse_provisional|merge|rename|reject`，给具体 `reason`、动作专属字段、实际使用的 `used_root_ids` 和 `edge_decisions`。同票 `object_ref` 由程序绑定。`rename` 保持正式 ID；`reuse` 不改别名。可用 `new_nodes` 仅声明额外中间层，引用不得覆盖任一兄弟请求或局部定义。

`reuse_provisional` 通过 `target_ref` 引用同消息、同路径、同提交组内已核验的前序直接 create，须在该票冻结的 `provisional_creates` 中。仅向模型展示最近 8 个有效摘要，终审按当时可见凭证与真实生产者核对，不按当前窗口重算可见性。禁止跨组、按名称猜测、串联复用、臆造正式 ID 或顺带改边。合一对象在同一路径内去重、原始证据仍可审计；独立拆链不互删。前序生产者被重审时，其显式消费者随之重审，无关票保留原冻结记录。

禁止改变文章适用性、文章原文顺序、末端判决或直接写数据库。每条边只给一个动作和依据；程序按冻结目录生成写入与内部核验结构。历史 `placement`、`edge_candidates`、`edge_reviews`、`withdrawn_edges`、`edge_checks` 保留读取兼容，不与新协议混用。

### 目录边单次判断

同组 `AW_CHILD_CW` 对已有对象追加 `add_parent`、`withdraw_parent` 或 `reparent` 时，原请求为 `create` 或 `reuse`，两票均经各自冻结目录确认 `reuse`，且引用、引文和正式 ID 一致，追加票未声明新中间层，则沿用第一份对象定义。两票的 `edge_decisions` 和理由分别保留，仍逐边检查；自指边可明确否决，不得建立。

CW 原预算内反馈具体不合法的根 ID、`create` 名称或别名占用、`add` / `keep` 与父级范围明确排除的矛盾。错误候选须显式解决，不自动删除。仅内部校验使用同组前序别名，模型的临时引用可见范围不变。若同组新建对象的别名占用了另一新建对象的规范名，终审按原续审上限退回别名来源；不按同名直接合并，也不让后票默认为前票改名。

不存在的边选择 `add` 或 `reject`，已有的边选择 `keep` 或 `remove`。`add/keep` 另给 `relation=scope_inclusion|composition` 和完整父范围、排除项核验依据。`keep/reject` 仅记录，不重复写库。未涉及的边维持原状。不从文章相邻自动生成候选。例如：

```json
{
  "decision": "reuse",
  "object_id": "obj-child",
  "reason": "该零部件已有正式定义",
  "edge_decisions": [{"child_id":"target", "parent_id":"obj-parent", "action":"reject",
                      "reason":"原文只证明共同覆盖，未证明永久包含或组成"}],
  "used_root_ids": []
}
```

Final Gate 按各票实际引用复核冻结对象与边；相同边的兼容判断合成一次操作，保留各票依据。冲突动作、缺理由、指向错误对象、明确排除、循环和过期写入必须拦截，失败整组回滚。

## 5. 并行调度

复用现有 `PendingModelWork`、`ReviewQueue`、`ThreadPoolExecutor`、`model_attempt_slot`、claim/token、WAL、`ReviewCoordinator` 和 CAS，不复制第二套提交层。逻辑队列为：

```text
AW_QUEUE
CW_ROUTER_QUEUE
CW_WORKER_QUEUE
```

每队列有独立窗口，全局共享实际在途模型上限。不同消息或不同 `catalog_lock_keys` 可并行；同一消息的 AW sibling path 首版用 message barrier 串行；同一对象、父级、root、merge/reparent 端点或 request fingerprint 必须串行；等待中的 AW 不占模型槽。硬冲突先过滤，tree spread 只做软排序。

## 6. 实施顺序

1. 先写并冻结本需求、状态和验收夹具。
2. 增加 typed ticket/context 与 CW 候选过滤，保持现有数据库升级可回放。
3. 以红测驱动 AW/CW prompt/schema 和 Router 分流。
4. 增加 CW-only 只读工具：`get_parent_aw_detail`、`get_cw_ticket_evidence`、`get_cw_related_message_chain`，所有读取写审计。
5. 增加 parent-child 状态、等待恢复和目录锁；复用既有单写/CAS。
6. 通过专项和全量离线回归后，再按既有标准跑官方 DeepSeek Flash 20 条真实样本对照。

## 7. 验收矩阵

离线夹具至少覆盖以下硬断言，并同时核验 JSON、数据库、审计和恢复结果：

1. 设备主体遗漏：AW 不能因末端部件存在而丢失文章明确主体。
2. 后建父级：先建子级后建父级可显式回挂，历史 path/fingerprint 保留，重复回放幂等。
3. CDU/歧管：并列路径不因共现自动创建 `CDU -> 歧管`。
4. 冷板/耐压测试：测试对象独立可检索，不因共同覆盖自动成为冷板子级。
5. 合理边：父级范围、关系和证据均成立时边不漏建。
6. covered-but-no-edge：`edge_decisions` 的 `reject` 记录具体理由，同组矛盾组合必须失败。
7. CW 路由：唯一 ID、零精确命中但可 group、多候选消歧、搜索含 AW 工单硬过滤；两种 CW 入口均记录 LLM run。
8. 隔离与并行：AW/CW 工具集合不串角色；独立锁域并行；同端点只有一个写阶段；AW 等待释放模型槽；重启无重复 child/孤儿票据/半提交。
9. 回归：既有同步、ready/fifo、链、修订、外引和交付测试保持通过。

指标门槛：六类业务硬断言 100%；整体离线语义场景至少 95%；重复回放无新增 message tag/path/edge；性能软门槛相对 baseline 的请求、输入 token、搜索调用 ≤+25%，P95 ≤+30%。

## 8. 真实回测口径

使用仓库标准 manifest 中 `synthetic == false` 的前 20 条，原顺序、单批 `[20]`、空业务/对象/收件库、官方 `https://api.deepseek.com/chat/completions`、`deepseek-flash`、关闭 thinking、Tagger/Worker 并发 4。保留旧基线证据，记录输入哈希、请求数、token、搜索调用、P50/P95、交付、文章覆盖、合理边 recall、错误边和孤立率；不把交付率单独当成语义质量结论。
