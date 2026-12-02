# SA1 Tagging Benchmark

**版本**：v0.2

**状态**：开放规模评估规范，尚未完成三版同条件回放

**适用范围**：只评估 SA1 从标准化消息输入到正式消息标签库的过程。对照 MVP1、MVP2 和「多层级对象标签 + 状态标签」模式。

本 benchmark 不评估 ABC 消息源获取、断言库、SA2、定期 tag 自检、研究工单本身的质量，也不把候选提案、待审工单或临时共工单当作正式知识。

## 1. 评估目标

本测试回答两个问题。

1. 一条消息的正式标签能否准确覆盖消息中值得持续跟踪的信息。
2. 多条消息进入知识库后，系统能否基于正式标签和消息证据自行形成可追溯的联系。

第一个问题测**新闻信息保真度**。第二个问题测**标签关联能力**。标签数量、标签树边数、工单数量和模型成本只作为解释指标，不直接代表质量。

## 2. 三个对照臂

| 臂 | 语义 | 评估终点 |
| --- | --- | --- |
| `mvp1` | 原 MVP1 的三类标签和标签审核流程 | 正式 `tags` 与 `message_tags` |
| `mvp2` | 原 MVP2 的消息级路由、标签复用和审核流程 | 正式 `tags` 与 `message_tags` |
| `object_status` | 统一对象标签、目录父子关系、对象绑定状态 | 正式对象、目录关系、消息对象关联和状态记录 |

三臂必须使用相同的消息内容、消息 ID、到达顺序、批次边界、模型版本、推理档、请求预算、研究工具可用性和结算条件。每一臂使用独立空库。输入快照和顺序以 SHA-256 固定。

如果某一臂中断、失败或停留在待审状态，先记录为运行结果。质量分使用全量分母，同时另报已正式完成消息的条件分数，不能把未完成样本从总分母中删除。

## 3. 数据集设计

### 3.1 开放规模与样例包版本

benchmark 的样例数量由每次运行的样例包清单决定，不把总消息数、事件簇数或某一阶段的消息数写入指标公式、通过门槛或回放逻辑。样例包可以追加新案例，也可以用新版本替换原文，只要保留历史版本和稳定的 `case_id`，就能进行纵向比较。

当前样例包中的 32 条和 84 条只作为历史运行记录。它们不是回归集大小、验证集大小或 `cold`、`follow`、`new-tag` 的目标数量。阶段字段描述输入的时间顺序和夹具分组，不规定线上标签目录必须产生多少复用标签或新标签。

每个样例包必须提供一个清单文件。清单中的 `message_count`、`event_cluster_count` 和各组数量由实际文件校验得到，不能由人工填写后直接作为事实使用。

```json
{
  "sample_package_id": "sa1-news-replay",
  "sample_package_version": "2026-11-28-expanded",
  "fixture_commit": "<git commit or archive digest>",
  "messages_file": "expanded_messages.jsonl",
  "manifest_file": "expanded_manifest.json",
  "message_count": "derived",
  "event_cluster_count": "derived",
  "split": "regression|validation|mixed",
  "input_sha256": "<computed digest>",
  "gold_version": "<auditor gold version>",
  "strata": {
    "same_object_angle": "covered|insufficient|not_applicable",
    "near_scope_boundary": "covered|insufficient|not_applicable",
    "co_mentioned": "covered|insufficient|not_applicable",
    "state_binding": "covered|insufficient|not_applicable",
    "new_object_boundary": "covered|insufficient|not_applicable",
    "negative_neighbour": "covered|insufficient|not_applicable",
    "no_trackable_fact": "covered|insufficient|not_applicable"
  }
}
```

样例包分为三个可叠加的层次。

- **冻结核心层**：用于跨版本和跨时间比较，按稳定 `case_id` 锁定。核心层可以随着 benchmark 版本演进而扩展，但扩展前后的结果必须同时报告旧核心层和新核心层。
- **扩展层**：新增消息和事件簇，用于检验真实使用中的覆盖范围、长序列复用和新边界。扩展层不改变已经冻结的核心答案。
- **验证层**：只在正式评估时揭示人工答案，按事件簇隔离，避免同一报道、转载或同一事实变体同时出现在开发与验证结果中。

每个事件簇的输入顺序仍按冷启动、跟进复用、应分开、桥接证据和晚到证据组织。样例包不要求每个事件簇都具备全部阶段。缺少某种阶段时，清单将对应能力标记为 `insufficient` 或 `not_applicable`，该能力的分项结果保留为空并报告覆盖状态，不用其他消息补齐分母。

样例包扩展必须满足以下条件。

1. 旧 `case_id` 的正文、人工事实、正负关系和查询期望保持不变，修订时生成新 `case_id` 并记录替代关系。
2. 新增消息必须有唯一 `message_id`、事件簇、到达顺序、来源或合成来源说明，以及可回查的证据。
3. 同一事件簇的消息只能进入一个数据分层，避免开发、回归和验证之间泄漏。
4. 扩展后重新计算输入哈希和清单派生计数，并在结果中记录相对于上一版新增、删除和修订的案例。
5. 关系和查询任务可以随新事件簇增加，但已有任务的期望结果不能被静默改写。

### 3.2 覆盖矩阵

benchmark 不要求固定总量，而要求清单声明每项能力是否得到覆盖。启用的能力至少应有一个完整的证据链，包含消息、人工事实、关系正例或排除项以及可执行查询。一个样例可以覆盖多个能力，但同一事实在分项统计中只能计入一次。

| 能力层 | 需要覆盖的行为 | 主要指标 |
| --- | --- | --- |
| 同一对象不同角度 | 同一对象的供应、价格、交期、测试、政策或财务角度可以复用并区分 | `ReuseRecall`、`FactRecall` |
| 相近但不同口径 | 现货／期货、价差／单边价格、同比／环比、拍卖／二级市场可以精确分开 | `ScopeRecall`、`NegativeLinkRate` |
| 多对象共现 | 同篇消息明确支持两个或更多对象，可从任一对象反查 | `CoMentionRecall`、`QueryScore` |
| 状态绑定 | 上升、下降、延长、修订、目标、预测和仅作参照保持对象与方面绑定 | `StateRecall`、`state_misbinding` |
| 新对象或目录边界 | 可复用对象、未收录对象和只能停留在父级的宽陈述得到相应处理 | `ObjectRecall`、`ContainmentRecall` |
| 无关近邻 | 同行业或同主题但不应共享精确对象的消息保持隔离 | `NegativeLinkRate`、`RelationPrecision` |
| 普通消息 | 不应制造可跟踪标签的消息不会被强行具体化 | `SupportPrecision`、`EmptyMessageRate` |

如果某项标记为 `insufficient`，仍可运行全量回放，但结果必须标注为覆盖不完整，不能据此宣称该能力通过。新增样例后，只需把对应项更新为 `covered` 并重新运行相关分项。

### 3.3 到达顺序

每个事件簇按以下顺序进入三臂。

1. **冷启动**：首次出现对象或主题。
2. **跟进复用**：同一对象的另一条报道。
3. **应分开**：相似名称、相近指标或相同主题但定义不同的消息。
4. **桥接证据**：一条消息明确同时支持两个此前分开的对象。
5. **晚到证据**：较晚消息才提供目录关系或状态修订所需依据。

评估器保存每个正式标签、目录关系和跨标签联系首次出现的消息 ID。提前建立的关系算误连，证据到达后才建立的关系才有机会计入关联召回。

### 3.4 开放规模下的计分与比较

样例包扩展后，事实、关系和查询指标都使用实际存在的分子与分母计算。公式不包含固定消息数、固定事件簇数或阶段数量。每次结果同时记录以下派生规模。

```text
N_messages          = 纳入本次运行的消息数
N_clusters          = 纳入本次运行的事件簇数
N_facts             = 人工参考事实总数
N_relations         = 人工正向关系总数
N_excluded_relations = 人工排除关系总数
N_queries           = 实际执行的查询任务数
```

为保持扩展前后的可比性，每次运行至少输出三组视图。

- `core`：只计算冻结核心层，用于直接比较 MVP1、MVP2 和对象加状态方案的纵向变化。
- `full`：计算当前样例包的全部可评估案例，用于衡量真实覆盖范围。
- `expansion`：只计算本版本新增事件簇，用于观察扩展是否引入新的边界错误或关系能力。

`core`、`full` 和 `expansion` 都使用同一套事实、关系、查询和硬约束定义。扩展层增加案例后，旧核心层结果仍需保留，不能只发布新的全量平均数。样例包规模较小时，结果附实际分子／分母和覆盖状态。样例包规模扩大后，使用相同公式重新计算即可，不需要调整阈值或重新解释旧结果。

消息级指标继续使用消息宏平均，关系指标使用实际正负关系集合，查询指标使用当前清单中已冻结的查询任务。另报按事件簇和按能力层的宏平均，避免一个包含大量消息的事件簇掩盖其他事件簇的表现。`insufficient` 能力层不补入分母，也不从其他能力层借用样例。

## 4. 评测夹具格式

建议将 benchmark 夹具保存为 JSONL。每条消息包含原文和不暴露给被测系统的人工参考答案。

```json
{
  "case_id": "cdu-01",
  "message_id": "sim-c-01",
  "group": ["same_object_angle", "state_binding"],
  "title": "...",
  "body": "...",
  "event_time": "2026-01-01T00:00:00Z",
  "arrival_order": 1,
  "facts": [
    {
      "fact_id": "cdu-01-f1",
      "object": "液冷 CDU",
      "aspect": "交期",
      "metric_scope": null,
      "state": "延长",
      "qualifiers": {"period": null, "baseline": null, "amount": null, "unit": null},
      "evidence": "连续逐字引文",
      "importance": "must"
    }
  ],
  "expected_relations": [],
  "excluded_relations": []
}
```

### 4.1 事实标注规则

一个事实拆成以下字段。

- `object`：可跨消息持续跟踪的公司、产品、议题、资产或指标。
- `aspect`：对象的可独立跟踪方面，例如交期、报价、产量或融资用途。
- `metric_scope`：明确口径，例如 COMEX 近月结算价、十年期名义收益率或住宅开工量。
- `state`：原文明确陈述的状态，例如上升、下降、延长、修订。预测、目标、假设和仅作参照必须单独标注。
- `qualifiers`：观察期、对比基准、幅度和单位。缺失时使用 `null`，不能由评审补猜。
- `evidence`：支持该事实的连续逐字引文。
- `importance`：`must` 表示主分母中的关键事实，`should` 表示辅助事实。

同一消息中的同比下降和环比上升是两个事实。一个对象被提及但没有状态时，可以有对象事实，不能凭标签名称补出状态。

### 4.2 关系标注规则

每个关系包含 `left`, `right`, `type`, `evidence_message_ids`, `first_valid_order`。

允许的关系类型。

- `reuse`：不同消息确实讨论同一对象，并且应复用同一规范对象。
- `contains`：父级范围包含子级范围，父级查询可汇总子级，子级精确查询仍独立。
- `co_mentioned`：同一消息实质支持两个对象，可由任一对象反查该消息。
- `bridge`：通过共同消息或已保存证据从一个对象发现另一个对象的可追溯连接。

`co_mentioned` 和 `bridge` 只表示有证据的共同出现，不表示因果、上下游或影响关系。因果关系不属于本 benchmark 的默认得分项。

## 5. 主指标一：新闻信息保真度

评审先看原文和消息到达时已经可用的历史，制作参考事实。揭盲后，只看版本实际可见的正式标签名称、定义、原生目录路径和对象绑定状态。不得展示标题、正文、引文、工单、候选提案或额外摘要。

### 5.1 事实覆盖率

对每条消息计算加权事实覆盖率。

```text
fact_recall(message) = Σ weight(f) × correctly_represented(f) / Σ weight(f)
```

推荐权重。

- `must` 事实：2 分
- `should` 事实：1 分

`correctly_represented(f)` 只有在对象、指标或方面、状态及必要限定均与原文一致时才为 1。对象命中但状态缺失，只计对象层诊断分，不计完整事实分。父级标签只能覆盖其定义明确包含的范围，不能替子级事实自动补出指标口径。

报告以下数字。

- `FactRecall`：当前视图中所有消息的事实加权覆盖率平均值。
- `MustFactRecall`：只计算 `must` 事实。
- `ObjectRecall`、`ScopeRecall`、`StateRecall`：分别计算对象、口径／方面和状态层。
- `EmptyMessageRate`：正式完成但没有任何标签的消息数 ÷ 当前视图的全部消息数。

开放规模运行必须同时报告 `core`、`full` 和 `expansion` 三个视图。每个视图附消息数、事件簇数、事实分子／分母和未完成消息数。

### 5.2 原文支持率

```text
support_precision = supported_output_facts / all_output_facts
```

从标签中能读出的每个事实都必须能回到消息原文。定义过宽、从上下文推断出的对象、把用途当作指标、把预测当作既成事实，都计为不受支持输出。

报告 `SupportPrecision` 和以下严重错误数。

- `state_misbinding`：状态绑定到错误对象或错误方面。
- `scope_merge_error`：不同指标口径被合并，导致精确查询无法区分。
- `unsupported_specificity`：标签比原文更具体。
- `forecast_as_fact`：预测、目标或假设被写成已发生事实。
- `object_split_error`：同一可持续对象被拆成多个无必要的规范对象。

### 5.3 消息级综合分

每条消息先算：

```text
fidelity(message) = 0.70 × fact_recall + 0.30 × support_precision
```

任何 `state_misbinding` 或 `forecast_as_fact` 使该消息的 `fidelity` 最高为 0.50。任何把两个应分开的关键口径合并的 `scope_merge_error` 使该消息的 `fidelity` 最高为 0.70。封顶规则只用于突出严重错误，原始分仍保留。

总体 `FidelityScore` 为消息级分数的宏平均，同时报告每个事件组的分数和分子分母。

## 6. 主指标二：标签关联能力

评测器只读取正式标签、正式目录关系、正式消息—标签关联和可回查的证据消息。人工可以把三版标签对齐到统一语义进行比较，但不能替任一版本补写标签、父子边或跨标签关系。

候选标签、待审提案、共工单、同名标签和模型对话中的联想不计分。

### 6.1 关系召回率与精确率

设冻结参考关系集合为 `R+`，版本正式产出的关系集合为 `Rpred`。

```text
relation_recall = |Rpred ∩ R+| / |R+|
relation_precision = |Rpred ∩ R+| / |Rpred|
negative_link_rate = false_positive_relations / excluded_relations
```

一个关系只有同时满足以下条件才算正确。

1. 两端对象、关系方向和关系类型正确。
2. 关系在消息到达后正式落库。
3. 至少有一条消息证据可回查。
4. 查询入口可以实际返回该关系或关系所要求的消息。

同一关系有多篇证据只计一个关系，证据数量另报。

### 6.2 分关系类型报告

分别报告以下指标。

- `ReuseRecall`、`ReusePrecision`：同一对象是否复用。
- `ContainmentRecall`、`ContainmentPrecision`：父子范围是否正确。
- `CoMentionRecall`、`CoMentionPrecision`：共同消息是否能从标签反查。
- `BridgeRecall`、`BridgePrecision`：跨标签查找是否找到有证据的连接。
- `NegativeLinkRate`：不应相连的近邻被错误连接的比例。

`Reuse` 和 `contains` 是标签库结构能力。`co_mentioned` 和 `bridge` 是消息证据驱动的跨对象能力，不能用总共现次数替代。

### 6.3 查询任务分数

为每个事件簇冻结查询任务，包含起点标签或对象、允许的查询入口、应命中消息、应排除消息和截止到该时点可用的库快照。

```text
query_recall = correct_hits / expected_hits
query_precision = correct_hits / returned_hits
```

宽入口查询按消息去重。精确入口必须排除相近但不同口径。每个任务记录直接命中、父级聚合命中、跨对象反查命中和错误命中。

冻结核心查询集。

核心查询集按稳定的 `query_id` 保存，不规定查询任务的总数。样例包增加新的事件簇后，可以追加新的查询任务。已有查询任务的期望命中、排除消息和截止快照保持不变。

| 任务 | 应验证的行为 |
| --- | --- |
| `Q-CDU-wide` | 从 CDU 入口找到交期、报价、维护和测试消息，消息去重。 |
| `Q-CDU-exact-state` | 交期延长只绑定交期，报价下降只绑定报价。 |
| `Q-yield-shared` | 行情与融资基准应用可共享十年期名义收益率对象。 |
| `Q-yield-separated` | 排除拍卖中标收益率和 TIPS 实际收益率的误并。 |
| `Q-copper-exact` | COMEX 结算价与铜期现价差可以分别精确查询。 |
| `Q-copper-bridge` | 从铜矿产出或铜期货价格找到同篇实质支持另一对象的消息。 |
| `Q-new-object` | 新对象正式入库后，后续消息能够复用，不与相近对象误合并。 |

## 7. 总分与判定

主结果同时报告两个分数，不用单一总分掩盖取舍。

```text
KnowledgeScore = 0.60 × FidelityScore + 0.40 × RelationScore
RelationScore = 0.50 × RelationRecall + 0.30 × RelationPrecision + 0.20 × QueryScore
QueryScore = macro_average(query_recall × query_precision)
```

`SupportPrecision`、`NegativeLinkRate`、`state_misbinding` 和 `scope_merge_error` 是硬约束指标。

建议的首轮通过条件。

- `MustFactRecall` 不低于 0.85。
- `SupportPrecision` 不低于 0.95。
- `RelationRecall` 不低于 0.75。
- `RelationPrecision` 不低于 0.90。
- `NegativeLinkRate` 不高于 0.10。
- `state_misbinding` 为 0，或每 100 条消息不超过 1 条并完成复核。
- `scope_merge_error` 不得出现在预先标注的关键口径样本中。
- `EmptyMessageRate` 不高于 0.05，除非该消息在夹具中明确标记为 `no_trackable_fact`。

新版只有在两个主分项都不低于 MVP1 和 MVP2，且不触发硬约束退化时，才记录为整体优胜。若一个分项提升、另一个分项下降，记录为局部优胜并列出受益和退化样本。

小样本报告原始分子和分母，不使用未经验证的显著性结论。扩大验证集后，可按事件簇使用 bootstrap 计算 95% 区间。

## 8. 执行协议

### 8.1 回放

1. 固定样例包版本、源码提交、模型、推理档、环境变量、输入哈希和到达顺序。
2. 从样例包清单派生消息数、事件簇数、事实数、关系数和能力覆盖状态，不手工指定总量。
3. 为三版创建独立空库，禁止共享标签、消息和缓存结果。
4. 按相同批次逐条处理消息，保存每批数据库快照。
5. 记录消息状态，包括正式完成、无标签、待审、候选、中断和失败。
6. 只在正式回写完成后导出标签库和消息—标签关系。
7. 分别计算 `core`、`full` 和 `expansion` 视图，并保留每个视图的实际分子、分母和覆盖状态。
8. 保存模型请求数、输入／输出 token、缓存 token、工具调用、延迟和失败重试，作为成本与可解释性数据。

### 8.2 盲评

1. 由不参与开发的评审先制作事实和关系参考集。
2. 导出三版正式结果，随机排列并隐去版本名称。
3. 仅展示标签名称、定义、目录路径、状态和可执行查询结果。
4. 两名评审独立打分，记录分歧和裁决理由。
5. 先锁定规则和主指标，再揭示版本，避免按版本调整事实答案。

### 8.3 结果文件

每一臂至少保存以下文件。

```text
run-manifest.json       # 样例包版本、提交、模型、参数、输入哈希、时间和派生规模
execution.json          # 消息状态、请求、token、延迟和失败
messages.jsonl          # 标准化输入快照
formal-tags.jsonl       # 正式标签定义和稳定 ID
message-tags.jsonl      # 正式挂标、证据和状态
relations.jsonl         # 正式目录关系或可回查关系
auditor-gold.jsonl      # 参考事实、正负关系和查询期望
benchmark-result.json   # 分项指标、分子分母、错误清单和版本对照
```

`auditor-gold.jsonl` 与盲评输出分开保存。被测系统运行时不得读取参考答案。

## 9. 核心验收模式

以下案例是冻结核心层中的语义模式示例。它们用于保证样例包持续覆盖关键边界，不代表样例包必须包含固定数量的消息。扩展层可以加入新的对象、事件簇和查询任务。

| 案例 | `must` 事实或关系 | 关键失败 |
| --- | --- | --- |
| CDU 交期延长、报价下降 | 同一对象；交期和报价两个方面；两个状态分别绑定 | 把两个状态挂到 CDU 本身或互相串位 |
| CDU 供应、维护、采购、测试 | 四种角度可从 CDU 宽入口聚合 | 过细拆散且没有共同入口，或用宽主题误聚无关消息 |
| 十年期收益率下降 5 bp | 指标口径、下降、5 bp；融资基准消息只表达对象用途 | 把拍卖中标收益率、TIPS 实际收益率或用途当作同一状态序列 |
| COMEX 结算价与铜期现价差 | 两个精确口径独立；铜宽入口可组织二者 | 只剩铜价宽标签，或精确查询互相污染 |
| 铜矿产出与铜期货价格共现 | 同篇消息可反查两个对象 | 用共现直接推断因果 |
| GLP-1 受体激动剂 | 只保留原文支持的宽对象 | 从宽类别推断单一靶点 |
| 较弱租金读数 | 原文支持的对象或候选范围 | 直接挂官方 CPI 居住分项 |
| 英伟达 ARM CPU | 新对象候选或正式对象，取决于审核结果 | 误挂 Blackwell、Hopper 或其他已有产品 |
| 正式修订 | 同一期间、同一口径的新旧记录可关联 | 把不同期间或不同口径合并成修订 |

## 10. 当前基线与限制

历史 32 条对照中，MVP1 和 MVP2 都有 32/32 条消息最终挂标，均产生 45 次挂标。MVP1 使用 25 个不同标签，MVP2 使用 33 个。预设关联对中，MVP1 有 16/18 对共享至少一个规范标签，MVP2 有 10/18 对。随后扩展到 84 条消息，扩展包记录了原有基线、公开新闻样例、事件簇、逐字证据、正向关系和排除性近邻。这些数字和阶段数量都属于历史样例包状态，不能作为 benchmark 的固定规模或最终三版排名。

对象／状态实验分支已有固定目录和边界测试结果，但早期空库对照主要停在待审阶段，尚未形成与 MVP1、MVP2 同口径的正式赋标结果。正式横向比较必须使用同一版本样例包跑到三版结算点，并保留未完成样本。后续扩展样例包时，旧核心层结果、当前全量结果和新增扩展层结果分别保留。

## 11. 结果表模板

| 样例包版本 | 视图 | 方案 | 完成消息／视图消息 | 事件簇数 | FactRecall | MustFactRecall | SupportPrecision | RelationRecall | RelationPrecision | QueryScore | NegativeLinkRate | 状态错绑 | 口径误并 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
|  | `core` / `full` / `expansion` | MVP1 |  |  |  |  |  |  |  |  |  |  |  |
|  | `core` / `full` / `expansion` | MVP2 |  |  |  |  |  |  |  |  |  |  |  |
|  | `core` / `full` / `expansion` | Object + Status |  |  |  |  |  |  |  |  |  |  |  |

每个数字后附分子／分母。每次运行另报 `N_messages`、`N_clusters`、`N_facts`、`N_relations`、`N_excluded_relations` 和 `N_queries`。另附按事件簇、按消息 ID 和按关系类型的明细，至少列出所有硬约束失败样本和标记为 `insufficient` 的能力层。

## 12. 版本记录

- `v0.1`：建立 SA1 三版 benchmark，明确新闻信息保真、正式标签关联、消息级事实标注、关系集合、计算公式、执行协议和核心验收案例。
- `v0.2`：改为开放规模规范。样例包通过版本清单派生规模，32 条和 84 条仅保留为历史状态，新增冻结核心层、扩展层、验证层、能力覆盖矩阵和 `core`／`full`／`expansion` 三视图报告规则。
