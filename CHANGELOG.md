# 变更日志

本文件记录 Financial Event Subscriber 的重要开发变化。目前发布范围包括 SA1、共享模型组件和 Message Tree MVP；采集与 SA2 尚处于设计阶段。每条说明实际改变了什么，以及用户或维护者是否需要调整用法。详细运行方法、实验成绩和旧版复现分别见 [SA1 运行说明](docs/sa1.md)、[评分规范与历史成绩](docs/sa1-tagging-benchmark.md)和[旧版归档](docs/sa1-legacy-archive.md)。

## [Unreleased]

### 新增

- [SA1 文章标签链](docs/sa1-tag-paths.md)保留原文支持的每一级、顺序与引文。`message-paths` 查看单篇路径，`path-history` 在同一条链中按顺序检索，`--start` 限制起点。`object-history --include-descendants` 仍按当前目录展开后代。
- [SA1 多层目录测试包](demo_superagent1/testdata/review_trees/README.md) 增加离线 Worker 回归，覆盖跨树冲突、改层、多父路径、研究组变化及驳回后的对象复用。测试使用预置目录，无需模型密钥。
- SA1 为绑定的业务数据库新增独立模型审计旁库 `<数据库路径>.model-audit.sqlite3`，追加记录每次 HTTP attempt 的脱敏请求与响应、用量和错误，并用请求 ID 关联已入账结果、快照丢弃或复用。审计独立于业务事务，未绑定数据库的共享模型客户端保持原行为。
- SA1 保存 Router 实际读取详情的工单关联，用于派单避让和关联结果复核。已有数据库自动增加关联表，不回填历史读取记录。
- SA1 增加工单链和逐提案路由记录。普通流水线的 Router 可并行推理并完成即提交，`attach`、`group` 将独立工单串到目标链尾，运行中也可追加。可用 `--router-concurrency` 或 `LLM_ROUTER_CONCURRENCY` 配置在途模型并发，默认 `4`；提案任务窗口默认为其两倍，原消息级 `--router-window` 保留。
- [消息树批量分析](docs/message-tree-mvp.md#batch-analysis) `process` 每批最多处理 100 条待分析消息，跨消息并行、完成即提交。`--concurrency` 默认限制 4 个在途模型请求，`--window` 默认允许 8 条已领取但尚未完成的消息。`--max-snapshot-retries` 默认允许初次匹配阶段后最多 3 次增量续审，与模型输出修订分别计数。耗尽后记录错误并保留 `pending`，其他消息继续处理，可用 `retry MESSAGE_ID` 单独重试。

### 变更

- SA1 正式目录各层都可直接挂标。已有对象构成的部分路径也会提交 Worker。维护目录时需单独确认包含关系，历史文章保留原路径。交付协议升级至 `1.2`，增加 `tag_paths`。请从原消息重放到新库，旧版仅保存叶标签的历史记录不迁移。
- SA1 回放默认关闭批次级路由屏障，让每条消息完成路由后即可进入审核；需要原批次等待行为时可传 `--batch-ordered`。运行清单记录实际设置。
- SA1 Tagger 提示词逐条核对当前消息中的主体、关系、状态和范围。精确引文仍须能支持标签口径，历史消息、弱关键词重叠、否定或预测表述不作为当前挂标依据；不影响输出结构和目录工具接口。
- SA1 普通流水线的 Tagger 按就绪顺序校验并交接，失效结果异步重打。Router 按持久登记顺序领取提案，跨提案完成即提交，并通过独立的有界消息窗口控制积压。层级目录结果仅在根投影、查询重放、触及树或提案同名/别名匹配集合变化时重打，独立树变动沿用原结果。缺失或损坏轨迹会完整复核。消息窗口默认包含在途在内共 4 条，可用 `--router-window` 或 `LLM_ROUTER_WINDOW` 配置。
- SA1 Worker 由工单池统一校验链内前序及同消息占用，再按原有标签树和详情关联优先级派发。仅链尾追加或新空研究组不触发正在审核成员的重审；实际证据、目录和研究变化继续校验。消息满足自身条件即可交付，无需等待其他消息追加的链尾。显式顺序批处理保留原屏障。
- [SA1 普通流水线](docs/sa1.md) 默认先提交已就绪的独立审核，同消息或同研究组的工单依次审核。`ready` 在防饥饿后优先派发无详情关联的异树、未知树、同树工单，最后派发详情关联工单；避让仅影响顺序，有合格工单就继续派发。冻结批次回放默认保留领取顺序，普通流水线可用 `--review-order fifo` 切回按序提交。
- SA1 对象审核默认读取相关树、全体根和其他根的直接子节点索引，按需跨树查询。无关目录变化可沿用原判，涉及查询结果、候选名、别名、相关目录或证据变化时复核。Tagger 可建议本轮可见的直接父级，也可保留顶层提案。
- SA1 Router 对疑似同义提案优先查详情，可共享研究但名称或口径不同的提案使用 `group`，`attach` 仍要求同名称、同口径。Worker 初审读取详情关联工单已落地的可用对象；建标前关联结果变化时并入增量复核，由 Worker 明确保留独立对象或复用已有对象。
- 消息树使用新订阅发现（discovery）→ 已有订阅匹配（matching）两阶段。发现阶段独立提取未来候选，匹配阶段根据最新活跃订阅判断匹配并吸收已覆盖候选，剩余候选创建新订阅。匹配阶段有匹配且清单新增或被引用订阅变化时增量续审，复用发现阶段结果和匹配阶段对话。匹配阶段空匹配直接提交。历史补匹配暂缓，晚创建订阅可能漏配此前已提交的消息。
- 阶段提示词使用 `discovery.md` 和 `matching.md`，新 trace 和 adapter 请求的 `stage` 分别使用小写 `discovery`、`matching`。候选编号 `D1`、`D2` 保持不变，历史记录保留原值。阶段测试入口更名为 `test_discovery_matching.py`。
- 新匹配动作使用 `fulfilled`、`cancelled`、`advanced`、`delayed`、`unchanged`。提前和延期可带明确新时间，也可暂缺时间。`unchanged` 保留关系和原文证据，保持当前状态及计划。无匹配的消息保留空匹配结果。历史 `rescheduled` 数据继续兼容读取和执行。
- 消息树投递和 SA1 入队共用 `fes_shared.inbox` 的收件箱写入逻辑。`deliver --sa1-db` 用法不变，消息树和 SA1 仍使用各自的 SQLite 文件。

### 修复

- SA1 Worker 可按本条原文及理由拆分、重排和补充文章路径；目录变更按父子范围逐边审核，修订时核对父边意图和旧父级，拦截冲突合并指令及与正式名称、别名不符的逐字复用声明。Tagger 保持按需展开目录。
- SA1 将引文等普通字段错误和路径结构、对象身份错误分开修订。重复节点可按精确权限查目录、换身份或删除；达到修订上限后，局部坏链不再拖累同文独立有效路径，隔离明细写入审计。全局冲突、越权补丁和传输失败仍按失败处理。
- Worker 认可当前快照中确实展示过的完整父级定义；缺资料时可在连续修订中补查目录。共享 LLM 客户端默认仍关闭续轮工具，仅显式启用当轮传入的工具。
- SA1 Worker 默认保留已有有效 ID 且有原文引文的路径前缀；删除或替换已有前缀须提供同路径消息 ID、原文连续引文和冲突理由。新目录边要求读取实际父节点完整范围，明确命中父级排除项时进入现有修订流程。外引仅接受本轮成功 `web_fetch` 正文中的逐字片段，并明确外部资料不作为消息适用性证据。
- SA1 Worker 仅在判决依赖外部定义或范围时要求外引；非空外引仍须同轮成功 `web_fetch` 正文逐字支持，补证可清除无效旧引用后完整复核。链内 Worker 终态失败不再阻塞后续独立对象工单；`reparent.child_id`、重复路径行和重复 `new_nodes` 的反馈指向具体字段及修复方式。
- 消息树调度器等待同库正在分析的批次结束后，再判定到期订阅是否应标记为 `fail`。批次外的 `pending` 消息仍可能稍后才处理。
- 共享模型客户端读取并关闭 HTTP 错误响应后才释放并发名额。

## [v0.0.4] - 2026-12-15

### 新增

- [消息树 MVP](docs/message-tree-mvp.md) 支持原文留存、订阅状态与任务历史查询、到期结果回流和时序样例回放。消息树使用独立的 SQLite 文件，通过持久队列投递至 SA1 收件箱。现有 SA1 命令和数据库无需迁移。
- 新增 `fes_shared.llm`，集中提供三种模型协议的 HTTP 传输、路由配置解析、对话历史处理及业务无关的 JSON 修订组件。SA1 保留 `demo_superagent1.anthropic_messages`、`demo_superagent1.conversation`、`demo_superagent1.output_repair` 和 `demo_superagent1.model.ModelResult` 等既有导入兼容入口；Message Tree 改由共享 `ModelClient` 发送模型请求。

### 变更

- 消息树新决策的 `evidence` 使用必填 `quote` 和可选 `field`，通过 `fes_shared.quotes` 与 SA1 共享连续原文定位及有限等价匹配。新输出中的 `start`、`end` 作为未知字段反馈并精确删除，历史已存 JSON 继续原样读回。提示词、回放夹具和生成脚本同步采用仅引文格式，日历来源快照保留原始事件时间 `start`。
- [消息树提示词](docs/message-tree-model.md#prompt-evaluation) 增加已有订阅更新、未来材料提取、仅标题消息和引文修订示例。仅给出日期时提示模型使用当地全天窗口。后续评测重点比较单次合并和并行独立双路，默认调用方式保持不变。
- 消息树及 SA1 Tagger、Router、Worker 的单次分析内 JSON 修订沿用原始请求与后续轮次组成的连续对话。字段修订优先提交 `patches`，整稿回复逐项核对相对当前草稿的差异，仅接受允许路径内的改动，再执行完整业务校验。消息树使用精确的 `allowed_remove_paths` 授权删除。解析失败时按合法结构重新输出，Worker 继续区分字段修订和结构重写。
- 连续修订在 Anthropic Messages、OpenAI Chat Completions 和 Responses 中保留对应协议的 assistant 回复、工具调用和工具结果。是否命中供应商缓存及实际 token、费用变化需独立实测，连续对话本身不代表已有缓存收益。
- Worker 运行记录保存对话快照供检查点恢复使用。新消息、新提案和明确重新发起的分析建立独立请求链，历史失败与原验收记录继续保留。
- Worker 复用已有标签时默认沿用 Tagger 已提交的消息引文，`citations` 和逐条判断中的 `quote` 可以省略。只有新建、改名、合并、新增别名或需要额外消息依据的特殊判断才补充引文，外部资料要求保持不变。
- 修订会话由调用方分步驱动，模型请求和业务校验、写入仍由各自应用负责；快照可用于暂停后恢复，不会在恢复时自动重发请求或执行业务操作。

## [v0.0.3] - 2026-12-13

### 新增

- SA1 的 Tagger、Router、Worker 可独立覆盖模型、推理档和接口协议。未设置的字段继承全局配置，回放清单记录各环节实际使用的配置。
- SA1 支持原生 Anthropic Messages，可与 Chat Completions、Responses 一起按环节使用。新增全局和环节级 `--max-output-tokens` 配置。Anthropic 未显式设置时从网关模型元数据获取上限，获取失败会在回放开始前提示手动配置。回放清单和模型流水记录实际使用的上限及其来源。

### 变更

- SA1 持久调度分别限制 Tagger 和 Worker 的在途模型 HTTP 请求，默认各 4 个。未提交任务窗口默认取各自上限的两倍，即各 8 个，可用 `--window-multiplier` 调整。等待工具或按序提交的任务释放 HTTP 额度。
- SA1 Worker 在目录仅新增无关对象时沿用原判。任意父级路径上的共同祖先、名称或别名冲突，以及工单证据变化仍会触发续审。
- SA1 持久调度器在后台执行 Router 请求、过期重打标及 Worker 续审、修复和补证。模型等待期间可推进独立的打标、审核和交付任务。路由按消息顺序执行，审核按领取顺序提交，`batch_ordered` 仍在本批路由结束后才派发审核。

- SA1 Worker 驳回对象提案后，在原工单内先核对能否复用已有标签，仅在需要时进入新对象研究；两个阶段分别加载提示词。保留驳回与替代挂标的记录，允许带原文依据和理由以零标签结案，交付规则不变。
- SA1 Worker 发现审核快照变化时，携带候选判决、当前证据和结构化变更续审。续审格式错误会在原上下文内最多修复三轮，耗尽后再完整重审。提交前仍核对工单归属和最新证据，同名新标签须明确核对是否合并。
- SA1 Router 的最终动作收敛为 `new`、`attach`、`group`。同名称、同口径的在审和近期结案工单统一使用 `attach`，由写入事务根据目标的最新状态决定是否记录续审来源和轮次。自定义 Router 提示词或夹具应将原 `reopen` 改为 `attach`，并从统一的 `attach_candidate_ids` 读取目标。

- SA1 Router 首轮收到对象提案和候选工单的直接父级摘要，区分 Tagger 建议、获批对象的当前目录父级、已确认顶层及信息缺失等状态。Router 结合口径、原文证据和研究内容决定开单、挂接或归组。

### 移除

- 归档批量审核的旧 Python 导入入口 `demo_superagent1.review_batch`。批量审核函数从 `demo_superagent1.flow.review` 导入，命令行仍使用 `review` 子命令。

## [v0.0.2] - 2026-12-06

### 新增

- 增加统一回放入口 `python3 -m scripts.sa1_replay`。`inspect` 核对消息和批次清单；`replay` 生成独立源库、回执库、逐批快照和运行记录。两者支持 `--limit N`，按原顺序选取前 N 条并保留原有批次边界。
- 相同口径的后续提案可引用近期已结案工单并开启新一轮审核。默认窗口为最近活动后 7 天，可通过 `LLM_CONCLUDED_TICKET_REUSE_DAYS` 调整。相关提案可共享研究和来源，每条消息与候选仍保存独立判决。
- 建立本变更日志，并从项目首页和文档索引提供入口。

### 变更

- SA1 提示词集中到 [prompts/](demo_superagent1/prompts/README.md)，各角色正文、共享规则及修复变体可直接编辑各自的文本文件，下次模型调用重新读取。默认配置集中到 `demo_superagent1/config.py`，流水线按阶段组织在 `flow/`。现有命令、SQLite 格式和常用 Python 导入路径保持不变。CLI 和回放支持显式覆盖模型、接口、推理档及调度参数，未指定时继续读取原有环境变量或默认值。

- Python 的 `ModelAdapter().tag(...)` 默认使用分层对象目录，与 CLI 和回放一致。原 `tag_objects(...)` 调用改用 `tag(...)`。按需与全量两种目录读取模式均可使用。
- 仓库内回放统一使用 `demo_superagent1/testdata/messages.jsonl` 和 `demo_superagent1/testdata/manifest.json`。`inspect` 和 `replay` 省略输入路径时读取这套样例。追加消息及同 ID 的清单条目后，下次运行自动读取。早期合成样例生成器移入本地归档，日常维护直接编辑样例数据。
- 实跑默认协议改为 OpenAI Responses。使用 Chat Completions 的环境可显式设置 `LLM_API=openai-chat`。SA1 客户端移除原有的输出 token、模型请求超时和工具调用数量限制，继续记录耗时与用量；上游服务的限制仍适用。
- Tagger 提示词要求覆盖每个有独立原文证据的对象，选择原文支持的最细层级。找不到可直接挂标的匹配项时提交提案。首次提示词删除直接允许双空的条款。
- Worker 对象审核采用与 Tagger 一致的最细层级提示。Router 明确同口径在审、结案续审及相关研究归组的适用条件。字段修订、整稿重写和重试分别给出对应的 JSON 输出说明。
- Tagger、Router、Worker 的模型反馈指出出错字段、实际值和修正方式。普通字段补丁仍须遵守允许路径；Worker 完整审核结果若带有未定义的顶层字段，改用整稿重写，把可保留的信息归入合法字段，再校验和写入。

### 修复

- Router 的字段反馈指明常见误用键及本轮可执行的 JSON 示例。补交外引须返回同一来源的链接和引文，按来源核对后合并。
- Router 格式修正预算提高为首次之后最多三轮。Worker 一次反馈当前可判定的字段和引文错误。字段修订可接收只改了允许路径的完整稿，并转换成补丁复验。
- Tagger 首次给出通过校验的双空结果时，携带原文与目录做一次复查。复查后仍为空的消息进入 `needs_review`。
- 引文优先逐字定位。仅在指定消息中唯一定位时，兼容句首大小写和直引号、弯引号字形差异，并保存原文片段。数字、符号和词边界仍参与校验。
- 兼容模型把完整 JSON 对象包在单个 Markdown 代码块内的响应。保留原始响应和兼容命中记录，围栏外带说明或包含多个块的响应仍按格式错误处理。

- 将明确的 `upstream_stream_incomplete` 纳入现有的有界传输重试，当前模型轮次最多初次请求加三次重连。
- 审核失败现在计为终态，失败记录仍保留。全部关联工单进入终态后，消息有有效标签即可交付；没有有效标签则进入 `needs_review`。

### 移除

- 归档平面 Tagger 和旧提示词。现行入口使用分层对象提示词，移除 `taxonomy='legacy'`、`LLM_TAGGING_PROMPT_PATH`、摄取结果的 `prefilter` 字段及无实际作用的 `--retry-unresolved`。重试审核失败仍使用 `review --retry-failed`。
- 归档早期合成生成器的配套脚本，现行夹具测试直接校验统一样例包。Python 摄取入口移除未使用的 `on_error` 和 `worker_decisions` 参数。调用方可在摄取迭代外处理异常，并单独调用 `apply_worker_decision()` 应用人工决定。
- 移除 `decide` CLI 子命令和旧回放、评估入口。当前回放使用 `scripts.sa1_replay`，旧实验按归档说明复现。

## [v0.0.1] - 2026-12-03

- 发布 SA1 分层纯对象基线。`hierarchical` 默认按需查询目录，`hierarchical-full` 保留为全量读取对照。对象有稳定 ID 和父子关系；正式挂标保留逐字引文，对象历史支持直接查询及包含后代的去重查询。
- 随版本提供 84 条回归消息及清单。平面 MVP1、单 Worker MVP2、分层含状态三个旧版另行归档。软件发布版本与评分规范版本分别维护。

## 维护方式

- 开发时把重要变更写入 `Unreleased`，注明影响和必要的迁移操作。临时实验与逐条 Git 提交另有记录。
- 发布时只把本次发布包含的条目移到带版本号和日期的小节，补上发布链接，并把 `Unreleased` 的比较链接更新到新标签。

[Unreleased]: https://github.com/ZSQBFan/financial-event-subscriber/compare/v0.0.4...main
[v0.0.4]: https://github.com/ZSQBFan/financial-event-subscriber/releases/tag/v0.0.4
[v0.0.3]: https://github.com/ZSQBFan/financial-event-subscriber/releases/tag/v0.0.3
[v0.0.2]: https://github.com/ZSQBFan/financial-event-subscriber/releases/tag/v0.0.2
