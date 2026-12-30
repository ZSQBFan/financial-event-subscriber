# SA1 运行说明

已发布 SA1 `v0.0.3` 延续分层纯对象索引。当前 Unreleased 对象路径采用 AW/CW 双职责审核；本文同时说明 [Unreleased](../CHANGELOG.md) 的运行行为。对象节点有稳定 ID，目录边描述范围包含。正式挂标保留逐字引文，涨跌、幅度和条件随原文保存。

## 检查样例包

在仓库根目录运行。省略输入路径时读取仓库的 [消息与清单](../demo_superagent1/testdata/README.md)。本地扩充包可用 `--messages "$messages" --manifest "$manifest"` 显式指定。

```bash
python3 -B -m scripts.sa1_replay inspect
```

`inspect` 从实际 JSONL 推导消息数，核对重复 ID、清单覆盖和有序批次，报告批大小和输入哈希。带 `batches[].ids` 的清单决定批次边界。按消息 ID 编排的参考清单只核对成员，可用 `--batch-size` 指定批大小。显式传入 `--messages` 时可省略 `--manifest`。默认按文件顺序处理，省略 `--batch-size` 且清单未指定批次时作为一批。参考答案在模型输入之外。

## 持久化回放

```bash
run_dir=$(mktemp -d)
python3 -B -m scripts.sa1_replay replay --output "$run_dir/replay"
```

`replay` 创建独立源库、回执库和逐批快照，并保存归一化输入、模型配置与处理统计。默认 `fake` 只匹配已有对象。可用 `--catalogue` 载入固定目录用于离线验证，目录条目包含 `name`、`scope`，以及可选的 `aliases` 和 `parents`。固定目录省略时从空库开始。运行记录里的正式挂标、消息状态和调度错误用于运行诊断，评分口径和盲评独立执行。[评分规范](sa1-tagging-benchmark.md)

回放默认 `batch_ordered=False`，每条消息完成路由后即可进入审核。传入 `--batch-ordered` 时，整批消息路由结束后才开始审核。`run-manifest.json` 记录实际生效的 `batch_ordered` 值。

### 只回放前 N 条

`inspect` 和 `replay` 都支持 `--limit N`，其中 `N` 为正整数。先校验完整输入与清单，再按文件顺序选择最多 `N` 条，保留批次边界并截短最后一个入选批次。省略 `--limit` 时回放全部消息。限定条数时，运行清单同时记录原包条数、请求上限和实际选中条数。

```bash
run_dir=$(mktemp -d)
python3 -B -m scripts.sa1_replay replay --mode live --limit 5 --output "$run_dir/replay"
```

### 配置默认值与覆盖

默认值集中在 [config.py](../demo_superagent1/config.py)。同一项同时支持命令参数和环境变量时，优先级为 **显式参数 → 环境变量 → 内置默认值**。回放和 CLI 默认 `fake`；实跑加 `--mode live`。密钥从环境读取，不写入默认配置或回放清单。

| 设置 | 默认值或对应环境变量 | 显式参数 |
| --- | --- | --- |
| 模型、接口地址 | 实跑必填：`LLM_MODEL`、`LLM_BASE_URL` | `--model`、`--base-url` |
| 接口协议 | `LLM_API`，默认 `openai-responses`，也支持 `openai-chat`、`anthropic-messages` | `--api` |
| 推理档 | `LLM_REASONING_EFFORT`，默认 `low` | `--reasoning-effort` |
| 输出 token 上限 | `LLM_MAX_OUTPUT_TOKENS`，可选正整数 | `--max-output-tokens` |
| Chat Completions 上限字段 | `LLM_CHAT_OUTPUT_TOKEN_FIELD`，默认 `max_completion_tokens`，旧网关可选 `max_tokens` | `--chat-output-token-field` |
| 模型和联网密钥 | 实跑用 `LLM_API_KEY`，Worker 联网研究用 `DEEPSEEK_API_KEY` | 环境变量 |
| Tagger / 审核本地并发 | `LLM_TAGGER_CONCURRENCY` / `LLM_REVIEW_CONCURRENCY`，默认各 `4` | `replay`、`pipeline` 用 `--taggers` / `--reviewers`；`ingest`、`review` 用 `--concurrency` |
| 全流水线在途模型请求上限 | `LLM_DUAL_MODEL_CONCURRENCY`，默认采用审核并发值 | 环境变量；与 Tagger、Router、Worker 的本地并发槽共同生效 |
| Router 在途请求并发 | `LLM_ROUTER_CONCURRENCY`，默认 `4` | `replay`、`pipeline` 用 `--router-concurrency` |
| Router 消息积压 | `LLM_ROUTER_WINDOW`，默认 `4`，包含在途消息 | `replay`、`pipeline` 用 `--router-window` |
| 持久调度的未提交任务窗口倍数 | `LLM_WINDOW_MULTIPLIER`，默认 `2` | `replay`、`pipeline` 用 `--window-multiplier` |
| AW / CW Router / CW Worker 队列窗口 | `LLM_AW_WINDOW` / `LLM_CW_ROUTER_WINDOW` / `LLM_CW_WORKER_WINDOW`；默认分别沿用审核、Router任务、审核窗口 | 环境变量；等待中的 AW 会释放全局模型请求槽 |
| Worker 提交顺序 | 普通 `pipeline` 默认 `ready`，冻结批次 `replay` 默认 `fifo` | `--review-order ready` 或 `--review-order fifo` |
| 单个模型适配器的工具并发 | `LLM_TOOL_CONCURRENCY`，默认 `8` | `--tool-concurrency` |
| 证据更新后的额外审核次数 | `LLM_MAX_RE_REVIEWS`，默认 `2` | `replay`、`pipeline`、`review` 用 `--max-re-reviews`（可传 `0`） |
| 已结案标签工单的续审窗口 | `LLM_CONCLUDED_TICKET_REUSE_DAYS`，距最后活动默认 `7` 天，`0` 关闭 | 环境变量 |
| 调度交付尝试次数 / 空闲轮询间隔 | 默认 `4` 次 / `0.1` 秒 | `replay`、`pipeline` 用 `--delivery-attempts` / `--poll-interval` |

CLI 的模型选项放在子命令前，调度选项放在 `pipeline` 后；回放选项统一放在 `replay` 后。例如：

```bash
python3 -B -m demo_superagent1.cli --db "$source_db" --mode live --model "$model" \
  pipeline --sink-db "$sink_db" --taggers 2 --reviewers 1
python3 -B -m scripts.sa1_replay replay --mode live --model "$model" \
  --taggers 2 --reviewers 1 --limit 5 --output "$run_dir/replay"
```

### 按环节选择模型和协议

Tagger、Router、Worker 可分别设置 `--<stage>-model`、`--<stage>-reasoning-effort`、`--<stage>-api`、`--<stage>-max-output-tokens` 和 `--<stage>-chat-output-token-field`，其中 `<stage>` 为 `tagger`、`router` 或 `worker`。CWResearchRouter 使用 Router 环节模型配置；AW 与 CW 使用 Worker 环节模型配置，但采用不同提示词、输出契约和工具策略（AW 无工具，CW 仅有 CW 只读工具）。对应环境变量为 `LLM_<STAGE>_MODEL`、`LLM_<STAGE>_REASONING_EFFORT`、`LLM_<STAGE>_API`、`LLM_<STAGE>_MAX_OUTPUT_TOKENS` 和 `LLM_<STAGE>_CHAT_OUTPUT_TOKEN_FIELD`。每个字段依次取**环节参数 → 环节环境变量 → 全局配置**。初次调用、复查、补交与修复均沿用所属环节的配置。

各环节共用 `LLM_BASE_URL` 或 `--base-url`。网关按模型分组发放密钥时，可在环境中分别设置 `LLM_TAGGER_API_KEY`、`LLM_ROUTER_API_KEY` 和 `LLM_WORKER_API_KEY`，其余环节继续使用 `LLM_API_KEY`。

下面的命令展示同一次 SA1 回放中 Tagger、Router、Worker 分别使用不同模型和协议的配置方式。环节命令参数覆盖同名环节环境变量，环节环境变量覆盖全局模型参数；接口地址可通过 `LLM_BASE_URL` 或 `--base-url` 共用，密钥从环境变量读取。

```bash
export LLM_API_KEY='GATEWAY_KEY'
python3 -B -m scripts.sa1_replay replay --mode live --limit 1 --output "$run_dir/stage-config" \
  --base-url https://MODEL_GATEWAY/v1 \
  --tagger-model MODEL_A --tagger-api anthropic-messages --tagger-reasoning-effort low \
  --router-model MODEL_B --router-api openai-chat --router-reasoning-effort low \
  --worker-model MODEL_C --worker-api openai-responses --worker-reasoning-effort high
```

```bash
python3 -B -m scripts.sa1_replay replay --mode live --limit 1 --output "$run_dir/mixed" \
  --base-url https://api.savorheart.com/v1 \
  --tagger-model claude-haiku-5-5 --tagger-api anthropic-messages --tagger-reasoning-effort low \
  --router-model deepseek-v4.1-flash-1017 --router-api openai-chat --router-reasoning-effort low \
  --worker-model claude-haiku-5-5 --worker-api openai-responses --worker-reasoning-effort high
```

一轮回放可混用 Anthropic Messages、Chat Completions 和 Responses。Anthropic 可直接使用网关根地址，例如 `https://api.savorheart.com`，SA1 会补上 `/v1`。混用时可将共享地址设为 `https://api.savorheart.com/v1`。`run-manifest.json` 的 `stage_models` 记录各环节生效的模型、协议、推理档，以及实际使用的输出上限和来源。顶层字段保留全局配置，`model_runs` 记录实际发出请求的配置。恢复旧库时会继续复用已完成的阶段检查点。需要用新配置重跑已完成的阶段时，从清单回放到新目录。

配置输出上限后，Anthropic Messages 发送 `max_tokens`，Responses 发送 `max_output_tokens`，Chat Completions 默认发送 `max_completion_tokens`。旧 Chat 网关需要 `max_tokens` 时，可为该环节设置 `--<stage>-chat-output-token-field max_tokens`。未设置输出上限时，两种 OpenAI 协议省略上限字段。Anthropic Messages 则使用同一网关、模型和密钥查询 `GET /v1/models/{model}`。若返回正整数 `max_tokens`，生成请求使用该值。若查询失败或缺少有效上限，SA1 会在创建回放目录和发出生成请求前停止，提示为对应环节传入 `--<stage>-max-output-tokens`。显式配置后跳过查询。

SA1 保留旧版网络请求行为，忽略 `LLM_TIMEOUT`，模型请求没有客户端超时。工具调用数和轮次由业务需要决定。每次模型调用及其网络尝试分别记录耗时。断流会按当前模型轮次重试，最多首次请求加三次重连。上游因输出长度停止时，即使收到可解析的 JSON，该响应也会记为不完整。

CLI、回放和 Python 的 `ModelAdapter().tag(...)` 默认都使用 `hierarchical`，按需展开目录或按名称查找对象。传入 `--taxonomy hierarchical-full` 或 Python 参数 `taxonomy='hierarchical-full'` 可全量读取同一目录，用于成本对照。平面打标实验的复现入口见 [历史归档](sa1-legacy-archive.md)。

模型响应优先按裸 JSON 对象解析。若正文恰好是一个带 `json` 标记或无语言标记的 Markdown 代码块，且块内为完整 JSON 对象，SA1 剥除一层围栏后执行相同的字段与业务校验。围栏外带说明、多个块或截断对象仍触发格式错误。原始响应保存在 `model_runs.response_json`，兼容命中记为 `model_runs.params_json` 中的 `output_normalization: markdown_json_fence`。

模型收到可修复的输出错误时，反馈会列出字段路径、实际值和修正依据。单次分析中的 JSON 修订保留初始请求、既有 assistant 可见回复与工具往返，每轮向同一对话追加本轮反馈。字段修订、格式重答和结构重写分别说明预期输出。三种协议保留各自的消息和工具块格式，修订轮关闭工具。供应商缓存命中和费用变化需根据实际响应单独测量。

Tagger、Router 与 Worker 的字段修订优先返回 `{"patches":[{"path":"/字段路径","value":"新值"}]}`，每条只含 `path` 和 `value`。允许路径来自本轮 `allowed_paths`，补丁应用后重新执行完整业务校验。整稿回复先与当前草稿逐项比较，只有差异全部落在允许路径内才转换为补丁。删除字段、缩短数组或改动其他路径会反馈具体位置。JSON 解析失败时重答完整对象，Worker 的未知字段需结构重写时按合法字段重答。共享修订器另支持精确的 `allowed_remove_paths` 与 `{"op":"remove","path":"/字段路径"}`，消息树通过该接口授权具体删除，`value: null` 表示写入 JSON null。

连续历史按消息、提案和研究阶段隔离。新消息、目录变化后的重新打标、Tagger 有效双空复查、Worker 新续审或完整重审，以及替代方案的新研究阶段均建立各自的初始请求，之后的格式修订在本次请求链内续聊。Router 同一提案的摘要/详情读取及修订保留连续历史，每个新提案重新开始。

`ModelResult.conversation` 保存 `api`、`system` 和 `messages`。`model_runs.prompt_text` 保存当次请求实际输入，`response_json` 保存该轮结果及对话快照。Worker 恢复检查点时使用保存的对话。较早的检查点可从原 `prompt`、原始响应及已有工具结果恢复可见上下文，缺少原工具 ID 的结果以 `previous_tool_results` 补充。仍有 ID 的未完成工具调用会配上明确的执行错误结果，以便下一轮满足协议配对要求。

Tagger 首次输出有效双空会复查一次，第二次仍为空则进入 `needs_review`。引文优先逐字匹配。句首大小写或等价引号字形不同但能唯一定位时，写入对应原文。数字、符号和词边界参与校验。

Worker 同一轮反馈可同时列出可独立判断的格式与引文错误，并给出已核对的原文摘录。字段修订沿用补丁协议。Worker 回传整稿时，程序将允许路径内的改动转换为补丁并执行完整校验，发现越界改动或删除则反馈对应路径。完整决定含未定义的顶层字段时，仍在三轮预算内要求重写，把有依据的信息归入合法字段。

Legacy `tag_review` Router 按提案与已有成员的关系选择 `new`（独立审核）、`attach`（关联另一条消息的同名称、同口径工单）或 `group`（名称或口径不同，但可共享研究）。`attach` 的目标可处于路由中、排队中、审核中或已结案且仍在窗口内。代码在写入事务中复核资格，按目标当时的状态建单。目标若已结案，新工单记录 `reused_from` 并递增轮次，历史挂标及旧判决继续保留。

Legacy Router 对疑似同义、同对象不同叫法的提案优先用 `inspect_detail` 核对证据、定义和研究。详情审计与 `proposal_inspections` 在同一事务写入。两端都已建单时，系统将关联写入 `ticket_inspections(ticket_id, inspected_ticket_id)`，保留从新工单到被读工单的方向。`inspect_outline` 仅记审计。派单和审核按两个方向读取这些关联，详情关联本身不改变研究组。

持久调度器分别限制 Tagger、Router、Worker 的本地并发，并以 `LLM_DUAL_MODEL_CONCURRENCY` 限制全流水线实际在途模型 HTTP 请求总数。双职责队列 `AW_QUEUE`、`CW_ROUTER_QUEUE`、`CW_WORKER_QUEUE` 各有独立的未提交窗口；AW 等待 CW 时释放请求额度。工具等待、请求之间的间隔及结果等待提交时也会释放实际请求额度。

### 双职责对象路径

- 每条对象路径以独立 `TAGGER_AW` 票据由 AW 审核文章适用性、路径和逐字引文。已知对象路径无目录请求时走 AW-only；未知对象、父级缺失、别名冲突或显式目录意图先建 `TAGGER_CW`，CW 返回 provisional snapshot 后才由 AW 裁决。AW 的原子 `catalog_requests` 由 Coordinator 建 `AW_CHILD_CW`，CW 完成后恢复对应 AW。
- `TAGGER_CW` 与 `AW_CHILD_CW` 每票都经 CWResearchRouter LLM 选择 `new`、`attach` 或 `group`，即便没有精确候选也要调用；代码限制候选只能是 CW 工单。`attach/group` 表示研究复用，不表示合并对象或建立目录边。CW 获得完整冻结对象定义/边投影；工单原文与关联证据读取限定在本票及已验证的 CW 研究链。CW 工具不联网，CW 输出不接受无本轮抓取证据的 external citations；AW 不提供目录写入工具。
- [单判决协议](sa1-dual-worker-requirements.md#4-角色输出)：AW 给 `article_assessment`，CW 给对象结论和 `edge_decisions`。同组可按已验证的前序临时引用复用对象。AW `reject` 整路径无写入；`does_not_apply` 和 `unresolved` 仅不挂末端，保留有依据的上级。Final Gate 复核证据、各票实际依赖和父级范围，再原子提交。已完成请求全重复时只在原预算内纠正一次，不重派 CW。
- `ready` 允许独立 ticket 就绪即审核；`batch_ordered=True` 等待有限批次 inbox 清空且所有初始 `TAGGER_CW` Router 路由结算后，再开放 AW/CW review，Router 和 Tagger 可继续并发；AW_CHILD_CW 不会重开初始批次屏障。显式 `--retry-failed` 才重开终态 typed failure，并复用原 CW ticket，不重复 Tagger 或已完成交付。
- 同文章的路径按 AW 持久登记顺序处理，已有文章屏障的 AW 在恢复后优先完成。提交或失败时原子释放屏障，恢复时也会清理旧快照中终态票据的残留标记，显式重试保持在途 owner 优先。同路径 CW 的 Router 与 Worker 单飞，前序 provisional 落账后即可继续；下一路径等待前一路径 Final Gate 提交或失败，首次审核读取当时的正式目录。显式批次仅允许初始 Router 提前路由，Worker 仍遵守文章顺序。不同文章可并行，实际目录端点、名称或别名冲突保持互斥，共同祖先根和研究关联仅影响软优先级。

`batch_ordered=True` 保留整批路由结束后再审核的批次屏障。

### Legacy `tag_review` 路由与工单链

实际非对象 legacy proposal 与历史 `tag_review` tickets 继续由旧 Router/Worker 链处理。普通流水线中的 Tagger 按就绪顺序校验和交接，Router 按登记顺序领取；提案间并行推理，结果通过校验后即可提交。Router 的提案任务窗口默认为请求并发上限乘窗口倍数（默认 `8`）；消息积压窗口单独控制。等待前序审核的已路由成员不占 Router 请求额度。

Legacy Router 可以查看待路由、路由中、待审核、审核中以及复用窗口内已完成工单。候选列表提供摘要及链位置，概要和详情仍按需读取，详情查阅关系持久化。成链目标须已开始路由且早于当前成员，待路由提案可查阅但不可成链。`new` 保持独立，`attach` 与 `group` 保留业务区别，同时把当前未审核的成员及其后继追加到目标链尾。每张工单保持独立证据和裁决。

Legacy `tag_review` Worker 仅领取各链最早未正常结算的成员。该成员路由完成、其消息全部legacy提案路由完成且同消息无其他审核占用后，才进入优先级排序。不同链可按完成顺序推进，链内逐单提交。运行中追加仅更新队列，不因新空研究组或链尾变化重审当前成员；证据、目录和实际研究变化仍参与提交校验。相关链技术失败时等待恢复，无关链继续推进。单条消息交付无需等待属于其他消息的链尾。完整要求见 [工单链需求](sa1-router-chain-ready.md)。

排查积压时，`peak_router_jobs` 统计交接中的消息数峰值，`peak_router_tasks` 统计已领取且尚未提交的提案数峰值，`peak_router_requests` 统计实际在途模型请求峰值。普通流水线会保留同消息内已成功的路由。失败时可查 `proposal_routes.failure_kind` 和 `error`，修复后使用 `--retry-failed` 恢复。

`run_pipeline` 的 `review_order` 控制 legacy Worker 和双职责队列顺序。普通模式默认 `ready`，独立工单就绪后即可提交；冻结批次回放默认 `fifo`，按领取顺序提交。切回 `fifo` 只改变调度优先级，保留双职责目录视图与 Final Gate。

Legacy Router 每个提案首次选择后最多修正三次，读取摘要、详情和 HTTP 重试单独计数。每个「消息 × 候选」均有独立工单和判决。同组依次审核，后续工单可以读取先前的研究、来源和决定，组与组之间可并发。

### 工单派发与分树审核

Legacy `tag_review` 的两种顺序都要求同一非空研究组或证据消息有交集的工单依次审核。每次派单重新核对在途工单的归属，直到结案才释放占用。`ready` 先让长时间被跳过的合格候选获得优先权，再依次选择与在途工单无详情关联的异树候选、未知树候选、同树候选，最后选择有详情关联的候选。同树或详情关联只作软避让，有合格工单就继续派发，不为避让空等，也不另加同树或关联并发上限。FIFO领取与提交次序仍按相应队列策略处理。

Tagger 从原文支持的最大业务对象向下组织一条或多条有序路径。每个节点都保留引文，全部获批节点构成消息的直接标签。当前 typed 流程由 AW 决定文章路径；缺根、跳级、非根单点、未知对象或目录变更需要 CW 与 AW 分别处理。完整命中已有根到目标的路径不会自动建目录边；文章节点相邻也不推导父子关系。各层都是可直接挂标的普通对象。详见[路径与目录规格](sa1-tag-paths.md)。

Legacy分树派单沿当前目录的全部父路径求根。没有有效父级时，只用本条消息中来源为 `superagent-1` 的直接挂标，以及同组已批准或修改后批准的最终对象。两类线索按对象 ID 去重，每个对象为每个可达根投一票。票数相同则比较树中有效可挂标对象的去重数量，仍相同则按根 ID 升序选取。没有有效票时保持未知。

Legacy对象 Worker 默认收到相关树的完整对象、所有顶层节点的业务信息及其他根的一层轻量子节点索引。可用 `review_catalog` 查精确名称、别名或 ID，`object_lookup` 按片段查找，`object_children` 读直接下级，`object_details` 读详情。判决的 `used_root_ids` 记录实际用于比较或排除的根。双职责 CW 则接收完整冻结对象定义和目录边投影，并用独立 CW-only 读取工具。

Legacy Worker 与 typed Final Gate 均在提交时复核工单归属、消息证据、目录依赖及实际判决目标。Legacy 目录查询包含空结果，查空后出现匹配别名也会触发续审；typed Final Gate按被引用对象定义和相关边检查目录漂移。Tagger 在层级实跑中复核根目录、查询结果与路径依赖，轨迹不足时重新打标。

Legacy详情关联工单若已先结案，Worker 初审会收到其最终落地且当前可挂标的对象，按最终对象而非原提案名比较。若当前判决将新建对象，建标前发现关联工单的并发结果发生变化，即使双方属于不同树，也将变化并入已有增量复核。Worker 可用 `keep` 并说明两个对象为何保持独立，或显式修订为复用已有对象；程序不自动合并，也不增加相似度判断。仅有关联记录且产生可用最终对象时才有这道补查，未读取详情的疑似同义提案仍可能漏判。

Legacy Worker 需要续审时收到上轮候选判决、当前证据和变化条目。可按需查询当前目录、相关工单和消息历史。`keep` 沿用原判，`revise` 提交完整修订，`full_review` 请求完整重审。续审遇到 JSON 解析或字段错误时，在同一份续审证据与变更上下文中最多修复三轮。可解析时按字段路径修补并重验，JSON 解析失败时按本轮预期格式重答，出现未定义字段时重写续审 JSON 并搬回有效信息。格式修复预算耗尽后才回退为完整重审。程序在写入事务内再次复核归属、快照及已查询结果。`model_runs` 记录续审回复、逐轮修复调用及用量、变化、上轮调用 ID 和回退原因。重启时，只有快照和已查结果仍匹配的候选才会恢复。

Legacy `tag_review` Worker 的对象提案确认 `reject` 后，仍按原两阶段替代研究流程处理。typed AW/CW 对象路径由 Final Gate 处理 reject/does_not_apply：结果可写入审计，但不产生目录、路径、消息标签或交付副作用。

正式交付要求路由完成、所有关联legacy/typed工单进入终态，且消息至少有一个有效标签。耗尽重试的工单以失败终态保留记录。其他工单结案后，消息可带已通过的标签正式交付。若没有有效标签（包括有效 reject 导致零路径），消息进入 `needs_review`。

## 查询与恢复

```bash
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" objects
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" message-paths "$message_id"
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" path-history "$industry_id" "$product_id" --start
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" object-history "$object_id" --include-descendants
python3 -B -m demo_superagent1.cli --db "$run_dir/replay/sa1.sqlite" export "$run_dir/handoffs.jsonl"
```

`objects --lookup NAME` 查对象，`objects --children OBJECT_ID` 查直接下级。`object-history` 默认只查直接挂标，加 `--include-descendants` 汇总后代并按消息去重。`message-paths` 读取文章链和引文。`path-history` 要求所有给定 ID 按顺序出现在同一条链中，允许中间还有其他对象，加 `--start` 要求从首个给定 ID 开始。交付协议 `1.2` 的 `tag_paths` 保留各条链，`tags` 保留去重并集。

本轮开发版使用新库。旧库缺少原文路径时，请从原清单重放到新目录。平面版复现见[历史归档](sa1-legacy-archive.md)。要继续处理本版已有库的队列，用 `pipeline --sink-db "$run_dir/replay/sink.sqlite"`，加 `--retry-failed` 重试失败项。恢复时沿用原来的 `--mode`、`--taxonomy` 和模型环境。

打开已有数据库时自动创建 `ticket_inspections` 及索引，保留原有工单和判决，不回填历史详情读取记录。

## 开发从哪里入手

| 位置 | 职责 |
| --- | --- |
| [cli.py](../demo_superagent1/cli.py)、[sa1_replay.py](../scripts/sa1_replay.py) | 命令入口；解析参数，调用同一套流水线 |
| [config.py](../demo_superagent1/config.py)、[提示词维护](../demo_superagent1/prompts/README.md) | 运行默认值与参数定义；各角色、修复提示词的独立文本及调试入口 |
| [flow/intake.py](../demo_superagent1/flow/intake.py)、[flow/routing.py](../demo_superagent1/flow/routing.py)、[flow/dual_intake.py](../demo_superagent1/flow/dual_intake.py) | 消息摄取、Tagger 校验与检查点、legacy 提案路由及 typed path 票据映射 |
| [flow/review.py](../demo_superagent1/flow/review.py)、[flow/worker.py](../demo_superagent1/flow/worker.py) | 并发审核、证据更新重审、校验并应用审核决定 |
| [flow/dual_worker.py](../demo_superagent1/flow/dual_worker.py)、[flow/cw_routing.py](../demo_superagent1/flow/cw_routing.py)、[flow/dual_cw_tools.py](../demo_superagent1/flow/dual_cw_tools.py)、[flow/dual_final_gate.py](../demo_superagent1/flow/dual_final_gate.py) | AW/CW 合同、CW研究路由与隔离工具、最终目录/文章提交门禁 |
| [flow/dual_scheduler.py](../demo_superagent1/flow/dual_scheduler.py) | 三队列、claim/recovery、目录冲突锁、CW依赖与有界stale re-review |
| [flow/review_dispatch.py](../demo_superagent1/flow/review_dispatch.py)、[flow/review_trees.py](../demo_superagent1/flow/review_trees.py)、[flow/review_scope.py](../demo_superagent1/flow/review_scope.py) | 就绪队列和派单顺序、按当前目录求根与投票、Worker 目录工具和快照依赖 |
| [flow/handoff.py](../demo_superagent1/flow/handoff.py)、[flow/scheduler.py](../demo_superagent1/flow/scheduler.py) | 生成与确认交付；调度 SQLite 中的摄取、审核和交付任务 |
| [flow/ledger.py](../demo_superagent1/flow/ledger.py)、[flow/tickets.py](../demo_superagent1/flow/tickets.py) | 阶段账本、模型运行记录和工单查询 |

[db.py](../demo_superagent1/db.py) 管 SQLite schema 和兼容迁移，[objects.py](../demo_superagent1/objects.py) 管对象目录及查询，[model.py](../demo_superagent1/model.py) 管模型调用。批量审核函数 `review_batch` 位于 [flow/review.py](../demo_superagent1/flow/review.py)。原有 [pipeline.py](../demo_superagent1/pipeline.py) 和 [durable_pipeline.py](../demo_superagent1/durable_pipeline.py) 保留常用导入路径。

`fes_shared.llm` 提供共享路由解析、三种协议的 HTTP 客户端及结构化输出修订原语。SA1 仍通过 `ModelAdapter` 维护其业务请求流程；`demo_superagent1.output_repair`、`demo_superagent1.conversation`、`demo_superagent1.anthropic_messages` 和 `demo_superagent1.model.ModelResult` 保留为兼容导入入口。共享客户端使用 Python 标准库 HTTP 能力，不要求安装供应商 SDK。

[测试与历史归档索引](README.md)
