# Tagger Ready 离线中文金融消息集

本数据集包含 5 条独立编写的合成中文金融消息、12 个预置对象和 19 个确定性场景。适用场景包括空库、多层多树目录、多父节点，以及模型打标结束后、真实提交入口执行前发生的目录变化。全部文本采用合成来源标记，原文可逐字核验。

## 执行

在仓库根目录运行以下命令。

```bash
python3 -B -m unittest demo_superagent1.tests.test_ready_dataset -v
```

测试直接读取 [messages.jsonl](messages.jsonl)、[catalogue.json](catalogue.json) 和 [scenarios.json](scenarios.json)。每个场景使用独立内存数据库，通过 `prepare_tagger` 完成真实打标与门禁，提交一笔目录变化，再通过 `ingest_message(prepared=...)` 完成冲突校验、路由和交付。该交错固定了并发写入的关键先后关系，每轮结果可重现。

模型替身接在 `ModelAdapter.request` 边界，调用真实目录工具并保留 `name/arguments/result` 轨迹。生产打标、校验、目录失效判定、提交、Router、handoff 代码均正常执行。测试过程仅使用本地固定响应，无网络请求、计时等待或真实模型调用。

## 数据格式

- 消息文件每行包含 `id/origin/etype/title/body`，与普通消息入口的输入格式一致。
- 目录文件沿用 `scripts.sa1_replay.seed_catalogue` 的 `name/scope/aliases/parents` 格式。`GB200冷板` 同时归入 `GB200系统` 和 `服务器冷板`，两条路径都表达范围包含。
- 场景中的 `message` 引用消息 ID，`quote` 必须逐字出现在标题或正文中。`tag` 或 `proposal` 定义第一轮固定响应，`after_tag` 定义目录变更后模型识别出的已有对象。
- `tools` 按顺序运行目录查询，`parent_names` 在执行时转为真实对象 ID。空数组表示只读取一级目录。
- `change` 支持范围文本更新、别名替换、新增对象与父级替换。`null` 表示目录保持稳定。`trace` 可故意省略或损坏模型轨迹，`taxonomy` 可选择全量目录模式。
- `expected.tagger_calls` 包含准备阶段的第一次打标，值为 1 表示沿用，值为 2 表示提交前重打。`tags`、`proposal` 以及各祖先字段定义业务输出判据。
- `expected.tags` 记录最终直挂。非根单点先验证待审、零直挂和未交付，再通过真实 Worker 判决入口复用该对象。根单点可直接交付。两者都检查文章路径只包含原文支持的节点。

## 覆盖

| 场景 ID | 目录变化 | 打标次数 | 业务判据 |
| --- | --- | --- | --- |
| `unchanged` | 稳定目录 | 1 | GB200系统原文引文交付 |
| `unrelated_deep_change` | 未触及的电力树深层范围更新 | 1 | GB200系统交付 |
| `displayed_root_metadata` | 已展示的电力设备一级范围更新 | 2 | GB200系统交付 |
| `root_tag_hidden_descendant` | 根对象挂标后，未展示的深叶更新 | 2 | 算力硬件交付 |
| `lookup_hidden_same_tree` | 查到GB200系统后，其隐藏深叶更新 | 2 | GB200系统交付 |
| `children_hidden_same_tree` | 查询英伟达平台的一级子项后，更深叶更新 | 2 | GB200系统交付 |
| `lookup_miss_changes_without_proposal` | 全局查询未命中变成别树别名命中 | 2 | 已有GB200系统交付 |
| `lookup_other_tree_hidden_descendant` | 实际查询过的另一棵树深层更新 | 2 | GB200系统交付 |
| `lookup_miss_to_cross_tree_alias` | 新提案查询未命中变成已有别名 | 2 | 审核后复用机架电源 |
| `proposal_cross_tree_exact_name` | 别树新增同名对象 | 2 | 审核后复用浸没式电源 |
| `proposal_cross_tree_alias_without_lookup` | 提案名称成为别树已有对象别名 | 2 | 审核后复用机架电源 |
| `parent_move` | 冷板移除算力硬件父路径 | 2 | 液冷祖先召回，算力祖先不召回 |
| `multiple_parent_other_root_change` | 多父对象的另一条根树深叶更新 | 2 | 两条祖先路径都召回一次 |
| `full_taxonomy_fallback` | 全量目录模式下别树更新 | 2 | GB200系统交付 |
| `missing_trace_fallback` | 缺轨迹且别树更新 | 2 | 算力硬件交付 |
| `malformed_trace_fallback` | 未知工具轨迹且别树更新 | 2 | 算力硬件交付 |
| `empty_catalogue_proposal` | 空库保持稳定 | 1 | 石英布待审工单及原文证据 |
| `empty_catalogue_new_root` | 空库准备完成后新增一级对象 | 2 | 石英布待审工单及原文证据 |
| `lookup_miss_unchanged_unrelated_tree` | 查询仍未命中，别树深层更新 | 1 | 浸没式电源待审工单及原文证据 |

所有已有对象场景都检查数据库直接挂标、逐字引文、handoff 内容、接收确认和祖先去重召回。新对象场景检查待审状态、工单名称、消息证据及尚未生成交付。每条消息再次提交时必须返回 `already_processed`，且保持同一处理状态与调用次数。

## 验证记录与边界

2026-12-17 首轮在 scope 集成前运行 17 个初始场景，得到两个预期失败。`unrelated_deep_change` 和 `lookup_miss_unchanged_unrelated_tree` 都出现 `2 != 1`，验证旧整库指纹行为会对别树无关更新重打。之后补充了独立的全局未命中变化和跨树查询深叶场景，合计 19 个。

本组重点验证真实打标提交入口的目录有效性与业务结果。并发目录写入通过准备和提交之间的确定性交错构造。线程调度、Router背压、进程恢复由相应调度专项测试覆盖。固定模型响应验证的是工程判据，中文语义打标质量仍需独立模型评估。新对象场景以待审工单作为本组终点。
