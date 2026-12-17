# SA1 Worker 多层目录测试包

在仓库根目录运行以下命令。每项测试从同一份[预置目录](catalogue.json)建立独立的内存 SQLite 库。测试使用固定模型回复，执行真实的提案摄取、路由落库、审核快照、提交和交接逻辑。无需联网或配置密钥。

```bash
python3 -B -m unittest discover -s demo_superagent1/tests -t . -p 'test_review_tree*.py' -v
```

默认检查分树后的预期。下面前两项是相对旧版 `3874e7e` 的行为变化。要一并检查工具查询、空结果和恢复依赖，再运行 `python3 -B -m unittest demo_superagent1.tests.test_review_scope -v`。

## 目录与判定

三个根为 `Semiconductors`、`Energy`、`Cooling`。`Accelerator Cold Plates` 同时挂在 `Semiconductors` 与 `Liquid Cooling` 下。后者的根为 `Cooling`。目录可单独供 `scripts.sa1_replay` 的 `--catalogue` 使用。下面的时序变化由测试代码注入，单独加载目录不会触发这些变化。

| 场景 | 旧版行为 | 当前预期 |
| --- | --- | --- |
| 审核 Blackwell 时修改 Nuclear 定义 | 续审 1 次 | 0 次 |
| 为 Nuclear 新增无关别名 Atomic power | 续审 1 次 | 0 次 |
| 能源树先创建同名 Atlas | 续审后改名为 Atlas GPU，保留原 Atlas | 同左 |
| Nuclear 新增与提案 Atlas 同名的别名 | 续审后改名 | 同左 |
| 同父对象 Hopper 的范围变化 | 续审 1 次 | 同左 |
| 多父冷板的另一条父路径下新增对象 | 续审 1 次，两个根均可查到消息 | 同左 |
| 审核 Hopper 下的候选时移动其上级 NVIDIA | 续审 1 次，消息只归入迁移后的树 | 同左 |
| 能源树仅新增 Wind | 直接提交 | 同左 |
| 初审后 Router 将在审工单加入研究组 | 续审 1 次，共享研究，独立判决 | 同左 |
| 驳回半导体候选后从能源树复用 Nuclear | 目录不变，保留驳回记录、原文证据与接收回执 | 同左 |

[共享夹具](../../tests/review_tree_fixture.py)构造提案。[目录测试](../../tests/test_review_tree_changes.py)在初审准备完成与提交之间插入变更，核对续审次数、变化明细和最终挂标。[流程测试](../../tests/test_review_tree_workflows.py)覆盖中途成组与驳回后的替代查询。驳回场景要求 Worker 通过目录工具找到默认视图以外的 Nuclear，并核对最终的消息引文、接收回执和能源树查询结果。

这里用确定的先后顺序复现并发冲突，耗时不代表线上并行性能。固定回复也不用于评估模型判断质量。
