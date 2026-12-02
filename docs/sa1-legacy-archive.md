# SA1 旧版归档索引

`main` 从软件 `v0.0.1` 起以分层纯对象为开发基线。三条本地 Git 标签固定旧版源码，克隆发布仓库时可通过本地归档 bundle 导入这些标签。

| 旧版 | 本地 Git 标签 | 快照依据 |
| --- | --- | --- |
| 旧 MVP1（平面标签） | `archive/sa1-old-mvp1` | 原 84 条回放源码，清单内文件哈希全部匹配 |
| 旧 MVP2（单 Worker） | `archive/sa1-old-mvp2` | 同一提交内独立的 `demo_superagent1_singel`，清单内文件哈希全部匹配 |
| 旧分层（含状态） | `archive/sa1-old-stateful` | 11 月 29 日定向复测源码，清单内 16 个文件哈希全部匹配 |

旧分层最初的 84 条回放另有四个源码文件与定向复测版不同。原始回放的清单、SQLite 快照与结果仍可用于复核原始指标。归档标签对应的是定向复测版。

本地 `archive/2026-12-03-sa1-legacy/` 保存 Git bundle、旧工作树改动副本和回放清单。原始回放、定向复测和逐条盲评保存在本地 `artifacts/` 下的原目录。两个平面版修复后的工作副本可从 `main-pre-release/` 恢复。用下面的命令从主仓库创建只用于查看的独立工作树，替换 `TAG` 为表中的标签。

```bash
git worktree add --detach /path/to/old-sa1 TAG
```

[原 84 条回放报告](viking://user/zsqbfan/resources/financial-event-subscriber/2026-11-28-sa1-expanded84-terra-low-results.md) · [四版评测](viking://user/zsqbfan/resources/financial-event-subscriber/2026-12-03-sa1-v02-four-arm-pilot.md)
