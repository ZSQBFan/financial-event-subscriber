# SA1 提示词维护

提示词正文为 UTF-8 文本，按模型调用重新读取。开发时改对应的 `.txt` 即可让下一次模型调用读到新内容，无须重启 Python 进程。已经组装或发出的请求不受影响；要用同一批消息对照，使用新输出目录回放，避免沿用已有检查点，也不要在同一轮基准回放中途改词。用法见 [SA1 运行说明](../../docs/sa1.md)。

| 用途 | 文本文件 |
| --- | --- |
| 分层 Tagger、Tagger 修复的基础提示词 | [object-tagging-prompt.txt](object-tagging-prompt.txt) |
| 提案路由及动作纠正 | [router-prompt.txt](router-prompt.txt) |
| Worker 审核：现行分层对象、历史平面工单及两者共同规则 | [worker-object-intro.txt](worker-object-intro.txt)、[worker-legacy-intro.txt](worker-legacy-intro.txt)、[worker-review-rules.txt](worker-review-rules.txt) |
| Worker 补外引 | [worker-supplement-citations.txt](worker-supplement-citations.txt) |
| Worker 快照变更重审、整稿重写、字段修复追加说明 | [worker-reconsider-suffix.txt](worker-reconsider-suffix.txt)、[worker-rewrite-suffix.txt](worker-rewrite-suffix.txt)、[worker-field-repair-suffix.txt](worker-field-repair-suffix.txt) |
| Tagger / Worker 共用的重新生成、字段补丁提示词 | [repair-regenerate.txt](repair-regenerate.txt)、[repair-fields.txt](repair-fields.txt) |
| 用户消息中 JSON 输入前的说明 | [user-input-prefix.txt](user-input-prefix.txt) |

[加载器](__init__.py) 和 [模型适配器](../model.py) 按调用场景组装正文、追加提示和输入。共享规则只维护一份，历史工单仍使用原来的兼容提示。新拆出的模板可保留一个文件末尾换行，加载时会去掉这个末尾换行，由 Python 加上所需的拼接分隔符；原 Tagger 文件沿用以往行为。

实跑可在源库 `model_runs.prompt_text` 看每次调用组装后的实际文本，在 `model_runs.params_json` 查系统提示的 `prompt_sha256`。离线 `fake` 适合验证流程，标签质量需用模型实跑比较。
