# SA1 提示词维护

提示词正文为 UTF-8 文本，按模型调用重新读取。开发时改对应的 `.txt` 即可让下一次模型调用读到新内容，无须重启 Python 进程。已经组装或发出的请求不受影响；要用同一批消息对照，使用新输出目录回放，避免沿用已有检查点，也不要在同一轮基准回放中途改词。用法见 [SA1 运行说明](../../docs/sa1.md)。

| 用途 | 文本文件 |
| --- | --- |
| 分层 Tagger 业务规则、完整输出与复查、字段修订补充说明 | [object-tagging-prompt.txt](object-tagging-prompt.txt)、[object-tagging-output.txt](object-tagging-output.txt)、[tagger-reconsider-suffix.txt](tagger-reconsider-suffix.txt)、[tagger-field-repair-suffix.txt](tagger-field-repair-suffix.txt) |
| 提案路由及动作纠正 | [router-prompt.txt](router-prompt.txt) |
| Worker 审核：现行分层对象、历史平面工单及两者共同规则 | [worker-object-intro.txt](worker-object-intro.txt)、[worker-legacy-intro.txt](worker-legacy-intro.txt)、[worker-review-rules.txt](worker-review-rules.txt)、[worker-review-output.txt](worker-review-output.txt) |
| Worker 补外引 | [worker-supplement-citations.txt](worker-supplement-citations.txt) |
| Worker 驳回后核对旧标签、按需研究新替代对象 | [worker-replacement-lookup.txt](worker-replacement-lookup.txt)、[worker-replacement-research.txt](worker-replacement-research.txt) |
| Worker 快照变化续审、完整重审、整稿重写、字段修复 | [worker-reconsider-suffix.txt](worker-reconsider-suffix.txt)、[worker-full-re-review-suffix.txt](worker-full-re-review-suffix.txt)、[worker-rewrite-suffix.txt](worker-rewrite-suffix.txt)、[worker-field-repair-suffix.txt](worker-field-repair-suffix.txt) |
| Tagger / Worker 共用的重新生成、字段补丁提示词 | [repair-regenerate.txt](repair-regenerate.txt)、[repair-fields.txt](repair-fields.txt) |
| 用户消息中 JSON 输入前的说明 | [user-input-prefix.txt](user-input-prefix.txt) |

[加载器](__init__.py) 和 [模型适配器](../model.py) 按调用场景组装正文、追加提示和输入。字段补丁轮次加载业务规则和补丁契约。首次审核、全量重新生成和整稿重写加载完整输出规则。模板末尾可保留一个换行，拼接分隔符由加载器管理。

实跑可在源库 `model_runs.prompt_text` 看每次调用组装后的实际文本，在 `model_runs.params_json` 查系统提示的 `prompt_sha256`。离线 `fake` 适合验证流程，标签质量需用模型实跑比较。
