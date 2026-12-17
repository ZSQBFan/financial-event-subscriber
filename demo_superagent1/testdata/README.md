# SA1 样例包

仓库用一对文件维护回放数据。[messages.jsonl](messages.jsonl) 每行一条消息，行序就是到达顺序。[manifest.json](manifest.json) 以 `message_id` 为键，记录样例来源和可选的评估标注。它们合并了原来的合成样例和公开来源扩展样例。[离线冒烟样例](examples/messages.jsonl)及其[固定对象目录](examples/catalogue.json)用于快速验证流程。

## 多层目录审核测试

第二套 [Worker 多层目录测试包](review_trees/README.md) 用预置目录和固定模型响应，在初审与提交之间改变目录或工单状态。它独立于默认消息库和 FIFO20 回放。

[Tagger Ready 离线中文金融消息集](tagger_ready/README.md) 覆盖空库、多层多树、多父目录、查询轨迹、并发目录变化与重打／沿用判据。

## 追加样例

1. 在消息文件末尾追加一个完整的 JSON 对象，填写唯一的 `message_id`、`source`、`title`、`body`、`published_at`、`url` 和 `tickers`。
2. 在清单中加入同 ID 的键。合成消息可用 `{"synthetic": true}`，来源网址可使用 `.example` 占位。公开来源消息填写 `"synthetic": false`，并在 `provenance` 中填写 `publisher` 和与消息一致的 `url`。按需填写 `expected_concept`、`tag_evidence` 等评估字段。用 `category: related` 时，`prior_message_id` 指向更早的同概念样例。
3. 在仓库根目录运行 `python3 -B -m scripts.sa1_replay inspect`。下次运行会读取新增条目，自动核对重复 ID 和清单覆盖，并按文件顺序计算批次。用 `--batch-size N` 调整每批条数。参考标注用于独立评估。

```bash
python3 -B -m scripts.sa1_replay inspect --batch-size 12
run_dir=$(mktemp -d)
python3 -B -m scripts.sa1_replay replay --batch-size 12 --output "$run_dir/replay"
```

回放自己的数据时，用 `--messages` 和 `--manifest` 指定路径。自定义清单也可用 `batches[].ids` 固定顺序和批次。

[运行说明](../../docs/sa1.md) · [样例测试](../tests/test_fixtures.py)
