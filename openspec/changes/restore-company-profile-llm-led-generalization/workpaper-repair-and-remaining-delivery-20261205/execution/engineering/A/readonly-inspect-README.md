# 6.GV B3 只读辅助

只调用冻结 `CompanyProfileReadService.research_profile`，再整理当前 `fact != None` 的事实和所属原文。不会产生来源支持真值、经济去重或质量结论。用于 A 独立阅读，不参与正式执行。

每个命令先启动项目环境；无需激活环境，使用已有 Quote Python。默认 stdout；需要保存时使用 `--out` 指向本辅助目录内尚不存在的文件，拒绝覆盖。

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gv-inspect-20261205/inspect.py stock 920015.BJ --root /home/python/Quote/data/QuoteBak/company-profile-6gv-b2-20261205/plans/jinhua/output --format markdown
```

整股 JSON：去掉 `--format markdown`。同股特定事实：添加 `--fact-id ps-f1`，可重复；为排除跨读次同名事实歧义，再添加 `--reading-work-id bp-work-03f5f827267bac431e2ed189`。未匹配的 ID 写入 `unmatched_fact_ids`，不会复活历史或隔离事实。

旧 GU 安全稿示例：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gv-inspect-20261205/inspect.py stock 603899.SH --root /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/execution/delivery --fact-id BS-001 --format markdown
```

两接续资源（不读取/消费模型语义正文）：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gv-inspect-20261205/inspect.py resources --root /home/python/Quote/data/QuoteBak/company-profile-6gv-b2-20261205/plans/jinhua/output --root /home/python/Quote/data/QuoteBak/company-profile-6gv-b2-20261205/plans/tielong/output --format markdown
```

`resources CODE --root OUTPUT_DIR` 可限制股票；省略全部 `--root` 时读 13 家 runtime 和两接续的资源元数据。`--format json` 为完整机器结果。

允许的 OUTPUT_DIR 仅四处，既有文件只读，不复制 pack、不建临时 namespace：

| 资料 | OUTPUT_DIR |
|---|---|
| 13 家正式运行的可用稿 | `/home/python/Quote/data/QuoteBak/company-profile-6gv-runtime-20261205/output` |
| 锦华接续 | `/home/python/Quote/data/QuoteBak/company-profile-6gv-b2-20261205/plans/jinhua/output` |
| 铁龙接续 | `/home/python/Quote/data/QuoteBak/company-profile-6gv-b2-20261205/plans/tielong/output` |
| 旧 GU 安全交付 | `/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/execution/delivery`（也接受其 `records`） |

`stock` 没有稿时返回 `missing`，不启动任何工作。13 家的上述读取命令是工具用法，不表示 B3 已阅读这些模型稿或完成质量评估。

事实身份保留 `(reading_work_id, fact_id)`。正文及实际存续指标在 `fact`；原指标、主体/期间/不确定性单独标为 context only，`metric_gaps`、`metric_source_indices`、主体限制和使用原因按原投影保留。不得拿原指标补回被隔离数值。

每条引用只查该读次 record 的 `workpaper.evidence[evidence_id]`，保留 document_version、章节、physical_pages，指向股内唯一 `sources[].source_span`。quote/start/end/page 原样保留；Markdown 不压空格、不重排表格、不猜直接/间接列。仅按同文档同物理 span 去重展示，不合并事实。`--fact-id` 同时收窄关联读次与缺项，整股时保留所有原 gap 的 active 等标记。

资源绑定只用本 root 对应冻结/计划中的 `output_root`、`checkpoint_root`、`run_id`：HTTP run_id 就是 task_id；两接续分别为 `6gv-saved-jinhua`、`6gv-saved-tielong`，授权计划来自 pair/plans。实际数值取精确 `checkpoints/executions/<task_id>/budget.json` 及其 `receipts/*.json`，不查 SQLite、不按全局时间戳归股、不解旧归档、不数 workpaper 的历史 generation/review/retained calls。无绑定或多股 task 不分摊。

`physical_requests` 为账本准入次数，`observed_physical_receipt_files` 为该 task 实际传输记录文件数，两列分开。`charged_conservative_tokens` 直接保留账本 charged_tokens：已知 usage 可结算，未知仍保守预留；另列原始预留上界、已知 reported token 和未知 usage 数。恢复按相同 logical_request_id 的第二次起算，缺该字段才用 request_id。models 只数此 task attempts，receipt 另保 request/response model；不从允许池名单推断实际调用。费用未知仍为 unknown。

文件可能正在原子更新：JSON 解析失败标 `inflight_or_invalid_json`，任务没有末端 result 标 `inflight`，缺失账本数值为 null，读中变化明确标记。逐股合计保留 incomplete，不能据此宣称零消耗或质量通过。每次结果附观察时间、读取输入字节 SHA256 及冻结 reads.py hash。

审计钩子在业务 import 前安装，拒绝 socket/DNS、SQLite、subprocess/exec/fork/spawn，拒绝辅助根外写入；四个 TMP 必须等于 QuoteBak，且挂载可写。使用 `-B`，脚本另禁 bytecode；research、research.company_profile、utils 最小 package stub 只指向 frozen app，utils 只补只读日期模块所需 logger，不运行项目全局初始化。Python audit hook 是本工具的运行约束，不宣称能约束调用 shell 的重定向或任意本地恶意代码。

仅修改本目录 `inspect.py`、`README.md`、`result.md`。本目录起始不存在；已删除本人试读 Markdown（可由上述命令重建），不保留完整正文副本/数据库/pack/日志。必要脚本和核验摘要仅此一套，A 使用结束后可清除此辅助根。未清理并行或未知归属目录，未修改生产/测试/OpenSpec/配置/Git，未发送消息或等待正式运行。
