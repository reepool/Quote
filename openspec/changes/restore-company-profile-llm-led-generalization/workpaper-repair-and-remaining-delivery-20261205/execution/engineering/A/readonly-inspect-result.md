# B3 只读辅助交付 · 2026-12-05

完成当前临时工具任务。入口与准确命令见同目录 `README.md`。未参与 A 的 session22422，不等待/处理正式运行；资源数据仅为读取时快照，不作任务或质量裁决。

修改文件仅 `inspect.py`、`README.md`、本文件。没有修改冻结 app、生产源码、tests、OpenSpec、config、Git；没有构造 provider、启动业务任务、模型、网络、数据库连接或脚本子进程，没有自动消费旧响应。已有/并行工作区改动保留。未 commit/push（本轮明确禁止）。

已读 AGENTS.md、A/B v3、当前6.GV卡及 business-first-goal；按技能先实现读取主路径，未建立新读取/审计框架。另只查当前产品/验收/交付与治理的必要段落及冻结直接调用链，未重新深入历史。

验证是读取/身份/逐字绑定核验，不是 source support 真值或准确率。输入均为已有 GU 安全稿与两接续的现有落盘稿，未拿13家模型稿调试、未伪造已见/未见或质量成绩。

| 验证输入 | 当前可见 | 排除历史/隔离 | 精确引用 | 唯一span | 有metric gaps的事实 |
|---|---:|---:|---:|---:|---:|
| 晨光603899.SH，旧GU安全root | 34 | 34 | 43 | 18 | 1 |
| 国网600131.SH，旧GU安全root | 45 | 40 | 77 | 35 | 1 |
| 北部湾000582.SZ，旧GU安全root | 69 | 57 | 90 | 25 | 9 |
| 锦华920015.BJ，B2 jinhua/output | 59 | 117 | 94 | 25 | 8 |
| 铁龙600125.SH，B2 tielong/output | 76 | 144 | 141 | 25 | 4 |

上述283条当前可见事实均 `fact != None`，445处引用以各自 reading_work_id 找到 record，再以 evidence_id 逐字比较 source_spans/physical_pages/document_version；128个展示span按同文档完整span身份去重。对带 metric_source_indices 的23条局部限用事实，实际存续指标等于原指标对应索引，没有补回被隔离指标。未对正文与原文的语义支持关系作判定。

初次验证发现辅助工具只遍历八要素/供应链会漏取锦华 company_features 的原指标上下文，属本辅助实现的阻塞；改为调用冻结 `workpaper_element_payloads` 后，上表全量机械核验通过。未修改业务代码或数据，未追求非阻塞建议。

准确 CLI 实测：README 的晨光 `stock ... --fact-id BS-001` 返回1条事实、2个span，JSON解析和Markdown原quote保真通过；`resources 920015.BJ --root .../jinhua/output --format markdown` 表格与ledger一致。13家 runtime namespace 当时无模型稿，读取603882.SH返回 `missing`；此项不代表模型失败或质量结论，未阅读13家稿件。

审计核验：用 `sys.audit` 注入 socket.connect/getaddrinfo、sqlite3.connect、subprocess.Popen、os.system、os.posix_spawn 事件均在钩子拒绝，未真的连接/启动；实际试图以 `open('x')` 写冻结runtime旁的禁止目标，在文件创建前被拒绝且目标不存在。正常 CLI 业务 import 在钩子下完成；四TMP均为QuoteBak，`-B`且无bytecode输出。

两接续资源读取时最终快照（UTC约13:18—13:23，后续以实时命令为准）：

| task_id | 股票 | ledger准入/receipt文件 | charged保守账token | 恢复 | 本task实际模型 | 费用 |
|---|---|---:|---:|---:|---|---|
| 6gv-saved-jinhua | 920015.BJ | 2 / 2 | 69977 | 0 | deepseek-v4-flash ×1，grok-4.7 ×1 | unknown |
| 6gv-saved-tielong | 600125.SH | 2 / 2 | 80129 | 0 | deepseek-v4-flash ×1，gpt-6.2-sol ×1 | unknown |

资源核验直接比较 attempts 数量、charged_tokens 合计和逻辑请求恢复计数，均一致。早一次真实快照中锦华终核reserved/receipt未完成，工具正确显示 inflight、unknown usage和保守预留；没有把在途值当0或把旧retained模型call计新物理。这两个时点不拼成新正式成绩。

根路径以 README 表为准。以下是本次关键输入字节SHA256，完整逐文件清单由每次CLI结果的 `input_sha256` 返回，已有文件不复制；任何后续更新都应使用新读取快照。

```text
inspect.py
5cdc49e71015f920c00dab4335db2560455e45d7fa56dc905c28839f32abe142
/home/python/Quote/data/QuoteBak/company-profile-6gv-runtime-20261205/seal.json
40ebe378ef234d7418860dfd54001f4f55891bf33986baea01614c8dc8fa2b0a
/home/python/Quote/data/QuoteBak/company-profile-6gv-runtime-20261205/app/research/company_profile/reads.py
df9ec13781ab3c6a2574aac3ec4343e4ce6c51731959c97dddfb414e6632fd93

旧GU execution/delivery/records/：
bp-work-30d70a9951cfa8438e388dc1.json 53ecc86748e0db7273debacf063d7abb33fdf3ab5c7748cb6820bf6e64b24dd3
bp-work-cd554105366cb69a041d3aa4.json 07687fc7707c421a5c4a13485f0a4e5b21236cbccd8a188e9c32b7acece95af4
bp-work-7455648b4a9f07c5c8080f50.json f3c30bfac245562a46e0a6bc7f73ab823eaa149e8816eaa3d8d4b29f2233c076
bp-work-f10a49798dda54446ed8d671.json 58015c13c5a9439a1e946e10f4a1324bb0c061b02a66db9a1c3ec68a8dbb5b25
bp-work-54a5c7bdf9adc6beb3885010.json 378901c5cf2b3842306c3f8747d37a11ddf78de27de7b9ba84d0c6cc138bbe95
bp-work-99d85a809b4db96977b7bcd6.json eea6d2a4cf5284bd05971a8002a8b1fc75afa665ff1a7e20c8156737c6195830
bp-work-e6bff65f7c9f2098c8f6e27c.json b39b1e1caa879f1bb9f720c0925efaead7f9beb4bcd50b8a18f28aff6ce673f3

B2 plans/jinhua/output/company_profile_common_core.v1/：
bp-work-03f5f827267bac431e2ed189.json 2d49318323ddf04a8e916bcae2b63f130d67b16d30ad941f9410df8434a0b6e8
bp-work-7a247da9ea5b29709a7afa4f.json b7b708be657527c949ad0672f917f6648a4414d96a14fc22f323c348ffb7562a
bp-work-d006c662cf17d2b7ce1fee11.json 335aa3c4f1343bc556f05e9dbf6a045a8592a3ff1b0e59b4e1bc7a5ea89bba9e
B2 plans/tielong/output/company_profile_common_core.v1/：
bp-work-5013b09f3bf677eb34d9b169.json 9d1e616275587bdf58f0c0b7b82b7ef2a7f037a67aad94e26929571c58eddeea
bp-work-3fc7063233a3928e0ba2cf26.json 0eb23445fa030058f3b4449949a5398e386f42cd27f5f94f2b1992d6d73d68da
bp-work-f77933283cb7b6d6b7a5b15c.json cfce134a6537103770d803341c8a86e52328e7ac5d2c30974ce99ec4c8de2854

B2 plans/jinhua/checkpoints/executions/6gv-saved-jinhua/：
budget.json 1e3eaec0a9fb98d362b60a9b8a6d8e31c8e67851d79e4d595ffc87bb196aa0c3
result.json b548554ba2ca4cab02d586e674db51a5614b4eaa4d2a81b58a88fd5633e5c80e
receipts/001.json 7e70a761e08d60016050a169a8b55924c43e69cbe423f4dd52cbf94606feffd7
receipts/002.json 787f082593b551f96b7883ef658e6a51608a745b097f744828c609e665c28cd4
B2 plans/tielong/checkpoints/executions/6gv-saved-tielong/：
budget.json bdfbf9180e73120520428999482685f014454f051a9dedf93a1a0db12da59c4c
result.json e15580ff1baee8b6fe62b5912629283bfd564e5e9c495df3eff6d63032353f27
receipts/001.json 31a8c73388b23e12d63d4753a7fa551f8949266c458bc8599515bd6c71eb6f0c
receipts/002.json 989689ff6fa0edb1ad28f486d3317ab8ea367abd1d8f70ad7e935610d4c0c9c8
```

限制：本工具只沿冻结reader当前可见性及所选读次；字段/状态沿原owner，不提升历史或source_only为事实，不判断全面覆盖、经济唯一性或引用是否实质支持断言。无法归属/没有ledger/不完整JSON如实unknown或inflight；旧安全root无相邻实时ledger时不由历史模型元数据推新消耗。当前A运行/数据可能继续变化，`state=finished`只表资源执行末端文件存在，非业务质量通过。

清理：起始辅助目录不存在，无可确定属于本B3的旧产物。本人可重建 `preview.md` 已删除，释放229990字节，可由CLI重建；保留三份本任务必要文件，没有pack、日志、临时数据库或读次副本。并行目录未清理。保留用途为A独审辅助，A使用完成即可清此根。B3活跃开发时间未精确统计，未等待交接或追加正式复验。
