# 6.GL 首次已封存，R1仅离线准备

2026-12-01 23:50 HKT：四owner已按A批准hash完成唯一finalize，离线check通过，0新模型/0联网/0业务marker。最终计划SHA23e5278f94ac712e5f3e52e637f2a02270ad8bff5f7af58a2577a6ed92532bbf，integrity SHA69e45ceac5898609a76f5ccc6a4261477c4501db2b396666e51dbc4734728e80；可发送草案为b-r1-freeze-draft.json，当前authorized=false。电影4份seed的generation仍为旧v6，显式v7只用于本轮处理；direct check通过同route/成员/env、首轮1恢复继承后仅新增2次及下一次拒绝，ledger只含delta，临时合成检查已清。此后不再refresh源码/snapshot/plan/integrity。

四股公司硬截止均为2026-12-02 00:43:42.554538 HKT（epoch1796143422.5545378），保守取原group_epoch+6000；组硬截止02:33:42.554538 HKT（1796150022.5545378）。23:50:38核每股尚余3183.898秒，此后自然递减。A执行freeze须明确接受该更早保守公司界限，不新增6000窗。

| 公司 | R1剩余物理 | 剩余tokens | 剩余恢复（原总3） |
| --- | --- | --- | --- |
| 华泰601688 | 8 | 721909 | 2 |
| 国海000750 | 5 | 801218 | 3 |
| 隧道600820 | 5 | 806041 | 3 |
| 电影600977 | 6 | 670827 | 2 |

四股R1最多24物理/2999995新增账本tokens；加首次整组最多50物理/4353004tokens，不重复累加继承账，仍受原组60/6M及每股原额/截止约束。无价费用仍unknown。

首次6/6启动、4条自动完成；深赛格/国海/隧道/OCT的完成状态保持原义，电影有首稿但源审失败，华泰无稿（核心0、准确率不可评）。5份非空稿query/export/fresh及annual detail/batch/export/fresh均一致；不是6/6成功或质量通过。26原账本尝试、2恢复、1353009保守tokens＝943048供应商已知total＋409961未知预留，费用unknown，业务1554.939秒。主99/555保持、0主写，约4.96MB重复验证导出及临时日志已清。

首次必要原件唯一持久集合为b-run-evidence/；b-original-run-seal.json hash为b96b6421a8ae43658a21a28f993e07b6f965542e656320ccc78adf259d40fbb4。其original_manifest覆盖原运行全部非临时文件，archive_manifest和重复字节别名定位持久原件；派生API/Markdown全文只保hash，canonical writer/wires仍在。b-resource-summary.json详列状态、真实成员、stream信号、恢复/unknown和三读。首次root、snapshot、JSON、ledger、wire保留且禁止改。

R1新根：`/home/python/Quote/data/QuoteBak/company-profile-6gl-r1-b-w2uk4pf_`。仅从首次b-integrity所列snapshot字节复制，没有从共享仓库重拷config/env/网关或数据；A已审B2的workpaper_llm.py/workpaper_review.py按hash替换，GUIDE显式为company_profile_section_guide.2026-12-01.earning-consideration.v7，v24/v18/v4/v9及两route/候选保持。B3 task_entry.py、B4 workpaper_metric_format.py待A交付确切hash后，仅再纳这两文件；最多三类产品根因，不扩第四类。测试文件不进入运行覆盖。

范围固定H601688/G000750/T600820从未成或受影响选章重编及原下游；M600977只原保存谱系源审，不重新选章/抽取。M原writer记录已同字节复制到新根，generation旧v6不改；新review身份显式v7。没有向H/G/T输入旧稿、人工答案或逐股问题。

新ledger仅记R1增量：max_requests=10-first_physical，max_tokens=1000000-first_tokens，有价剩额同减；LogicalRecoveryPolicy读取新v2预算max_per_logical_request=3，公司总recoveries仍3，prior_logical_attempts带原全部尝试，H/M各已用1恢复先扣，不能重置成新3。组汇总仅首次总账＋新delta。当前候选公司硬截止采用更早原group_epoch+6000（比各公司实际启动更保守）、组截止原group_epoch+12600，需A在执行freeze明确接受，绝不从R1开始重计6000。

以下finalize/check已执行通过，仅保原命令作复现记录，不要重跑finalize或刷新：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/b-r1-operator.py finalize --task-entry-sha256 A_APPROVED_B3_HASH --metric-format-sha256 A_APPROVED_B4_HASH
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/data/QuoteBak/company-profile-6gl-r1-b-w2uk4pf_/snapshot/b-r1-operator.py check
```

A执行freeze须有task=6.GL.R1、authorized/approval_reference、plan/integrity/first_seal/cause/source_freeze hashes、limits、四股absolute_deadlines、四股原references hash指针和新根a-stop.json路径。只有A确认新代码及原绝对预算、在获准联网环境启动以下命令；B现在不运行：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/data/QuoteBak/company-profile-6gl-r1-b-w2uk4pf_/snapshot/b-r1-operator.py run --freeze /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/a-r1-execution-freeze.json
```

R1是同卡唯一后继，不是新首发/新公司入口。没有剩余原额度、过期或后继再败即按真实结果收口，不换公司或加窗。首次及R1临时根均等A独审后才清；B没有commit/push、主发布、服务重启、模型或网络调用。
