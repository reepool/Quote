# 6.GL 末端只读收尾

当前只准备新增b-postrun.py；A确认组终态之前不执行采集。冻结snapshot、plan、integrity和既有b-*均不改，a-independent-*由两位A助手独占。脚本不是新业务入口，不发模型/网络，不读写生产DB，不进行Git操作或删除运行根。

收到A明确终态确认后，B连续执行一次：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/b-postrun.py --a-terminal-confirmation '填入A本次明确组终态确认'
```

必须已有group-result.json且原b-run.lock已释放；否则只返回pending，不写结果。原reader从冻结snapshot导入，-B和sys.dont_write_bytecode避免写入snapshot缓存；import日志、query/export/fresh验证的临时导出全部在本人QuoteBak临时根，退出关闭日志并清理。只对真实存在的非空稿报告成功三读；缺稿不以空列表相等算通过，核心条件计0、准确率不可评，非空稿的语义质量留A独审。

输出使用一个持久证据集合：b-run-evidence/保原writer/checkpoint、各次wire、预算、失败和计划的原JSON字节；b-original-run-seal.json保存全部原文件hash、实际归档hash、重复字节别名及未重复复制的首读/末段API投影hash；b-resource-summary.json只保状态、计数、调用归属、原账本、三读比较和保护回执，不再复制事实正文。必要原wire内固有重复保留，不另存整套query/export正文、Markdown、PDF/cache、.env、数据库、配置全文或开发日志。不另建重复tar包。

资源区分原账本尝试、真实wire及HTTP响应；known供应商total、unknown预留及保守账本分列，费用unknown不记0元。恢复按保存logical_request_id聚合，保原拒绝原因、reasoning/content/finish信号和实际成员，不将HTTP200或池名当语义成功。首读、自动末段、当前原reader投影分列；无稿/未启动/失败链如实保留，不晋升为自动完成。

纯协议观测将`content_chars=0 + reasoning_present + finish_reason=length`单列provider_reasoning_only_output_limit，其余reasoning-only空返回单列provider_reasoning_only_incomplete_or_empty_completion；不是画像schema诊断。每次尝试保实际profile/model、32K等实际输出预留、stream_summary及unknown账本。电影初审即使使用workpaper_review池，其实际Scorpio DeepSeek不得记Grok，也不因供应商输出失败获得无应用根因的R1。

收尾前后核冻结代码/plan和主99公司555文件hash。仅新增本说明、脚本和上述本轮结果文件；必要证据核齐后仍保留运行根/快照，等待A独审及明确清理时点。本卡后继如获准，将使用独立后继证据，绝不覆盖本次首次seal/summary。

当前整组仍在途（本次只读检查无group-result且原锁被持有），尚未运行采集。本次先seal首次全部原始文件（排除DB/凭据及未完成临时/锁文件；派生全文保hash而不重复归档），不消费A的a-r1-cause或a-independent-*语义判断。国海/隧道的v7产品候选由B2负责。A在首次结束及独审后若明确采用R1，再为这两股准备独立新根/新v7快照，仅接受原受影响保存阶段；继承原物理10/1M/6000绝对deadline及组限，不覆盖首次、不重置预算、不续跑华泰或其余三股。当前没有准备或启动R1。

R1只读接点调查：旧GJ b-r1-operator的budget_for以原剩余physical/token/priced上限创建独立增量ledger，并用prior_logical_attempts继承恢复，source_and_downstream复用原original_phases。其旧固定profile/共享配置/五股范围不可沿用；本轮若采用，仅从原snapshot复制小快照、替换B2明确v7 owner及必要接点，复用原config/env/网关/候选/PDF/cache/来源身份；两股从受影响选章重编及下游，不载人工问题或旧答案，属于同卡后继。汇总只能first账加R1增量，不能再次累加继承账。

时间接点：本轮FY started.json原payload未写公司started_epoch。postrun保存原marker的hash/mtime_ns/ctime_ns及group epoch；旧GJ R1采用更早group_epoch+6000的保守截止。A冻结本轮后继时需明确采用可证明的原公司启动证据或更早保守界限，不以新启动时间补窗、不修改首轮marker。本准备未据此裁定新deadline。

恢复接点接续（A另派B3）：新v2预算显式每逻辑恢复字段由B3的task_entry.py及直接测试交付，原默认/旧v1仍1。后继薄operator若获A冻结，必须从该新计划字段取per_logic，使用`LogicalRecoveryPolicy(3, per_logic)`并把原首发ledger的attempts传入`prior_logical_attempts`；原已用恢复先扣，公司总恢复余额不是重置3。可将剩余恢复集中到某逻辑，仍不得突破公司原物理10/token1M/总恢复3及原绝对deadline/组限。首次已因logical_recovery_already_used停止的记录不追改；原首发snapshot/card的每逻辑1不热修。实际字段名及两owner/v7与预算owner的精确hash等B2/B3交付和A的R1冻结后再绑定，当前不生成新R1计划或运行代码。
