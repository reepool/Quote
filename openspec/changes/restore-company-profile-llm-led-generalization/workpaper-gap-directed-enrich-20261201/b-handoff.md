# 6.GI B：定向精读实现与机械就绪

状态以 `b-readiness.json` 为准。B只做离线准备/定向证明；未调用真实模型、未写主研究库、未重启、未提交或推送。业务判断及真实运行由A按本卡冻结后执行。没有新业务循环：原reader `plan_enrichment` → 磁盘JSON重读 → 原 `execute_published_task(action='enrich')` → 原TaskService/writer。

## 运行范围与实际绑定

`b-plan.json`、`plans/*.json` 是权威机械绑定。三份同一现有2025年报，截止日沿用2026-11-25，不冒充12月1日最新材料：

| 公司 | 当前父工作ID | 问题数 |
| --- | --- | --- |
| 华泰601688.SH | bp-work-ce36c5691f1fa668ef4b304e | 1 |
| 国海000750.SZ | bp-work-ea210c518cc31f445e5faaf6 | 2 |
| 深赛格000058.SZ | bp-work-8a09ce7a58df50b8215740f2 | 1 |

只把卡中的中性问题放入 `targets`，不把API人工gap理由/旧画像正文/审核答案或A参考作为模型输入。A参考索引只参与路径、报告版本和文件hash检查。旧GC source/config helper负责原PDF缓存输入和原profile接线，原报告目录与本轮所选原文由原owner准备；不固定页码或复制旧导航。仅为这三份报告加载同报告既有记录链，临时输出/数据库不复制99家公司整库。

计划保三公司组/四独立问题分母。每公司6000秒、100万保守账本、10物理含3恢复、每逻辑至多1恢复；组7200秒/300万/30物理/并发3。DeepSeek Flash物理600秒；Grok high物理1200秒，逻辑2450秒；抽取12000。无价费用unknown，有价部分每股10元/组30元，非总人民币保证。仅A从获准联网环境执行一次，启动标记独占创建；不得续旧额、热改、加窗、加公司或启生产。

## 新的精确缺口关系（本地独立使用决定，非LLM schema）

必要源码仅四个原owner：`workpaper.py`、`workpaper_enrichment.py`、`reads.py`、`annual_render.py`。使用审核可选 `gap_decisions` 默认空且不序列化；不改变v24/v18、模型必填字段、调用次数、旧JSON或旧成绩。

A在**本轮增量**原 `use_review` 中可附：

```python
review["gap_decisions"] = [{
    "parent_report": plan["report"],
    "parent_work_id": plan["base_work_id"],
    "parent_workpaper_sha256": plan["base_workpaper_sha256"],
    "parent_gap_sha256": workpaper_gap_hash(original_target_gap),
    "status": "resolved",
    "supporting_fact_ids": ["本轮事实ID"],
    "reason": "A按原文对指定问题的独立判定",
    "remaining_questions": []
}]
```

上例接续现有A `review` 与原保存的plan。`workpaper_gap_hash` 只hash原gap声明，忽略reading/active、补读列表、follow-up及resolution等聚合状态；`b-plan.json` 已存各股 `target_gap_sha256`。A API基线整个row的旧hash仍保留，不混用。

`resolved/partial` 必须有本轮支持事实；支持须同时有精确内容绑定的A `source_checked` 决定、完整证据覆盖和原模型有效核验。已核定性机制及subject/数字保真限用可以支持，未终核修订、pending、source_only、withheld或duplicate不行。`partial` 必须明确剩余问题并保持active；国海只补一题不解整个双题gap。`unresolved` 可无支持事实，保原因。

reader还核父报告/工作ID/完整纸hash/原gap稳定hash及同一目标要素，仅更新精确命中的当前缺口及直接同理由建议；其他同要素缺口和旧事实/隔离不变。错报告/坏支持模型验证拒绝；过期父hash/未知gap等在API `gap_follow_up_errors` 明示，不能关闭。人读版显示已解决/部分/仍未解决及判据、支持阅读批次和剩余问题。

## A冻结及精确启动命令

`a-execution-freeze.json` 至少含：`task="6.GI"`、`authorized=true`、`approval_reference`、`plan_sha256`、`card_sha256`、`source_freeze_sha256`。均为当时文件的SHA256；源索引为本目录 `a-source-freeze.json`。B `check` 后的plan/runtime hash以 `b-readiness.json` 为准，不使用准备早期hash。

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
GI_RUN_ROOT=$(mktemp -d /home/python/Quote/data/QuoteBak/company-profile-6gi-b-run-XXXXXXXX)
/home/python/miniconda3/envs/Quote/bin/python /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/b_operator.py run --freeze /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/a-execution-freeze.json --private-root "$GI_RUN_ROOT"
```

只能由A在获准联网工具环境启动，B本轮不执行该命令。run首先验证冻结/旧件/源码/目录/cache/保存计划/来源引用hash，之后同环境DNS/TLS，再创建唯一 `execution/group-started.json`；重复启动不能重开额度。每股 `b-plan-disk-read.json` 和 `b-first-send-boundary.json` 记录磁盘重读/首次物理载荷hash，完整公开wire/回执/失败/账本保存在原checkpoint。A可写 `a-stop.json` 阻止后续发送。全三股同时派发；若两家同核心根因失败时已无未启动股，在途仍只按原限收尾。

本轮新canonical记录另保 `raw3/<stock>/company_profile_common_core.v1`，原seed仅在运行私有根。每股 `execution/<stock>/b-profile.json` 是A保护前的实际聚合稿；不是人工安全稿或正式首发成绩。原query/export/新实例对照直接执行，正文及错误仍由A独审。B不提供主库发布函数，A按原writer追加独立安全增量；旧99/552及GF/GH原件在全过程hash保护。

## 验证、Review与清理

`b-offline-check.py` 是本卡定向证明，覆盖三份真实current父稿的一缺口精确关闭/其余保留、国海partial、错报告/源参考/未核支持、过期绑定限用、旧序列化、磁盘plan重读及原TaskService重复消费零新增发送、query/export/fresh一致。合成支持只证明工程关系，不是本轮新模型理解或A源审结论。当前关联兼容只跑原delivery/enrichment两文件；旧GH23+116+2按原回执及未变hash分列，不冒称新增通过。

首次准备误把 `_validated_snapshot` 的版本字典当异常列表，首次入口测试预算夹具漏prices/授权，均在真实发送前纠正；未改业务门槛、来源或模型响应。原ASGI `api_reads_gap_scope` 用例长时间未完成，已中断并明确不计通过；当前关联回归排除该用例，A的现API基线200与新代码加载后的增量actualHTTP分列，不能把未完成用例当API已测。最终pass数、时间及首轮失败由 `b-readiness.json` 汇总。有限Review只核真实阻塞，不扩架构或逐公司规则。

准备前6.GH/6.GC私有根已无残留；活跃A的6.GI根不碰。B准备/测试根只在QuoteBak本任务下，最终测试结束、必要结果持久后先核SQLite/NFS句柄和锁，再清本人整个私有根；具体数量以 `b-readiness.json` 的cleanup为准。A真实运行根由A在独审/持久原件核齐后收尾；不得删官方PDF/有效解析缓存、原552文件、GF/GH原件及并行脏改。
