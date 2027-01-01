# 公司画像只读索引 API 与显式研究任务 API

## 当前 Phase 1 生产只读服务（2026-12-28 结项基线）

当前主语料库为 `/home/python/Quote/data/research/company_profile_research_v1_20261123`（**5,278 家**已审公司、**12,070 份** V3 JSON，2025 有效 A 股年报 `5,275 / 5,275 = 100.00%` 覆盖），在 API 进程环境中设置 `QUOTE_COMPANY_PROFILE_RESEARCH_ROOT=/home/python/Quote/data/research/company_profile_research_v1_20261123` 即可提供毫秒级只读服务：

- **衍生 SQLite WAL 只读索引**：`<output_root>/company_profile_read_index.sqlite3` 由 `CompanyProfileReadService` 自动维护，单公司写入（`runtime.py`）与批量写入（`batch_service.py`）均执行 write-through 同步；JSON 文件始终保持唯一事实源（索引缺失或损坏时自动从 JSON 无损重建）。
- **目录发现与筛选分页**：`GET /api/v1/research/company/annual-profiles` 保持不传参时的原有全量返回兼容，新增可选参数：`instrument_id`、`exchange`、`review_status`、`fiscal_year`、`latest_only`（默认 `false`）、`limit`（`>= 1`）、`offset`（默认 `0`），以及 Phase 2 生命周期与 PIT 筛选参数：`as_of`、`change_tier`、`freshness_status`、`listing_risk_status`、`audit_opinion_type`、`include_delisted`（默认 `true`；非法日期或枚举返回 HTTP 422）。
- **单股、批量与历史/差异查询**：`GET /api/v1/research/company/{instrument_id}/annual-profile`（支持 `fiscal_year`、`as_of`、`work_id`、`include_evolution`）与 `POST /api/v1/research/company/annual-profiles/query`（1–100 股，支持 `fiscal_year`、`as_of`、`include_evolution`）均走索引 v2 O(1) 定位所需工作文件；新增只读端点 `GET /api/v1/research/company/{instrument_id}/annual-profile/history`（可选 `as_of`）与 `GET /api/v1/research/company/{instrument_id}/annual-profile/diff`（支持默认最新、`(from_fiscal_year, to_fiscal_year)` 或 `(from_work_id, to_work_id)`）。所有只读端点 0 LLM、不写库；历史 `as_of` 查询严格屏蔽未来财年/修订/退市信息，缺失当时 ST 证据时返回 `listing_risk_status="unknown"`。
- 历史 39/99/139 家阶段快照说明保留在下方作为开发演进记录；总览见 [Phase 1 结项总结](../development/company_profile_phase1_summary.md)。

---

## 显式单股 HTTP 研究任务接口（历史设计说明）

6.GR新增的完整任务使用方式：服务器新v2有限策略须在`allowed_actions`中明确列出`run`；请求仍走同一POST入口，`action="run"`、`instrument_ids`只能一股。服务器为该股开启原source-gap完整链，首稿先可读，后续源审/必要修订和至多一次模型问题补读共用同一公司预算。多股批量按稳定批次ID+股票代码逐项提交到现有队列；原串行锁保持，每股有独立task_id，重复request_id不会重新调用，一股失败不撤销其他已有稿。

可导入[有限run Postman集合](company_profile_run.postman_collection.json)，先GET窗口再填写批准批次和股票；POST会消费额度，GET/status/result只读。集合中的固定request_id可由`instrument_id`数据行生成，测试验收按其停止要求逐股等待，不改批次ID绕过幂等。旧[只读集合](company_profile_readonly.postman_collection.json)、v1策略及已安装窗口保持原样；新增代码不会自动给当前主服务安装run窗口或增加额度。

任务失败时仍可能保有本次首稿和已完成的读取；`produced_readings`按本任务真实work_id归属，`completed_items`沿用已有产物计数语义，不等于正式可用公司数。执行结束与画像质量分开：查看每份reading的`review_status`、事实限用及`information_gaps`；`completed`也不代表所有重要补充已获取。

这是已有 TaskService 的研究入口，供有限授权范围内的首读、后台复核和按股补读使用。
普通画像 GET、批量查询和计划接口始终只读，不会因为缺项或未核状态自动调用模型。
配置策略不会自动执行任务，也不代表取得付费、外传或生产授权。6.FL工程验证及后续真实任务各保原范围。

## 当前任务窗口只读查询（6.GN）

Postman 使用 `GET {{base_url}}/api/v1/research/company/annual-profile-tasks`，
Authorization 选择 Bearer Token，填原专用研究凭据；无需 task_id 或请求体。
可直接导入[只读研究 Postman collection](company_profile_readonly.postman_collection.json)，
使用已有 Bearer 读取窗口；其中仅含读取和计划请求。
响应 `company_profile_http_window_status.v1` 给出 `window_state`、`accepting_submissions`、
`policy_id/policy_sha256`、`allowed_actions/instrument_ids`、`plan_schema_version`、`section_guide`、
`supported_section_guides`、与原任务 status 同形的 `allowance` 及 `queued_tasks/running_tasks`。

`section_guide.configured_version` 是模板显式选择，`effective_version` 是其首读指南；
v1 两者为 null、selection 为 legacy_v1，不推断历史指南；v2 省略选择为 default_v6，
显式选择为 explicit。`supported_section_guides` 仅表示代码支持，不代表当前安装或启用。
保存稿 review_batch 仍按原 owner 绑定其实际指南，不能用首读模板代替。

`ready` 表示当前窗口可提交；`exhausted` 表示次数已耗尽；`closing` 表示正在关闭；
`inactive` 表示已失活或接续中。失活/关闭优先于额度，只有 ready 的 accepting_submissions 为 true。
GET 只读当前账本/安装标记，不安装策略、恢复任务、创建 worker/gateway 或全量读取画像；
未配置/不可用为503，凭据错误为401。已有 task_id 的 status/result 契约保持。
“99家公司可读”和“可提交新处理”相互独立；本接口不能续额或证明正式质量通过。
2026-12-02 用户重启后，8000主服务该GET已实际返回200：原v1王府井窗口为exhausted、剩余0、无在途；supported_section_guides含v8仅表示代码支持，未安装新处理窗口。实际核验（../../openspec/changes/restore-company-profile-llm-led-generalization/workpaper-live-research-status-20261202/after.json，仓库未收录）同时确认99家公司原读取内容及555文件不变。

## 当前入口与策略选择（2026-12-02，6.GM）

现有研究目录为99家公司，仍通过下文的目录、单股和批量API读取；GET和批量查询不会因缺项自动调用模型。
新授权任务可在同一v2执行计划或HTTP policy.template中显式设置
`section_guide_version="company_profile_section_guide.2026-12-02.evidence-review.v8"`，
CLI和HTTP复用原执行owner，实际版本/模型可由任务status/result及画像readings取得。
具体参数、保存稿续核和旧计划兼容见本文件末尾6.GM说明。

本轮在隔离的普通HTTP服务真实完成三份首读、两份复核；电影复核通道失败，首读仍可查询。
未替换8000主服务的已安装策略、未给旧窗口续额、未覆盖现有99家研究稿。
本轮临时服务和调用窗口已经结束；不能把修改request_id当作新的执行授权。
已保存画像继续可读，有未核/限用内容不表示正式质量通过。
本轮结果、使用限制和实际资源见[6.GM交付](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-unified-research-entry-20261202/result.md)。

## 历史39股研究读取快照（2026-11-27，6.FR）

2026-11-28当前增量：四类已核后继已进入同一读取root，现39股1102条内容、1699个可见指标；[四家最新人读版](../../data/research/company_profile_research_v1_20261123/four-reviewed-current-6fx-20261128.md)及[JSON](../../data/research/company_profile_research_v1_20261123/four-reviewed-current-6fx-20261128.json)。新计划可显式设置`subject_scope_limits: true`，经原task_entry启用v16模型主体局部限用；未设置或false保旧计划指纹/行为，不改变现有耗尽live窗口。模型判断显示在subject_scope_gap的review_basis/model_finding_ids中，人工限制另保。四类自动gate因仍漏一项指标范围未过，新20未启动，当前内容不代表新的正式准确率或生产许可；下方6.FR数量与窗口为原轮历史。

API进程显式设置`QUOTE_COMPANY_PROFILE_RESEARCH_ROOT=/home/python/Quote/data/research/company_profile_research_v1_20261123`。
该变量必须在服务器端启动API的环境中设置；Postman请求或另一个终端里的export不会改变已运行的进程。
当前`192.168.188.66:8000`由`quote-system.service`启动，沿应用既有启动逻辑读取项目`.env`中的这一个目录变量。
修改后须重启该服务才会生效；此服务同时运行API和调度器，重启应在明确获准的操作窗口进行。

2026-11-26已获用户授权设置该变量并重启，原URL为
`http://192.168.188.66:8000/api/v1/research/company/600350.SH/annual-profile`，
目录为`http://192.168.188.66:8000/api/v1/research/company/annual-profiles`。
重启后实际验证两接口均200：山东高速24条内容与已保存画像完整一致，目录39家公司、1082条内容/1648指标。
随后6.FP在原reader按原文件内容hash复用严格校验，实际8000端口冷单股23.604秒、重复单股0.589–0.982秒、10股批量0.908秒、39股完整读取2.174秒、4并发墙钟2.917秒。内容变化仍重校，源限制和原完整内容不变；冷读仍慢，客户端建议保留60秒等待。这是本次实测，不承诺稳定时延。
6.FP只在原私有`.env`新增有限策略路径和专用凭据，其余原字节保持，不改共享模型或调度配置。

普通研究读取无需任务凭据。当前统一39股、1094条可读内容/1677指标，
原来源、模型、审核、独立限制、缺项及同报告链均保留；数量包含多次读取的重复表述。
光大证券601788.SH、国信证券002736.SZ尚无画像，显式批量查询列missing，单股返回404；不自动重跑。

[当前研究入口](../../data/research/company_profile_research_v1_20261123/research-current.md) ·
[晟楠/雅戈尔/中集当前人读版](../../data/research/company_profile_research_v1_20261123/three-reviewed-current-6fr-20261127.md) ·
[三股当前JSON](../../data/research/company_profile_research_v1_20261123/three-reviewed-current-6fr-20261127.json) ·
[王府井当前人读版](../../data/research/company_profile_research_v1_20261123/600859-current-6fp-20261126.md) ·
[王府井当前API快照](../../data/research/company_profile_research_v1_20261123/600859-current-6fp-20261126.json) ·
[6.FO历史39股快照](../../data/research/company_profile_research_v1_20261123/current-api-6fo-20261126.json)

6.FR复用三股已有稿和原章节做一次真实源核/必要修订/终核，审后安全后继已由原writer交入当前API。
晟楠主营合计与军用统计、雅戈尔预售/结转、中集交易完成后条件比例均保正确原文范围；不把未定条件改成已实现值。
三股分别为24条/39指标、20条/28指标、20条/31指标，其余36家公司完整不变；旧限制仅A对当前新内容独核后才解除。
本轮9次物理请求后已收口，未改变当前live HTTP单次窗口，仍余0；本轮研究增量不计新未见泛化或正式99%。

### 本次实际补读窗口

仅王府井600859.SH、仅enrich、最多1次任务，已实际完成。任务ID为
`profile-http-f2f27d6402ad6806e257b3e1c99719e2`，状态和结果沿下文GET端点读取。
专用Bearer值仅保存在服务器私有`.env`的`QUOTE_COMPANY_PROFILE_TASK_TOKEN`，不写URL、请求体、文档或Git；调用者通过服务器既有安全方式取得后填写Postman的Bearer Token。

补读补回公司合并营业收入10,149,906,153.24元、上年收入11,371,675,304.54元和同比-10.74%。王府井从37条/80指标变为46条/101指标，其中8条输出主要重复已有分业态及客流信息，不算8项独立新增。同店收入下降3.75%的段落未进入所选片段，仍是待获取项；同店客流不能代替同店收入。原稿和全部限制保持，其余38份画像完整不变。

本窗现剩余额度0：同一请求ID/同内容复用原任务，新增请求返回429，原进度/结果和普通画像仍可读取；后续新补读需要新的明确授权窗口，不能改request_id或删除账本恢复额度。实际共3物理/90243供应商total及账本、0恢复、费用unknown，没有追加修订或第二次读取。此为研究增量，不重算旧V1或证明新版总体99%。

只读目录：`GET /api/v1/research/company/annual-profiles`。
单股：`GET /api/v1/research/company/600350.SH/annual-profile`。
批量：`POST /api/v1/research/company/annual-profiles/query`，请求体例如：

```json
{"instrument_ids":["600690.SH","600350.SH","601788.SH","002736.SZ"]}
```

响应中的information_gaps、suggested_acquisitions及各reading的审核/来源用于识别具体研究问题。
例如山东高速现有sm-12指标1的租赁收入主体限制，可仅生成补读计划：
`POST /api/v1/research/company/600350.SH/annual-profile/enrichment-plan`，请求体为：

```json
{"request_id":"research-600350-rental-scope-1","targets":[{"element":"scale_and_mix","question":"核对2025年报其他业务租赁收入的主体与表列口径，对应现有sm-12指标1限制；保留其他业务合计与租赁收入的区别。"}]}
```

计划绑定当前work/report/hash，execution_started=false，不派任务或解除限制；真正执行仍须下述显式有限策略与授权。
6.FO仅合并已有安全稿；6.FP实际补读的范围、资源和剩余缺项见上。6.FN正式V1未通过及原质量分不改，39股可读不等于99%、S3或全市场生产启用。

## 服务端一次配置

通过环境变量安装一份有限策略，不改共享配置：

```bash
export QUOTE_COMPANY_PROFILE_RESEARCH_ROOT=/absolute/research/output
export QUOTE_COMPANY_PROFILE_TASK_POLICY=/absolute/operator/http-task-policy.json
export QUOTE_COMPANY_PROFILE_TASK_TOKEN='<dedicated-research-credential>'
```

令牌仅放服务端环境和客户端 Authorization 头，不写策略、任务计划或 URL。
不配置策略或令牌时，新任务入口返回503；令牌不符返回401。原画像读取不依赖任务策略是否有效。
`RESEARCH_ROOT`必须与策略output_root一致；未设置时以原DEFAULT_OUTPUT_ROOT为准，不一致拒绝安装任务服务。
原读取root显式配置时仍须存在，不能因配置错误回退另一数据集。

策略结构复用`CompanyProfileTaskPlan`。以下为格式示例，须替换为实际获准报告、模型配置和预算：

```json
{
  "schema_version": "company_profile_http_task_policy.v1",
  "policy_id": "approved-research-window",
  "allowed_actions": ["first_read", "review_batch", "enrich"],
  "max_submissions": 6,
  "template": {
    "schema_version": "company_profile_task_plan.v1",
    "run_id": "http-template",
    "authorization_status": "authorized",
    "approval_reference": "actual explicit approval reference",
    "action": "first_read",
    "instrument_ids": ["000725.SZ"],
    "document_versions": {"000725.SZ": "exact-approved-document-version"},
    "knowledge_cutoff": "2026-11-25",
    "output_root": "/absolute/research/output",
    "checkpoint_root": "/absolute/research/checkpoints",
    "extract": {
      "name": "existing-extract-profile",
      "model": "configured-extract-model",
      "host": "configured-extract-host",
      "attempt_seconds": 600
    },
    "review": {
      "name": "existing-review-profile",
      "model": "configured-review-model",
      "host": "configured-review-host",
      "attempt_seconds": 1200,
      "reasoning_effort": "high"
    },
    "budget": {
      "seconds": 6000,
      "tokens": 1000000,
      "physical_requests": 10,
      "recoveries": 3,
      "logical_seconds": 2450,
      "priced_cost_cny": "10",
      "billing_mode": "development_unpriced"
    }
  }
}
```

每次提交在同一策略账中占一次，包括三个不同动作、失败和中断。重复同ID同内容复用原任务；
同ID不同内容409；用尽任务数429。每任务预算沿原物理请求/恢复/账本执行，不自动续窗。
上例总上限为6×每任务预算，不是每次轮询或重启重新授予。未知单价仍为unknown，不能承诺总人民币成本。
状态响应公开任务数、剩余数、每任务资源上限和整份策略累计上限。

新获授权的双池任务可在同一策略template中使用`company_profile_task_plan.v2`；旧v1仍为固定具体源。v2的`extract`和`review`是运行前冻结的逻辑路由快照，可由实际配置生成：

```python
from research.company_profile.task_entry import logical_route_snapshot
from utils.config_manager import UnifiedConfigManager

config = UnifiedConfigManager("config").get_llm_config()
extract = logical_route_snapshot(config, "semantic_extraction")
review = logical_route_snapshot(config, "workpaper_review")
```

将上述两个对象放入已获授权的新template，设置v2及`subject_scope_limits=true`，其余股票/报告、output/checkpoint、次数和预算仍须明确冻结；代码片段只读配置，不调用模型或增加授权。CLI的`--execution-plan-file`与HTTP策略template复用同一计划合同。配置、成员或时限发生变化须重新规划新任务，不能重绑已启动run_id或刷新旧HTTP窗口。

选章/抽取/修订走抽取池，初审/候选终核走源审池。逻辑时限取该role候选配置、计划logical上限及总窗余量的最小值；过短的计划上限仍会截短网关窗口，不能仅靠配置延长来增加已批时间。指定成员的32K输出下限按真实payload预留，实际用量另计；重试/切源共用原累计额度。回执记录实际成员/model/source/reasoning，源审池选中Flash时不会标成Grok高阶。新v2接续当前v24/v18、机制优先v6、章节预处理v9及局部指标保真v4；它不是新的生产或质量通过授权。

策略hash及output/checkpoint配对在两个root首次安装时固定。同范围改policy_id、模型、报告、预算、
次数或配对root会503，不刷新已占额度；修改环境策略文件不会替换已安装服务。
后继窗口必须由操作者按下节显式接续，不能删除账本、锁或标记恢复旧额度。

## 已用尽窗口的正规接续（6.FQ）

仅在前窗名额已耗尽、所有已受理任务均为终态且无活跃owner/执行时，操作者可为**另获明确授权**的有限窗口接续同一画像目录。新策略应使用同一个output_root、未使用的独立checkpoint_root及自己的股票/报告/动作/模型/累计预算；策略文件中的authorized不是额外付费或外传授权。

使用原任务模块的operator入口：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -m research.company_profile.http_tasks activate \
  --previous-policy /absolute/previous-http-policy.json \
  --policy /absolute/explicitly-authorized-next-policy.json \
  --expected-previous-sha256 "前窗状态中的policy_sha256"
```

命令不调用模型，不改私有.env或重启服务。成功后由操作者把服务端`QUOTE_COMPANY_PROFILE_TASK_POLICY`指向这份新策略，再按获准操作窗口加载服务；原凭据无需在命令或URL里传递。普通构造/配置漂移继续拒绝，不能用直接改policy_id代替接续。

前窗策略、任务DB、原计划/来源/用量/失败仍保留，后窗使用独立有限账。加载后，旧task_id的状态和结果仍可读，返回所属原窗口的策略hash及额度；相同旧request_id/相同内容继续复用旧任务，不消耗新名额，不同内容409。新请求才使用后窗名额，普通画像/计划读取不发模型。

重复同一激活命令幂等；如果激活中断，必须用相同前后文件/hash显式重试完成，不能依靠构造服务、换后继文件或删除标记补完。冲突、未耗尽、在途、复用checkpoint或损坏历史链会拒绝，不能把无法查清的旧请求当作新调用重发。

当前实际服务仍是已完成的6.FP单次王府井窗口、剩余0；本轮6.FQ只验证接续工程能力，未安装新live策略、未增加模型额度或调用。下一次真实补读仍须明确股票、报告、问题及有限预算。

## 明确提交与读取

所有新任务端点均要求`Authorization: Bearer <dedicated-research-credential>`。
请求只接受请求ID、动作、明确股票及补读问题，不接受文件路径、报告版本、模型、端点或预算。
股票必须为标准代码，例如`000725.SZ`。

首读：`POST /api/v1/research/company/annual-profile-tasks`

```json
{"request_id":"read-000725-1","action":"first_read","instrument_ids":["000725.SZ"]}
```

返回202及稳定`task_id`、`status_url`、`result_url`。实际执行经过原
`execute_configured_task → execute_published_task → CompanyProfileTaskService`。
首读仅交待核稿，不自动发起源复核。

显式复核再次提交，使用新的请求ID，也占一次策略名额：

```json
{"request_id":"review-000725-1","action":"review_batch","instrument_ids":["000725.SZ"]}
```

服务端沿原reader生成review计划，绑定当前工作ID、report/hash，执行前再核；
基础稿尚不存在、无需复核或计划已过期时拒绝，不猜测改绑。后台复核期间原待核稿仍可读。

按股补读只允许一股，并提供1–12个具体问题：

```json
{
  "request_id":"enrich-000725-1",
  "action":"enrich",
  "instrument_ids":["000725.SZ"],
  "targets":[{"element":"products_services","question":"主要产品分别面向哪些应用场景？"}]
}
```

element沿原八要素、供应链及company_features名称。服务端沿原reader生成绑定补读计划；
排队期间当前稿变化则任务失败为stale，不静默使用新底稿。缺项或供应链细度不足不拒绝独立有效画像。

`GET /api/v1/research/company/annual-profile-tasks/{task_id}`返回：

- `state`：queued / running / completed / failed / interrupted。
- `requested_items`、`completed_items`：请求股票数与原执行回执所对应的已保存稿数量。
- `available_profiles`：目前可读画像数，可能来自旧任务；不能作为本任务完成数。
- `saved_readings`、`produced_readings`：可读工作ID、模型复核状态，本次新增稿与已有稿分列。
- `execution_state`、安全`failure_code`、有限`allowance`及策略hash。

`completed`仅表示原执行结束；`review_status`、缺项、独立限制与内容质量须另看画像。
个别公司失败时可以同时存在已保存的可读结果；不会通过总任务状态洗成全面准确。

`GET /api/v1/research/company/annual-profile-tasks/{task_id}/result`同时返回原reader当前画像投影，
含事实、指标、来源、作者/审核、缺项及建议补读。它是当前保存内容，可能含之前或后续任务的同报告稿，
不是任务私有事实副本。`produced_readings`用于识别本次新增。失败可继续读取此前有效稿。
结果和状态GET不派发任务、不重试模型。原画像读取/计划端点也继续保只读。

## 运行与中断

同output或checkpoint范围的HTTP worker使用文件锁串行调用同一原执行owner；
不同进程不会因策略ID不同而重入同writer/control。现有CLI操作者仍须避免在同范围另起并行写入。
适配层只保存请求、执行计划和安全摘要，事实仍由原writer持久化；原回执/预算/started保留在checkpoint。

API关闭先阻止新任务，排队任务标中断；执行中通过原stop control请求停止，并等待实际stage线程收尾，
之后才释放范围锁和关闭共享storage。不能只取消async包装器，让底层线程继续发送。
在途请求仍受原有限预算约束，优雅关闭可能需要等待当前阶段结束。
重启仅识别丢失owner锁的任务为interrupted，不自动重发；重复提交同ID也不恢复预算。
异常原文、凭据、服务端路径和供应商错误不进入新任务状态摘要；诊断原回执只留服务端。

## 本轮验证范围

6.FL以ScriptedTransport及显式controlled_fixture身份沿原task_entry、网关、queue、writer、reader
验证首读→单独复核→成功补读，另验证凭据、幂等/冲突、额度、跨实例串行和中断不重发。
这是零真实模型、零供应商联网、零付费的工程验证，不改变历史质量分、正式规模验收或生产权限。

## 6.GM：普通计划显式选择处理指南

CLI 的执行计划与 HTTP policy 的 `template` 共用 `CompanyProfileTaskPlan`，新增唯一可选字段
`section_guide_version`。只允许 v2 显式选择以下完整版本串，不接收任意 processing identity：

| 选择 | 完整版本 |
| --- | --- |
| v6 | `company_profile_section_guide.2026-12-01.earning-first.v6` |
| v7 | `company_profile_section_guide.2026-12-01.earning-consideration.v7` |
| v8 | `company_profile_section_guide.2026-12-02.evidence-review.v8` |

例如在已经冻结两池许可快照的 v2 计划（或 policy.template）中加入：

```json
{"section_guide_version":"company_profile_section_guide.2026-12-02.evidence-review.v8"}
```

省略或 null 不序列化该字段；旧 v1 与省略选择的 v2 计划序列化/hash 保持，v2 首读仍用 v6。
v1 显式填版本、未知版本及空字符串在创建网关/发送之前拒绝。新字段不更新已安装的 policy、
不恢复旧任务次数，不改变任何生产默认值。HTTP 请求体继续仅提交原有
`first_read`、`review_batch`、`enrich`；指南由已批准的服务端 template 冻结，客户端不能覆盖。

普通调用链为 router → CompanyProfileHttpTasks → execute_configured_task → 原 TaskService；
CLI 的 `company_profile_common_core --execution-plan-file` 同样转发到 execute_configured_task。
指南选择只在该入口构造的 processing_identity 中生效，不为 HTTP 另造 identity 或业务循环。

首读仍先保存待核稿。HTTP 再显式提交 `review_batch` 时，原 reader 产生保存稿复核计划；
CLI 从原 `POST /api/v1/research/company/{instrument_id}/annual-profile/review-plan` 取得计划后，
放入新授权执行计划的 `review_plans`，以同一 selector 执行 `review_batch`。
新 v7/v8 稿在后续计划省略 selector 时继承保存版本；显式 selector 与保存稿版本冲突、
新策略稿的 report/workpaper/hash 或 generation 身份不一致，在网关创建之前拒绝。
同一 review_batch 须有一致的生效指南，跨版本稿分开授权执行，不静默回退当前 defaults。
省略 selector 的旧 v4/v5/无指南作者稿继续原 v2 的 v6 复核行为，不新增作者版本拒绝条件。
局部修订必须沿原 owner 完成自身终核，终核拒绝的候选不交作已接受事实。

v2 CLI 结果的 `execution_plan.processing_policy` 与 HTTP status/result 的 `processing_policy`
公开生效指南；完成后同时列 prompt、preprocessing、review policy。HTTP 的
`saved_readings`/`produced_readings` 增加原 reader 的 `generation` 与 `review_calls`，
画像详情/批量/导出继续使用原投影。实际 model、selected_profile、logical_profile、source_label、
reasoning_effort 按原成功回执展示；逻辑池名不能代替真实模型，也不保证每次由 Grok 审核。
接收任务时把核定指南冻结到已有 `summary_json`，queued/failed 状态只读保存元数据，
不在 GET 时重新校验可变原稿 hash。旧任务缺少该摘要时，仅呈现保存的显式选择；
省略选择且无法还原的历史记录标 `resolution_state=unknown`。submit/执行前的硬校验保持。

本卡真实观察由 A/B3 另行冻结并启动隔离 HTTP app：最多三家首读加三家保存稿复核，共六任务，
沿原锁串行。每任务独立 3000 秒、100 万保守账本、6 物理请求含 3 恢复（每逻辑最多 3），
有价最多 5 元；每股两阶段合计 6000 业务秒/200 万/12 物理/10 元，
组上限 18000 业务秒/600 万/36 物理/30 元，未知单价仍为 unknown。
整组绝对墙钟由 A 从首次提交起限 18000 秒；排队/准备与阶段业务时间分列。
本段是本卡资源说明，不是新服务启动命令或生产授权；原生产 HTTP 窗口仍耗尽且不修改。

B1 离线验证入口为 `tests/unit/test_research/test_company_profile_6gm_processing_policy.py`：
仅替换外部传输，原 execute_configured_task/provider/TaskService/writer 处理非空主营、
产品服务及赚钱方式，再从磁盘计划源核/修订/终核并检查 HTTP status/result、详情/批量、
query/export/fresh。受控响应不证明新策略的真实模型准确率或未见泛化，真实三家质量由 A 独审。

### B1 离线交接与冻结（2026-12-02）

12 个不同直接用例已分批通过：HTTP v7/v8 两条非空完整链；CLI v8/默认 v6 两条完整链；
保存 v7 被省略选择的新计划继承且自身终核拒绝不外放；真实 v1/v4 作者通过省略选择的 v2
保存稿复核；3 个非法/不适用选择零网关创建；2 个旧序列化 fingerprint；
另 1 个接受后原稿变更的失败任务，其 queued/failed status 与 result 均 200，旧非空稿可读，
复核新增发送 0。前两条 HTTP 正例复用初批回执，HTTP 元数据失败路径另作直接复验；
不声称一次最终完整 suite 全绿，也未宽跑或修改 GK/GL 的正确旧断言。

执行环境统一先 `source scripts/quote_dev_env.sh`，Python 固定
`/home/python/miniconda3/envs/Quote/bin/python`。本轮精确命令中的公共前缀为：

```bash
/home/python/miniconda3/envs/Quote/bin/python -m pytest -q -x \
  -o cache_dir=/home/python/Quote/data/QuoteBak/company-profile-6gm-b1-4E90K9CT/cache \
  --basetemp=/home/python/Quote/data/QuoteBak/company-profile-6gm-b1-4E90K9CT/<批次> \
  tests/unit/test_research/test_company_profile_6gm_processing_policy.py
```

批次 `verified` 不加筛选：2 HTTP 通过，随后共享测试库复用旧 completed work 导致 CLI 非空断言
失败，保留失败结论；只将夹具改为真实初始化空库的独立副本及原 readiness 回执，未改业务断言。
批次 `remaining` 加 `-k 'not http'`：当时 9 passed / 2 deselected，152.95 秒。
之后新增的 P1 单例在批次 `status-regression` 加 `-k 'accepted_review_source_changes'`：
1 passed / 11 deselected，41.61 秒。最初禁用 cacheprovider 与 strict-config 不兼容而 exit 4，
以及中止的初始化/ASGI 排障均不计通过。沙箱线程到事件循环唤醒不足仅以测试定时器处理，
未替换 router/provider/phase/identity；本卡共 32 次脚本传输，真实模型/网络/付费调用均 0。

编辑前备份加载得到的旧 canonical plan SHA256 固定为：
v1 `031d2e125a0b906ec45709365cf45fafc7c320b0738d3fbf495b2a04db4df480`；
省略选择的 v2 `3971959e338bd18ee8afa3532a1278c047f262e5652b14d73526cac929863512`。
新测试验证一致。新增测试 Ruff 全通过；两个 owner 排除编辑前已有的
SIM102/C408/BLE001 三项后全通过，原三项不属本卡修改范围。

两个 owner 最终冻结 SHA256：

```text
task_entry.py 79146f7720b1235134f42c82856911a22cb46fb5a98d394f7cc4f970bdd18db0
http_tasks.py 6275869fe14ec65c4d033e42728783a300c9e6d72dccec2afc3c69207afaa408
test_company_profile_6gm_processing_policy.py da44fd3e74ad8ff6094b31dd00e5c9a2165eb3585404450f1f48f5705ee61f5a
```

本节是 B1 唯一交接入口，后续真实隔离服务/六任务及语义质量由 A/B3 接续；B1 未启动服务、
探针或真实 LLM，也未调用 Git/提交/推送，A/B2/并行 futures 与初始 dirty 未处理。
文档原 17669 字节前缀与开始备份逐字一致。已结束调试根、最终测试库/制品、缓存/日志和
用毕的代码备份合计清理 18502090 逻辑字节；仅保留
`data/QuoteBak/company-profile-6gm-b1-4E90K9CT/http_tasks.before.md`（17669 字节），
用于 A 对本段追加范围核对，A 审核完即可清理；不按日期删除共享或未知归属临时目录。

### 6.GO：显式成员时间包络与 v9 指南（2026-12-03）

新 v2 计划可显式选择 `company_profile_section_guide.2026-12-03.core-source-pairing.v9`，
保存稿复核省略选择时继承其 v9；旧 v1、默认 v2 及原指南顺序/hash 保持。
冻结新双池计划时分别调用 `logical_route_snapshot(config, name, member_timeout_envelope=True)`
并按本卡授权设置 `budget.logical_seconds=2700`；省略该 keyword 仍生成原 min 快照。
验证只接受当前配置的精确默认或 max 包络快照，角色请求仍取快照、计划与实际余时的最小值；
实际物理超时/重试继续由原网关按成员配置限制（Grok 900/2700、0 同源重试，官源 600/2700、1 重试）。
此能力不更新已安装 HTTP 窗口、共享配置或旧计划；离线传输验证不代表真实模型语义质量。

v2 **CLI执行计划**还可显式选择`action="run"`，沿原TaskService在一个累计预算内完成选章、抽取、源审及必要修订/终核。它仍要求明确股票、报告版本、冻结路由和有限预算；通过内部身份标记走指定股票的原enqueue/drain路径，不依赖无关全市场census，也不处理别的已排队工作。正式资产必须先由原登记入口就绪；preview可核实际eligible。全市场默认run仍使用原registry，active first-expansion不得旁路，v1继续拒绝run。HTTP请求动作仍只有first_read/review_batch/enrich，不接受run。

同步provider与公共网关的共享异步协调器须具有一致的事件循环归属。本卡真实并发采用独立工作进程；不能把同进程多个同步TaskService/asyncio.run并发当作已支持路径。回执包装器现透传每次RPC的release_client钩子，避免跨loop保留/关闭HTTP客户端；这不等于公共协调器任意跨loop并发已修复。下一真实批次须先冻结支持的执行模式和整公司累计资源，5个正常模型请求加3次恢复不能按只够6次物理的小档保证完成。

本轮交付为[两份有源研究稿及机器数据](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-core-reading-and-review-20261203/profiles.md)：缺项随标准information_gaps和suggested_acquisitions呈现。原线上99股与耗尽窗口未变；本包没有覆盖既有更丰富的补读稿，也不代表正式质量通过或新策略已安装到8000主服务。

6.GP：v2单股`run`／`first_read`／`review_batch`计划可显式设置`source_gap_follow_up: true`，省略/false保旧序列化/hash。first_read仅存待核首稿及schema政策；run沿磁盘复核计划接续，显式review_batch也可将保存的最多6个有效问题（核心优先、允许特色/补充）合并为一次原enrich。同provider/公司预算，剩余不足3次物理、停止或失败保稿；原父work/hash请求及子记录/队列owner幂等，不递归或另付费判定。手动enrich保持原方式，仅原element/question完全匹配才绑定context；已有子稿可从已验证同报告链继承请求起源及其hash。FOLLOW不从保存身份继承；GET/查询/导出不发模型，HTTP动作边界保持，真实观察由A独立快照执行。

B2 2026-12-03最终回执：A已修导出兼容及模型判定标签，B1已允许context起源≠直接base。`test_company_profile_6gp_follow_up.py -k saved_first`先3通过/1失败（进程导入旧B1校验，跨子稿review请求未带context）；修正后新进程单跑resolved分支1通过，四个完整分支收口，query/export/fresh一致。原登记/preview、本地PDF及首稿→初核→enrich→修订/自身final共8次离线传输，同provider/预算，run及saved review/enrich幂等通过；另显式手动enrich3次证明子稿base可继承祖先原请求、后续unresolved不抹已有有效resolved。复用此前14项直接边界及5项必要GO兼容；原导出/旧context失败概要保留在本段，不计正式语义成绩。Review无剩余阻塞，窄静态检查通过，2处既有F401保留；本次业务代码/测试hash未变，仅更新本回执。前轮本人根已清226文件/16031014逻辑字节，本轮`QuoteBak/company-profile-6gp-b2-recheck-7aOFOSLa`已清175文件/9269339逻辑字节，均可由测试重建；必要记录仅本段/测试。0业务联网/真实模型、主写、Git写操作、重启；A/B1及既有dirty未触碰。

6.GP整合及真实结论见[同卡结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-source-gap-follow-up-20261203/result.md)。84整合通过后，唯一真实G在完整抽取后的合法默认字段消费处停止，未执行源审/补源；2行修复及41必要复验通过，待核51/67仅保存包，不是线上/API已更新。CLI计划支持新flag，现有HTTP action/已安装窗口及余量不自动改变；不需为此重启主服务或重抽旧99家。

6.GQ新增显式本地`company_profile_local_task_plan.v1`模式`consumption_mode="local_complete_response"`，通过原配置任务把完整保存响应恢复为待核记录；`saved_draft`使用`source_descriptor`及原选章/抽取wire、ledger的路径/hash引用和原sequence。新descriptor标识`company_profile_saved_complete_source.v1`，含原report/PDF、native cache、author_workpaper与frozen_plan的hash引用；它是新派生来源说明，不是旧checkpoint。该模式不构造网关或供应商预算，不能继承自动补读权限；原失败、费用、作者及requested/reported model仍可见。随后另一个明确授权的原review_batch计划才能源审；设置`source_gap_follow_up: true`可按本轮预算至多一次模型问题enrich。旧本地格式恢复计划/hash、HTTP action、主服务安装窗口和额度保持。本轮国海真实结论见[6.GQ结果](../../openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-saved-draft-review-follow-up-20261203/result.md)，未部署或自动重抽其他股票。

缺项API的当前状态看`information_gaps[].active`与`gap_resolution.status`：过滤`active !== false`得到仍待获取项，已解决项可保留为历史声明，原`status="not_acquired"`不追改。6.GQ实际三个模型问题中两个`active=false/resolved`、一个`active=true/partial`；后者保留`remaining_question(s)`。原指标`value=null`时读取`raw_value`及单位/限定，不把null当零、已标准化可计算值或准确率达标证据。本包新画像尚未写主99家目录，也未修改主服务任务窗口。
