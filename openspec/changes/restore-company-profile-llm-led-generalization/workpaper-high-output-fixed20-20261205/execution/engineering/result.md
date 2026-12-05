# 6.GU B：唯一事实 ID 归 owner 的离线修复交接

最新接续：A指出的临时runtime清理后关键回归会skip的问题已修复。两份永久gzip fixture已落`tests/fixtures/company_profile/`，原owner及业务断言不变；禁止读取原runtime条件下，受影响saved_case集合11 passed、0 skipped、19 deselected，35.20秒。CLI/HTTP及其他已有效回执复用，未重跑。详见文末“永久fixture接续”。

结果：本卡 P1 修复及直接验证完成，待 A 审核。业务代码仅主仓库四个原 owner 文件（38新增/6删除）和一个专用测试文件；没有提交、推送或修改 OpenSpec/docs。依据 business-first-goal 与 A/B v3，在已授权范围连续完成。原 7启动/5完整、两初核消费失败、13未派、失败分数与费用均不改。

## 实际接点

v2 TaskPlan 或原 HTTP policy 的 `template` 显式设置：

```json
{"review_owner_binding_policy":"unique_existing_fact_id.v1"}
```

- `research/company_profile/task_entry.py:161`：可省略参数、v2校验、保存计划及指纹；`:550`传原 provider 的处理身份，`:594`记录执行结果身份。原 CLI 的 `--execution-plan-file` 与 HTTP 安装模板共用此 owner；CLI/HTTP 两阶段工程测试均实际选用。
- `research/company_profile/workpaper_llm.py:186`：构造 `workpaper_review_owner_binding_policy=unique_existing_fact_id.v1`，只允许 stage-bound/v18 的已有独立主干与主体限用组合。
- `research/company_profile/workpaper_review.py:1192`：检查消费身份；`:1423`复用既有唯一 fact_id→owner 映射，任何现存事实的 element 仅作提示。仅复制规范化后的 element 并沿用原说明；原回复、事实、引用、数值、动作、hash 均不改。不添加供链 alias 或股票规则。
- `research/company_profile/runtime.py:212`：checkpoint 读取策略比较包含新身份，防止同为 v18 时混用消费策略。

新消费版本叠在 v18 语义策略上；v18 的来源、主体、期间、metric与候选终核能力继续执行。省略/null 不启用，历史 v1/v2 序列化及两个已冻结计划 hash 完全相同；v1显式选新模式、未知模式均拒绝。每次任务须显式选择；旧计划不被迁移。

## 原断点与实际验证

原 runtime 全程只读：`/home/python/Quote/data/QuoteBak/company-profile-6gu-b2-runtime-20261205`。原锦华诊断和20检查只读复用，不改诊断或原 repro。

- 锦华原003的 `f-scp-f1-citation / supply_chain / scp-f1`，新消费归 `position` 并进入非空修订目标；原其他10条意见精确保留（8指标限用、2主体限用）。没有真实修订/终核可补造；原003字节及hash保留。
- 铁龙原003的 R32–R37 分别为 `supply_chain.position/upstream_inputs/downstream_customers`，按实际ID绑定3个真实子项。另读取原004/005以保留其他已有核修：24条接受、1条修订拒绝、2主体限用、4指标限用与原7未决均保持；六条新接通目标没有自己的真实修订，继续隔离。不能把铁龙其他有效意见一并丢弃，也不能把新目标视为已核。
- 使用完整 `review_workpaper` 和原 gateway provider（只替换传输）重放，不截 AST 或只测私有匹配器。锦华空受控修订/受控加引用候选与接受/拒绝/缺自身引文/缺终核check/未知终核来源均分别验证；未通过自己的终核时，候选不进入可见事实。原两份运行不回写，不记新的语义成绩。
- 未知/缺失ID、未知证据、重复事实/意见/覆盖、缺覆盖、越权动作/额外字段、越权修订、陈旧metric/subject hash、无效metric位置、主体证据不全均拒绝。无ID新遗漏必须使用合法且存在的注册要素，保留原检查。
- 原 CLI configured owner 与真实 ASGI HTTP owner：保存 first_read → 新实例从磁盘计划 review_batch → 非空修订 → 自身终核 → 原writer → lineage最新work_id的typed读回/研究查询/导出一致。HTTP终态记录新策略，原首稿文件不变；仅使用本地生成PDF、隔离库及受控传输。共5个受控阶段，不是真实模型调用。

## 验证命令与回执

以下均先 `source /home/python/Quote/scripts/quote_dev_env.sh || exit`，Python固定为 `/home/python/miniconda3/envs/Quote/bin/python -B`，脚本固定为本目录 `verify.py`。所有生成物只在本目录，四个TMP变量保持QuoteBak。脚本拒绝网络及目录外文件写入（`/dev/null`除外）；仅准许SSL库定位所需本地工具。重跑会重建本目录测试产物并更新回执，不应在A复用当前有效证据时无故重跑。

1. `python -B verify.py tests/unit/test_research/test_company_profile_review_owner_hint.py -k 'not explicit_plan_selection'`：28 passed / 2 deselected，44.54秒，`junit.xml`。
2. `QUOTE_FIX_VERIFY_LABEL=entry python -B verify.py tests/unit/test_research/test_company_profile_review_owner_hint.py -k explicit_plan_selection -x`：CLI已通过；HTTP测试最初错误地按CLI结果包装取execution_plan，失败如实保留于 `junit-entry.xml`（生产代码未因此修改）。
3. `QUOTE_FIX_VERIFY_LABEL=http python -B verify.py 'tests/unit/test_research/test_company_profile_review_owner_hint.py::test_explicit_plan_selection_reaches_provider_and_saved_review_fresh_read[http]' tests/unit/test_research/test_company_profile_6gm_processing_policy.py::test_omitted_field_keeps_serialization_and_hash_exact tests/unit/test_research/test_company_profile_6gk_dual_pool_plan.py::test_v1_shape_and_processing_defaults_stay_exact tests/unit/test_research/test_company_profile_stage_bound_contract.py::test_new_repair_target_and_own_final_guards_stay_strict tests/unit/test_research/test_company_profile_6gp_source_requests.py::test_source_metadata_survives_saved_initial_and_repair_for_final_only_resume tests/unit/test_research/test_company_profile_6gp_source_requests.py::test_nonempty_existing_review_repairs_fact_despite_bad_source_metadata`：11直接回归通过；HTTP测试随后发现应按原研究投影的lineage最新work_id读具体记录，修正测试后单独复验。`junit-http.xml`保留本轮轨迹。
4. `QUOTE_FIX_VERIFY_LABEL=httpfinal python -B verify.py 'tests/unit/test_research/test_company_profile_review_owner_hint.py::test_explicit_plan_selection_reaches_provider_and_saved_review_fresh_read[http]' -x`：1 passed，67.41秒，`junit-httpfinal.xml`；包含真实HTTP终态/非空结果及新实例读回。
5. `python -B -m ruff check --no-cache --select F tests/unit/test_research/test_company_profile_review_owner_hint.py`：通过。四个owner和专用测试 AST语法校验、限定路径 `git diff --check` 通过。

按各node最近有效结果去重：**30专用 + 11直接回归 = 41 passed，0跳过**；不将失败轮抹去，也不为汇总绿色重跑已有效用例。详见 `verification.json` 的 `unique_test_results/test_run_reports/runs`。7条依赖警告不影响结果。初期临时启动器曾缺multiprocessing入口保护、大源包曾被小型gateway fixture资源限制挡住；已修正测试启动器和测试内存预算/时限后验证。原模型资源/收费/次数始终未重开，业务代码未因此放宽。

## Review、保护与收尾

- 已逐项Review四个owner diff及新增测试：无范围内阻塞问题，无非阻塞范围扩张。旧known-hint分支行为相同；新模式只调整hint优先级，所有硬检查留在原执行路径。
- `verification.json`记录29个保护文件的前后相同hash（原app四文件、锦华/铁龙原执行回执与结果/预算、原稿checkpoint/record，以及两份dirty核心文件）。`core_evidence_selection.py`/`core_skeleton.py`开始与结束hash完全相同；其余既有/并行改动未触碰。
- 本目录开始为空，无可清的既有物；其他任务/诊断/原runtime均未清理。所有测试进程结束后，删除本人可重建的`pytest/`、`cache/`、`logs/`和`pytest.log`，文件字节合计3,096,272（约2.95 MiB）。可由脚本重建；没有删除原源资产/原失败/业务数据。
- 保留本脚本、四份XML回执、`verification.json`及本交接一套，供A接收/审核；A持久化必要证据后可清本根。详细保护hash、当前实现hash及专用测试hash见JSON。不创建开发库/原数据重复副本。
- 真实网络/模型/新业务任务/共享配置/生产变更为0；实际新增费用为0。受控传输与模型语义质量分开，本修复没有证明真实新修订或模型理解提升。原两家失败、GU整组失败与13未派保持。
- Git：未暂存、未提交、未推送；由A负责OpenSpec/docs/Git和独立原文/safe交付。活跃开发与验证等待时间未精确分开计量；真实正式复验0次。

## 永久fixture接续（A审核提出的阻塞）

本次只改专用测试的加载器及其导入/说明，新增两个永久gzip和同目录README；四个业务owner与A已核CLI/HTTP快照hash一致。业务测试断言、完整review owner、候选自身终核及实际writer/typed record/reader路径均未改。

- `tests/fixtures/company_profile/review_owner_hint_jinhua_6gu.json.gz`：64,078字节，SHA-256 `14b1ca7e2e7e9e387a81af5e06328b526fa02206193f179bfc777d1dd7948cd9`。
- `tests/fixtures/company_profile/review_owner_hint_tielong_6gu.json.gz`：84,376字节，SHA-256 `2ca6b3b219b802f9e9c527d4957f1094646f8ee2b708f26e6920da05490d28b7`。
- 合计148,454字节；仅两份真实review_seed、锦华003及铁龙003/004/005原响应、原期望quality review/findings、持久读回所需其余原record metadata。删除派生输入中不必要的完整reviewed workpaper及workpaper_receipts重复正文；不复制PDF、开发库、请求或其他公司。期望quality review仍按原类型加载，持久测试仍将实际review结果组装为完整RuntimeRecordV3再走原writer/reader。
- fixture内保留8个原checkpoint/record/receipt文件hash、task/work ID、来源相对路径与4个原response content hash。派生时逐份确认原件前后hash不变；response的UTF-8内容字符串不改写。测试pin gzip hash，并逐响应对照原quality.calls的hash。压缩mtime=0可确定性复现。原件仍以A维护的唯一authority archive为准，fixture只作可移植回归输入，不替代原件/原失败/成绩。
- 测试固定从repo-relative fixture读取，缺文件直接失败，无runtime fallback或skip。README注明来源与权威边界；gzip中的原路径只作追溯，不被测试打开。

实际复验命令（cwd=`/home/python/Quote`，只写本临时根）：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh || exit
QUOTE_FIX_FIXTURE_ONLY=1 QUOTE_FIX_VERIFY_LABEL=portable /home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gu-fix-b-20261205/verify.py tests/unit/test_research/test_company_profile_review_owner_hint.py -k 'original_003 or saved_parent_target or saved_local_limits' -x
```

结果：11 passed、0 skipped、19 deselected，35.20秒。PORTABLE审计钩子拒绝任何原runtime文件读取，连校验runner也不读原runtime，证明运行不依赖其继续存在。`junit-portable.xml`及`fixture-verification.json`为本轮回执；`fixture-derivation.json`为派生来源/hash证明，`derive_fixtures.py`为仅这两案例的确定性派生脚本。Ruff F检查、限定路径diff检查通过；Review无新增范围内阻塞。

收尾：本轮开始仅原必要证据，无历史开发垃圾；本轮所有测试进程退出后清本人`pytest/`、`cache/`、`logs/`及`pytest.log`，移除文件合计10,790,013字节（约10.29 MiB），均可重建。永久fixture与必要新回执保留；临时派生脚本/说明保留到A接收必要证据后可清。本轮未修改或清理原runtime、原失败、其他dirty、共享配置或生产；新真实模型/网络/业务任务0，未暂存/提交/推送。
