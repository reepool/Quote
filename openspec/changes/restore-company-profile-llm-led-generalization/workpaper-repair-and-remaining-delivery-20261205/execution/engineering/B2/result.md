B2 的保存响应接续工程已完成，供 A 有限审核和最终统一冻结；本轮真实模型、联网、真实业务任务均为 0。锦华/铁龙缺少的真实修订和自身终核尚未执行，受控验证不代表新的语义质量或 GU 分数。

完成内容：

- 原 `TaskService.execute_review_batch → execute_review_recovery → runtime → review_workpaper → 原 writer` 接续；不增加业务循环或 writer。新显式消费身份为 `source_review_saved_response_resume.v1`，须同时启用 `unique_existing_fact_id.v1`。
- 原磁盘 seed 与原 report/evidence/reading_scope/generation、seed hash、每个原响应 raw/payload/hash/作者身份一致后，本地重新消费原初核。铁龙原真实修订与终核同样原样重消费；只把原未完成目标送一次合并修订及其自身终核。
- 锦华实际离线保留 11 条意见，其中 8 条指标限用、2 条主体限用，剩余 1 个目标完成非空受控修订/自身 final。铁龙保留全部 44 条意见、24 条已终核修订、1 条真实拒绝及其他局部意见/缺项，只处理 6 个未完成目标，受控最终采纳总数 30；旧 24 条内容和意见不变。三类无效新终核均不采纳新候选且保留旧 24 条。
- 两条成功链均从保存 JSON 重新加载，使用新 TaskService 实例；各只发送 `repair_profile_workpaper`、`verify_profile_workpaper_repair` 两个受控请求。原 writer、query/export、fresh reader、ASGI 年报详情完全一致。完整原 seed 供源为固定原 v9，旧 source_text 不改变。按 A 最后明确要求，已将 B1 的 `TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION` 在 `supported_task_section_guides()` 最窄 import/return 注册；两份 v9 计划保持原样，13 股实际 HTTP/v10 frame 集成由 A 核对。
- 两份普通 v2 计划保持 `authorization_status=planned`，分别位于 [锦华计划](plans/jinhua/task-plan.planned.json)、[铁龙计划](plans/tielong/task-plan.planned.json)。各公司原 JSON lineage 为 GU 只读 archive 的私有精确副本，未抽取整套旧 runtime。archive、checkpoint、record、fixture 和响应 hash 在各计划 `source-binding.json` 与 [result.json](result.json) 中。

窄接点与新增字段：

- `workpaper_review.py`：原先 `contract_error` 会阻塞普通恢复，不能重消费该原初核；新显式分支接受带出处/授权的 `saved_review_input`，并从原响应推导保留核修，不信任调用方自填结果。原未知/重复 ID、证据、内容 hash、覆盖、动作与自身 final 约束继续走原 owner。
- `task_entry.py`：新策略只允许单股 `review_batch`，须显式 ID 归属策略，禁止补读。外部可传 `shared_started_wall`，仅该新接续可使用；原执行 fingerprint 记录共享时钟，原 LlmRunBudget deadline 取公司期限与整卡期限较早值。省略时旧计划序列化与 hash 不变。
- `runtime.py`：校验显式保存 seed 绑定及现有 resume hash。
- 已在开发中先通知 A 的额外 owner：`reads.py::plan_review_recovery/_prepare_review_recovery` 只接收/转发显式输入；`operations.py::execute_review_recovery` 只校验/转发并保存原 schema/source 策略。没有修改 B1 两文件、dirty core、共享配置、主库/服务、OpenSpec 或 Git。
- `saved_review_input` 字段为 `schema_version/original_seed/original_seed_sha256/source_sha256/source_member/response_sha256s/approval_reference`。运行身份只保存其元数据副本 `saved_review_input_binding`，原 seed/resume 继续由已有 checkpoint 保存。原拒绝、错误、raw、usage/费用和原评分均保留在旧记录/只读 archive。

验证方式：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B -m pytest tests/unit/test_research/test_company_profile_6gv_saved_review_resume.py -q --basetemp=data/QuoteBak/company-profile-6gv-b2-20261205/recheck -o cache_dir=data/QuoteBak/company-profile-6gv-b2-20261205/recheck-cache
```

最终 B2 新测 12 passed（174.35 秒）；直接兼容回归 20 passed（14.62 秒），另有 v1/v2 省略/hash 两项直接核验，精确结果和 XML 见 [result.json](result.json)。原 GU 41 和永久 fixture 11 的既有回执复用，没有跑全套测试。正确性 lint（E9/F63/F7/F82）及 `git diff --check` 通过。全仓遗留风格建议不作本轮阻塞。

有限 Review 的阻塞修复包括：旧 contract_error 只能重做初核、无法排除已完成核修目标，以及普通恢复会丢失未改事实已核内容绑定。新模式在原 seed/source hash 完全一致后保留原内容绑定，未放宽 legacy 恢复。新候选缺失自身有效 final 仍隔离。当前没有已知本卡工程阻塞；真实模型效果尚未评估。

A 的启动方式：

1. A 冻结 B1/B2 最终代码、实际配置/两池快照、两份计划及原正式 PDF/native 缓存供源；把自己要执行的计划副本置为 `authorized` 并写实际冻结授权引用。旧两接续维持原 v9，13 新处理选已注册的 v10。该注册后只做新 v10 普通计划与两份旧 v9 计划的直接解析验证，复用已有效的完整接续回执，不重复跑未改链。
2. 用 `importlib.util.spec_from_file_location` 加载 [saved_review_operator.py](saved_review_operator.py)，在 A 原有执行环境调用：

```python
await b2_operator.execute(
    frozen_authorized_plan_path,
    storage=a_private_storage,
    page_source=a_existing_official_pdf_native_source,
    started_wall=a_shared_started_wall,
    llm_config=a_frozen_llm_config,
)
```

`execute` 只转发原 `execute_configured_task(action="review_batch")`，不创建新时钟、不运行 13 股循环、不自行建主库。A 的 page_source 必须从已有正式 PDF/native 缓存绑定原报告，不能为本卡重新选章/抽取/初核/独立补读。A 在首次真实发送前给同一个 `started_wall`；两接续和 13 新处理共同结束于 `started_wall+104400`，13 派发须在 `+86400` 前，由 A 的派发器负责。每旧股最多 6000 秒/1M/8 物理含 6 恢复、每逻辑至多 3 恢复、逻辑 2700 秒，只许一次修订和自身 final。旧 GU 预算不续。

如需在新空的 B2 根重建计划，先 source 环境，再用 `PYTHONPATH=/home/python/Quote /home/python/miniconda3/envs/Quote/bin/python -B saved_review_operator.py prepare jinhua`（或 `tielong`）；prepare 只读归档并创建新私有副本/计划，使用 `x/xb` 拒绝覆盖已有文件。本次两份计划已经生成，无需重复 prepare。

注意事项与清理：

- [offline-evidence.json](offline-evidence.json) 保存两条实际离线链的计数、响应/输入 hash、保留与新调用归属；所有缺少的新响应均清楚标记为受控工程结果，绝不冒称 GU 原真实结果。
- 本轮起始 B2 根不存在，起始本人垃圾为 0；末端清除本人所有已结束测试库/过程副本/缓存，释放空间及精确路径见 result.json。保留计划及其原 JSON lineage 至 A 接续/审核结束，小型 XML/hash 回执保留至 A 收入正式交接。没有清理其他人的根。
- 此根是可清理临时区。遵照本轮不改 OpenSpec 的要求，A 须在清根前将必要计划/operator/回执收进既有持久交付入口；不要只留在临时目录。
- 未提交、未推送、未操作 Git index/history/remotes。任务开始前既有改动及并行 B1/A 内容保留，详见 [git-final.json](git-final.json)。
