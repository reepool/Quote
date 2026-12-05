# 6.GU 锦华只读失败诊断

结论：可在原 review owner 做窄的父级 hint 归一化，但须显式新消费版本；当前冻结整组不得热修。本次仅离线绑定复现，未实施仓库修复。

- 公司：`920015.BJ`；完整 task_id：`profile-http-889d13e9688765a41cb2e69a428322b5`。
- 初稿：`bp-work-d006c662cf17d2b7ce1fee11`；审稿：`bp-work-7a247da9ea5b29709a7afa4f`。
- 只读 runtime：`/home/python/Quote/data/QuoteBak/company-profile-6gu-b2-runtime-20261205`。证据仅取本 task 的 001—003 回执、budget/result、上述 workid 与审稿 checkpoint；未读北部湾港响应或 A 参考/答案/审核稿。
- 原结果：3 物理、195891 保守账本、费用 unknown；只有选章、抽取、初核，原链 `incomplete`，无修订/终核。原失败、剩余额度、整组分数全部保持，不续跑。

断点：冻结 `app/research/company_profile/workpaper_review.py:1088` 的 `_fact_map` 已包含 59 个唯一事实；`workpaper.py:430` 展开全部供链子项，`:1442` 前后的真实模型校验拒绝重复 ID。初核 11 条意见中，`f-scp-f1-citation` 给 `affected_fact_id=scp-f1, element=supply_chain`；003 实际请求也确有该父级与事实。实际 owner 为 `position`。`:1414` 只归一已知子项 hint，父级被 `:1426` 判 unknown，`:1540` 遂置不完整，修订目标为空。其他 10 条有效意见仍在原稿保留，不能称它们全部丢失。

引用意见有实际依据：原事实只绑 `source-0036`（物理48页）及 `source-0008`（12页），两处“能源电力”为下游应用；`source-0039`（51页）另载蒸汽、电的采购。归一 hint 只解决消费断点，不能自动补引或认可原引用。原响应 hash 为 `1ffeff09a0d1605ceea3185925325d294a8b707a74e17ea74da6bc06595fca2f`，保存原件未改。

最小建议：在 `:1414` 之前，由显式新消费策略启用以下结构条件：`compact_core`、恰为 `supply_chain`、该父级实际存在、`affected_fact_id` 唯一现存且实际 owner 属于三个合法供链子项。仅 `model_copy(element=canonical_owner)` 并留本地归一记录；复用后续原校验。无需改 `_fact_map`，也不要把父级直接加入通用 known 集合。无 ID、新事实、拼错名称、非供链 owner 均不能借此映射；不猜内容，不改事实、hash、evidence、action 或数值。

验证：`reproduce.py` 只装载冻结的三个纯模型/结构模块，抽取原 `review_workpaper` 第1386—1540行，在内存插入候选分支，停于 `if targets` 之前；未导入应用初始化器、构造 provider 或执行 TaskService/writer/数据库。真实 typed seed/response/finding 校验保留。20 项离线工程检查通过：原失败及原11条投影精确复现；候选保留其余10条原意见（8指标限用、2主体限用），11条均可绑定，唯一修订目标为 `scp-f1`，该事实仍隔离。错误证据、错误/缺失ID、重复事实/意见ID、拼错hint、非供链owner、供链缺席、陈旧hash、错误指标位置、不完整主体证据均未获放行；canonical子项及旧非compact行为保持。另两供链子项只验证结构归属，不评价其合成意见语义。13个相关冻结输入前后hash一致，详见 `diagnosis.json`。

必要后续回归及版本：先复用本次原响应与正反例，再核新策略进入 `workpaper_llm.py:179` 的处理身份、任务计划/hash及产物记录，旧默认和冻结 v24/v18 行为保持。保存响应须保持原 raw/hash/出处，不把改写后的 payload 伪装原 accepted 回复。原owner的修订源检查及候选自身终核仍须保留。代码接入及真实修订/终核均属后续显式授权范围，本次不执行。

复现命令（只写本目录）：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh || exit
/home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gu-live-b-diagnosis-20261205/reproduce.py
```

边界与收尾：新增网络/模型/任务均为0；未操作Git、仓库、runtime、主库或共享配置。`binding_contract_status=completed` 仅指离线修订前的绑定合同，绝非真实整链完成或提分。诊断根起始为空；未删除他人产物、释放0字节；仅保留本脚本及 diagnosis.json/md 供A审核，审核接收后可清理。四个TMP变量始终为QuoteBak。
