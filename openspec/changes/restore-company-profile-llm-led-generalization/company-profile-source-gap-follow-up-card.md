# 6.GP：模型缺项驱动的有界补源与整公司累计预算

执行已结束，结果见[本卡交付](workpaper-source-gap-follow-up-20261203/result.md)：实现及离线验证完成，唯一真实入口在合法默认字段消费处停止；缺陷已修、原响应本地恢复为待核稿，但真实源审/补源实效未测到，不续原窗口。

2026-12-03，用户在GO交付后要求继续推进，接续已授权的开发、既有模型池和同公开材料使用范围。按A/B流程v3、产品总需求和验收计划v2实施；A定界/独审，B沿原owner连续落实。GO窗口已结束，不借其余额或修改旧失败。

## 业务目标及原因

GO证明高阶新等待可以得到有效初核，但标题选章优先级没有稳定补足收益角色；修订三个不完整流又耗尽6物理小档，无法执行已配置的换源。下一应改变信息流：模型指出缺什么，程序复用原enrich，模型再判断是否取得所需内容。不能再只调优先级、逐公司加页码规则或靠字段存在判断完整。

新增显式v2计划`source_gap_follow_up: true`（省略/false不序列化、旧hash不变）。支持单股run/first_read/review_batch：run先沿原first_read保存可读待核稿，再按原磁盘复核计划源审；first_read仍只交首稿；review_batch在明确启用时可继续补源。最多一次合并enrich，不阻断可独立使用的首稿；手动按股多次enrich能力保持。

## 模型结构与职责

新可选源获取政策为`source_acquisition.v1`，身份键`workpaper_source_acquisition_policy`。旧审核输入/schema/序列化不变。启用时，既有初核可返回最多少量具体source_requests，每项element/question/reason/priority（core或supplementary）；程序赋稳定request_id。模型判断重要性与问题，程序不按词表、页码、行业/公司名单或同field存在替代语义。

来源请求是“当前选读信息不足”的元数据，不是经济事实，不强求自带未读页引用，不把未获取说成未披露。允许有解释力的框架外条目和供应链建议，但不把可选缺项设成失败理由。错误/过长/重复请求局部标注，不连坐有效审核意见，最多执行6个有效问题的单次合并计划。

补读及其既有源审/必要final获得原请求上下文时，可返回source_request_outcomes（resolved/partial/unresolved、支持fact_ids、reason及partial剩余问题）。程序绑定当时的规范事实hash，校验请求ID、报告、父work/hash、原enrich关系和当前有效已核对象。事实变更后原“已解决”判定不能沿用；可在同一次final回传当前判定，缺失/不合法则保留未确认。没有额外的专用判定模型调用，不以新条目/同要素存在代替问题已回答。可引用近似/raw/null和不确定范围保持。

## 原owner实施与兼容

- B1：workpaper模型、原review及必要局部源请求标准化助手；source_requests/outcomes/notes只在新政策保留，旧空字段省略。初核及补读自己的终核共用现有调用；孤立无效source元数据，事实/数字/引用/自身final硬约束不降。
- B2：原task_entry/TaskService接线。新布尔只允许v2单股，启动run时首稿→原saved-plan review；review后从真实保存质量记录生成原enrichment-plan并执行一次。用同一provider和LlmRunBudget、稳定请求ID及原幂等/暂停/父绑定，不新增fact store、状态库、调度器或预算框架。enrich匹配父源请求时沿原父报告绑定传入`workpaper_source_request_context`，补读内不递归。
- A：原delivery/reads/enrichment投影。source请求及无效元数据说明进入既有information_gaps/suggested_acquisitions；只有有效内容绑定的模型outcome才改变对应原请求状态，其他缺项保持。原独立人工限制优先，不能被模型静默解除。实际模型/来源/时间、首稿/审后/补读/人工层和剩余缺项分别可读。

## 一次真实观察与整公司资源

仅国海000750.SZ已有公开2025年报、同原hash/现成PDF缓存/截止2026-11-25。一次全新普通v2 run，不载旧答案、A独立参考或人为给定补读问题；请求由本轮模型自主生成。原G三问参考只用于A比较，不送模型。本卡是已见开发观察，不计新20/正式成绩；M/H不重跑。

沿现有semantic_extraction/workpaper_review双池全部许可成员（官方DeepSeek、现有Scorpio、Z.ai原抽取成员），只发送公开目录/所选章节和公开派生稿。整家公司累计最多18000秒、2000000保守账、16物理含6恢复（每逻辑最多3）、逻辑上限2700，含首稿、复核、一次补源和必要修订/终核；有价部分最多20元，无价unknown，不承诺人民币总额。原网关有效输出floor照真实payload准入。达到任一限保已有稿/未解决状态，不开第二次公司窗口或再补一轮。

一个独立进程、私有源码/配置快照，先在相同真实端口初始化并登记冻结asset，原preview确认eligible及报告绑定；非空直接回归、源码/配置与预算冻结后只在获准联网环境发送，DNS/TLS同环境核。无同进程多同步TaskService并发、无热修、无新公司/20/100/充值/共享配置或生产启用。源/配置或关键执行根因不可隔离即停发送，正常有限恢复仍共用原公司账；0发送准备错误须先离线修正，不能改账掩盖。

## 验收、交付与清理

直接验证必须覆盖：先有非空首稿；真实保存的模型请求进入一次原enrich；新的有源说明经审核及必要自身final可读；resolved只关闭对应问题；partial/unresolved/无合法outcome不假关闭；预算在所有子阶段同对象累计；同request/父hash幂等、停止/到限保原稿；旧schema/hash默认兼容。A核实际输入是否无答案泄漏、信息是否新增、原文/主体/期间/重要数字及模型是否真正补足问题，不能用测试数、has-field或模型自评冒充95%/99%。

交一套研究JSON/人读及query/export/fresh/API一致回执，缺项仍可交付。原99/555、GO原件、旧分及两份既有脏依赖保护，不以本次整稿覆盖原丰富补读。必要证据在workpaper-source-gap-follow-up-20261203/；GO本人临时根已清。本轮脚本、日志、库、环境和快照只在QuoteBak本人根，先持久必要证据/hash再清，禁止归档env/密钥/整开发库/完整重复快照。B同卡P0—P3连续实现，A有限Review/strict/隔离commit/普通push及清理闭环。观察结束给补足/部分/失败结论，不为来源采样不稳定再重抽同股；后续前瞻20必须另有具体合同，不自动发送。
