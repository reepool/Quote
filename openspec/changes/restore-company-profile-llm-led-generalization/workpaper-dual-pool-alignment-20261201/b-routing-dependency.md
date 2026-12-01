# B2：必要 provider 接点（待 A 裁决）

2026-12-01，基线6ae32995；B2尚未修改范围外文件。

原`CommonGatewaySemanticProvider.workpaper_request`在`stage5_provider.py`的profile_override检查只查`config.profiles`。当前`semantic_extraction`和`workpaper_review`都只存在于routes，profiles不包含逻辑名。因此新v2计划的初核、修订和终核会在任何发送之前被`workpaper profile override must be an existing enabled profile`拒绝。

最窄接点：将该检查接到既有`config.is_logical_profile_enabled(profile_override)`，该网关函数同时支持具体profile和route，检查池及完整候选的enabled，不增加调度循环或改变调用顺序。可由A落实或明确授权B2这一小段。B2在`_PlanProvider.workpaper_request`内完成按role冻结超时取min，不要求B1文件增加时限字段。

另：实际当前ZAI配置已是逻辑2700/物理900/high，而非交接早期420/medium。本卡冻结实际配置，不自行回改；抽取role逻辑取成员最小1500并受plan.logical上限约束，具体尝试仍由网关公平分窗和原总截止约束。

## 第二处真实依赖：旧report meter的实际绑定设置

`bounded_entry.py:_meter_profile(config,binding)`只传model/output-field/stream/disable_thinking，不传min_output_tokens、reasoning_effort或structured-output-mode。B2尝试在reading_budget按model查共享配置补缺时，已有`test_deepseek_process_uses_documented_max_tokens_only`证明它会把另一个配置中的同名模型high混入实际不带high的请求：新预检与实际payload不等。这不是测试期望应被修改的问题。

最窄修法建议：A授权在该原meter builder增加所选实际profile的name/min_output_tokens/reasoning_effort/实际structured_output_mode；reading_budget仅消费这个task-bound meter，不从全局配置按model猜。历史冻结meter缺字段保持旧形状解释，新的绑定直接携带实际配置属性。没有改变旧业务循环、截止、源选择或共享网关，避免添加新的预算平台。B2待A裁决这一小段，其余独立验证继续。

## A裁决后状态

以上两处先后获得A明确窄授权，现均已完成。第一处仅guard通过网关enabled resolver认可route；第二处仅原meter结果补实际成员输出设置，并在`reading_budget._meter_payload`以真实request的response_schema交网关_select_output_mode决定实际模式（包括auto→json_schema），不按model全局猜测。新旧payload直接等值、坏route拒绝及原入口证据见唯一B2交接；早期依赖描述保留其当时观察，不表示仍阻塞。
