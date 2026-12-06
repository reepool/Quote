# 6.GW2 / B1：八项模型残差与实现责任

后续A要求的永久直接回归已补：`tests/unit/test_research/test_company_profile_6gw_review_guidance.py`。只运行该文件，2通过（3.97秒）；实际原review_workpaper路径的v10初审/修订/终核均带既有自身引用指令，v9完整语义wire与原v8一致。无新增业务代码/真实调用，历史两指纹失败及其原结论不改。该次pytest临时根`QuoteBak/company-profile-6gw-b1-regression-yWDQJGMd`收尾删除；以下为原次调查与验证记录。

2026-12-06；仅复用6.GV保存响应，0新真实LLM/付费调用。开始HEAD为 `09c0b5e4cce0b8be97555e50c5275332c257759b`，已记录脏基线；不改主数据、不commit/push。精确成员、原响应/物理回执位置与hash见[model-residuals.json](model-residuals.json)。

结论：八项偏差均已存在于模型原始抽取，程序未改坏其正文、期间或引用；但发现一处真实接线遗漏：审核侧未把既有v10纳入v8/v9的证据核查分支。已做最小修复，不能将全部残差归为纯模型能力不足，也不能说修后已达到99%。四项API未确证标注遗漏另由B2处理。

## 实际作者与初核（仅六份所属稿）

| 公司 | 抽取实际成员 / reasoning | 初核实际成员 / reasoning |
| --- | --- | --- |
| 远大000626 | scorpio:deepseek-flash / deepseek-v4-flash / high | scorpio:grok-4.7 / high |
| 杭州600926 | scorpio:deepseek-flash / deepseek-v4-flash / high | scorpio:deepseek-flash / deepseek-v4-flash / high |
| 中际300308 | scorpio:deepseek-flash / deepseek-v4-flash / high | scorpio:grok-4.7 / high |
| 金域603882 | scorpio:deepseek-flash / deepseek-v4-flash / high | scorpio:grok-4.7 / high |
| 芒果300413 | zai:glm-5.3-flash / glm-5.3-flash / high | scorpio:chatgpt-sol / gpt-6.2-sol / xhigh |
| 中联000157 | scorpio:deepseek-flash / deepseek-v4-flash / high | scorpio:grok-4.7 / high |

低成本抽取实际为high，不能称low。审核池不保证每次高阶或异模型。远大/杭州后续Sol xhigh、芒果/中联后续Grok high只终核其修订候选；八个本次目标均未被这些final重新核验，不把整链完成说成第三次全文复核。

## 八项因果

| 对象 | 原源与原响应 | 责任结论 |
| --- | --- | --- |
| 远大 RM-N4 | 订单农业、2026年2月设立等在source-0004/p12；原抽取仅绑source-0003/p11 | 抽取漏绑；Grok初核反而声明source-0003支持完整叙述，仅限主体标签。程序忠实消费该意见，未自动添引用。 |
| 杭州 oi-n03 | 客服中心在source-0047/p51，原抽取只绑source-0046/p50 | 抽取引用不全；同模型初核列已检查却无此问题。 |
| 杭州 od-n06 | source-0049/p57标题为2026年度经营管理措施；原抽取把未来AI应用与2025行动合成period=2025年度 | 抽取混期间；同模型初核未指出。程序没有把原2026改为2025。 |
| 中际 F-OD-02 / metric[4] | 原源source-0014/p16为“约64%”；原抽取正文保“约”，指标raw_value已成64%，无qualifier；消费后exact | 模型丢了指标限定，Grok初核漏检。程序按raw字面推导exact；非程序删约。 |
| 金域 MC03 | p29仅该业务变化披露项勾“不适用”；原抽取写“未发生重大变化” | 过度概括已在抽取；Grok漏检。只确认披露状态，宽泛否定仍未确证。 |
| 芒果 MC-F2 | p15“不适用”；原抽取追加“即未发生重大变化或调整” | GLM原输出扩义，Sol初核未指出；不是消费器补出的括号。 |
| 中联 mc-n2 | p20业务变化项“不适用”；p20合并范围变动、p31取得处置子公司项状态分别有据 | 原抽取首句扩义、Grok漏检；后两项有据，不判全句全部虚假或整公司失败。 |
| 中际 MC-N1 | p26合并新增子公司有据，业务变化项勾“不适用” | 原抽取尾句扩义、Grok漏检；不否定有据子公司名单。 |

四明确错误与四未确证分列，保持原402/410源确认率及历史分数。当前小样本无法证明模型错误不可避免，更不能由两模型一致推独立错误概率。

## 提示与最小修复

原抽取实际已带 `EVIDENCE_EXTRACTION_INSTRUCTIONS` 的逐句自身引用要求。原六份初核实际均走通用 `COMPACT_REVIEW_INSTRUCTIONS`：有完整断言、限定、期间、计划非实绩要求，却未带已有 `EVIDENCE_REVIEW_INSTRUCTIONS` 的“先查自身绑定引用，其他页有内容仍属引用缺陷”。代码中v10已在抽取端继承v9，审核端集合漏列，是直接实现缺陷。

仅[workpaper_review.py](../../../../research/company_profile/workpaper_review.py)的导入和 `evidence_review` 集合增加既有 `TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION`，4行新增/2行删除；恢复已有初核/修订/终核指令及同分支限用语义，不新增guide、必填、正则或调用。旧原件不改，无付费复验，所以只能证明接线恢复，不能给出语义改善分数。

实际精简路径没有逐字发送旧长提示的“近/约/超”和“不适用”示例；保原写法/限定/期间的通用标准已有，细节提醒是否更有效仍未测。本次不强加更多提示。关于exact，`WorkpaperMetric.preserve_source_qualifier`读取raw字面，raw为“约64%”时会派生approximate；本例原raw已经“64%”。没有证据支持改默认、全填null或跨句正则找“约”。

## API标注另列

原GV `delivery/api-batch.json` 中上述四未确证对象确为 `reviewed`、`reasons=[]`；未确证仅在审核文档/README中，不足以告知API消费者。模型扩义/漏检是一层原因，独立审核已发现后未通过现有UseReview传入交付是另一层遗漏。B2在新GW副本以source_only及limitation精确限制；B1未重复其工作或改消费者，原GV和原分不改。

## 验证与交接边界

只在内存读权威tar，核归档hash、六原记录/16匹配物理回执及原响应hash；核八目标原文/期间/引用消费前后相同、四原API标注，无大量解包/重复源。

复用现有6.GV表格/原源绑定与6.GM/GO相关验证：36通过，2个旧v4/v8完整wire历史指纹断言在抽取wire index1失败。未做基线重跑，不冒称全绿、不改预期。直接复用 `6gl.exercise` 的既有v9/v10受控流程均completed，三审核阶段均含已有EVIDENCE指令；socket禁网，无新测试文件。命令范围见JSON，`git diff --check -- research/company_profile/workpaper_review.py`通过。这些是工程验证，不是新模型准确率。

准确文件列表：仅改 `research/company_profile/workpaper_review.py`，新增本md及同名json；`workpaper_metric_format.py`、`workpaper_llm.py`未改。未扩全20模型统计，无新测试文件/主数据/共享配置/服务写入，无commit/push。证据持久后清本人 `QuoteBak/company-profile-6gw-b1-Gu2RvABe` pytest/cache临时根，字节未计量；原GU/GV、正式源及A/B2并行文件保留。A可据此独审这处接线修复并与B2交付合并收口，不需为八尾项新增调用。
