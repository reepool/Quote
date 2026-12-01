# 6.GK：双池接入与指标局部保真对齐

用户要求充分理解新双池、客观评估画像侧建议，必要时同步OpenSpec。本轮授权范围是评估及规范/计划更新；应用实现、真实调用和生产激活状态分别记录，不把文档完成当代码完成。本卡沿A/B v3，原唯一TaskService/writer/read/query/export，不修改公共网关团队的config或utils/llm实现。

用户随后明确要求“审核一遍看看有没有遗漏和错误，没有问题就动手实施”。A复核后现授权连续实施GK3—5及其离线原入口验证，原评估时点保留；没有新增供应商付费调用/真实样本/窗口或生产启用。审核补清：新格式策略需有持久身份及落盘读回上下文，不允许仅fresh validation成功；null前仍核显式值/符号/单位冲突；路由计划需冻结完整候选和指纹，旧v1序列化/幂等保持。只因pure-format救回不能标已源审，候选仍走自身终核。

## 目标和已核问题

详见`workpaper-dual-pool-alignment-20261201/assessment.md`。已确认：单个指标格式可连带丢整个fact；默认工厂v2、近期开发显式v3；固定执行计划会清routes/pools；部分预检未计实际min_output floor。默认短时限/单batch并发1也存在，但不等于全部入口受300秒强杀，reading_budget不是当前章底稿的直接调用者，不依此扩做旧链或重建通用流水线。

业务目标是让新双池真实返回的正确公司描述与合法指标被消费，问题metric以有源不确定形式局部保留，并保持原文审查底线；在同一原入口按职责使用新池及真实预算，避免再用单源脚本限制池能力。主营/产品服务/赚钱方式仍先行，供应链/尾项/特色可缺，框架外有源发现允许。

## 当前实现自主范围

1. 在原格式owner实现显式新策略，承接v3机械分组；仅纯格式问题metric原位置保value=null/raw/来源/限定及程序原因，同fact其他合法metric/正文保留。错数/符号/量级/币种、未知引用和错误正文不借null通过。抽取、修订、保存响应恢复、落盘/新实例三读走同一规则；旧策略/首次失败不追改。
2. 在原显式计划/TaskService增加版本化逻辑路由模式：选章/抽取/修订=`semantic_extraction`，初审/候选终核=`workpaper_review`。保旧具体源模式不变；新模式保实际routes/pools，冻结候选模型/host/resource及配置指纹，不自行分配供应商、复制retry/failover循环。按真实返回记录selected_profile/model/source/reasoning/route/attempts，Flash源审不一律标Grok高阶。
3. 沿新模式实际调用链对齐预检及网关的effective max output与完整payload；时限取已冻结配置和明确业务预算，分准备/排队/逻辑/物理/总窗计量，全部受总截止。不得全仓修改StageBudget，或把准备耗时移除总窗以增加授权。并发按真实瓶颈/任务和资源上限配置，60/20不是业务并发授权；已有两阶段与原owner优先复用。

范围原则上限于workpaper_metric_format/workpaper/workpaper_llm/workpaper_review、task_entry及真实涉及的预算/操作接点；只为本卡实际调用修P0—P3。公共网关配置和库只读，发现缺陷按边界交接，不新增registry/validator平台、源别名规则、额外模型阶段或自动补读循环。LLM做开放语义判断，程序做可靠结构化与硬校验。

## 验收与顺序

- 保存回执回放与受控反例先证一个坏格式metric不再拖合法分部事实，raw/限定/指标索引稳定，实质错数/单位/币种/源冲突仍拒。不能只改丢弃日志或把未核内容算准确。
- 原TaskService走一次非空选章/抽取→保存计划源核→必要修订/自身终核→原writer/query/export/fresh。受控传输证明逻辑route命中正确池、具体成员/权重候选与回执真实、同源/切源次数和费用累计、不越原截止。
- 预检与实际gateway payload的输出floor/thinking/字段/schema一致，覆盖2500/12000在指定成员被提升32768、不同role/fallback，以及预留不足在发送前停止。旧v1固定计划、旧v2/v3/v5-v9既有读取/恢复兼容，不覆盖旧结果。
- 先单股纵向闭环再必要小批并发，不为测试数扩大范围。模型质量提升另按独立原文/实际完整自动层测量；格式挽回率不是语义准确率，默认权重不是审核质量保证。

A先冻结实现/验收口径，B同窗连续完成局部实现、直接验证及必要Review。此次没有新增供应商发送、真实样本、窗口、预算或生产授权；未来真实验证须先明确候选供应商集合/公开材料范围、时间/账本/物理请求和恢复总额、版本与停止条件，不借旧GJ余额。

本次应用实现分两个不重叠的B工作包：格式owner负责workpaper_metric_format/workpaper/workpaper_llm/workpaper_review及直接测试；任务接线owner负责task_entry/reading_budget和直接测试，必要operations/runtime接点先给出真实依赖证据后再改。共享接口为显式格式策略`source_metric_unparsed_value_null.v4.local-preservation`（常量LOCAL_METRIC_PRESERVATION_POLICY），新逻辑模式采用它，旧固定计划不追改。A负责规范/独立Review/集成验收/Git；B不改公共网关、共享配置、主研究库或服务，不自行commit/push。

实施结果已完成GK3—5：显式v4原位null/持久身份、新task_plan.v2两池/角色预算/许可成员冻结、非空原入口两阶段及60个新离线用例通过，详`workpaper-dual-pool-alignment-20261201/implementation/result.md`。原评估/计划文字保其时点，代码完成不等于真实多源语义质量已测；本次0付费请求/主库写入/生产启用。

用户随后要求评估并修正审核发现的全部真实问题。6.GK6限定修复两处已通过原绑定路径复现的v4回归：外币名称末尾“元”误当货币尺度，以及完整raw自带尺度被早先另一表头覆盖。二者会丢弃有源合法事实，属于阻塞性缺陷，不是新增语义规则；B合并修改原单位检查及直接正反回归，A独立复验。不得借此猜值换算、放过实际金额/单位/币种矛盾、改旧策略身份或扩建币种目录；无新增模型、共享配置、API数据或生产动作。

GK6已完成：新增6个完整绑定正反例先红后绿，最终相关142项通过；A另6项源校验确认近似/人民币装饰单位及外币保留，真实表头/数量级冲突仍拒。仅原2单位检查owner与1直接测试文件修改，没有新增币种目录、语义门槛或调用。原GK3—5时点结论保留，后续审核修正和验证详同一implementation/result.md。

A在直接链审核确认`stage5_provider.workpaper_request`仅按具体profiles查override，现将该provider的逻辑route识别guard窄修交任务接线owner；未知/禁用route仍拒，其他授权、schema和source检查保持，不另建发送分支。验收须实际经过该原provider到公共LlmClient，不能mock掉它后声称双池已通。

新逻辑模式须显式继承已交v24/v18阶段/主体限用、v6机制优先和v9嵌套编号来源基线，再选择v4指标格式策略；不能只切路由而回退到工厂旧v22/旧选章。旧v1仍按原冻结设置处理，不能为新模式改写旧计划或宣称新的语义质量已经达标。

预算侧直接回归又确认旧report的`bounded_entry._meter_profile`未传floor/reasoning/output-mode，现授权任务接线owner仅补该meter builder携带实际已选profile属性，旧meter缺字段沿原解释，reading_budget不得按模型名跨配置猜参数；不扩大旧报告业务/调度循环。

开发前先核并清已结束/无依赖的本人临时库/日志/副本，所有临时物在QuoteBak；源与必要证据留一套、旧99/555和既有dirty保护。真实启动前使用稳定隔离代码/配置快照，避免共享源码在途改变；旧冻结样本/首次成绩保持。结束清本人临时物，规范/有限Review和可隔离普通Git同卡收尾。
