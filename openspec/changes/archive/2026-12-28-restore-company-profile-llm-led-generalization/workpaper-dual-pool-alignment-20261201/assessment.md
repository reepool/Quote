# 6.GK：双池网关对齐与指标局部保真评估

本轮根据用户要求核对公共网关变更、当前配置、画像实际代码及保存回执，只做离线评估和OpenSpec同步；没有修改业务代码/共享配置，没有模型调用、业务写入或服务操作。基线HEAD为21d41a38。开发团队交接文档是依据之一，不代替本轮独立核查。

## 双池的实际意义与画像调用约定

当前配置与交接一致：`semantic_extraction → shared_semantic`用于选章、抽取和修订生成；`workpaper_review → workpaper_review`用于原文初审和修订候选终核。前者以Scorpio DeepSeek、ZAI GLM及官方DeepSeek按5/3/2权重调度，后者以Grok high及两种DeepSeek按8/1/1调度。逻辑调用应交公共网关选成员、重试和故障转移，画像侧不再复制调度循环。

两池改善的是职责分工、容量竞争、等待/失败恢复和多源吞吐；权重是调度偏好，不是请求比例或质量保证。源审池可能选中与抽取同模型的Flash，独立源审是一次按原文核查的独立动作，不等于每条都经Grok/不同模型审查。现有WorkpaperModelCall已能记录logical_profile、selected_profile、source_label、model、reasoning_effort、route_fingerprint和usage，后续必须填真实成功成员及各阶段回执，不能用逻辑池名伪装模型名或一律标高阶源审。

当前显式计划执行器`task_entry.py`确实固定两个具体profile并清空`routes/pools`。这适合旧单源冻结卡，不能作为后续双池批量默认；旧合同/首次结果保持。新模式沿同一TaskService，冻结两个逻辑route的实际候选成员、资源/模型/host/配置指纹及预算，不把单源profile的name/model/host合同直接冒充route合同。Grok不作为常规抽取池成员，ZAI不进入当前源审池；若质量任务明确要求某种高阶模型，按实际合格来源要求和已有明确profile处理，不能以权重80%当作硬保证。

两个池仍共享其中相同provider_resource的限额，60+20不是独立的80家公司并发授权。下一业务卡并发和物理次数取明确业务预算与网关/解析资源的共同约束；全部同源retry、schema修复、跨源failover纳入原累计账及截止，不因切池增加额度或重置窗口。

## 单指标问题：结论属实，格式与语义必须分开

`normalize_workpaper_draft`对整条WorkpaperFact验证，任何未获现有格式策略处理的metric错误都可能使该fact退出；其他合法指标及正确叙述随之不进入成稿。局部保真是值得优先修复的P1/P2，直接保护主营分部、避免无效重试。

当前默认工厂仍是v2；但GJ等近期开发卡已显式使用v3。v3能去除与raw同值同单位的合法三位千分位，只切v3不能解决其余装饰/限定词写法。不能将“默认未切v3”泛化为近期所有开发调用都未用v3。

本轮调用当前原函数的受控离线反例结果如下；它们只证明结构消费行为，不是模型质量或原文准确率：

| 一个fact的第2个metric | v2保留fact数 | v3保留fact数 | 结论 |
| --- | ---: | ---: | --- |
| raw=1,234.50元、value=1,234.50 | 0 | 1 | v3解决这一类可逆分组 |
| raw=100元、value=+100 | 1 | 1 | 前导+并非必然错误，不能按交接概括另造修复 |
| raw=12.5%、value=12.5% | 0 | 0 | 单值装饰仍使合法同伴指标退出 |
| raw=约100元、value=100、qualifier=exact | 0 | 0 | 显式错误限定枚举仍导致整fact退出 |
| raw=100元、value=101 | 0 | 0 | 实质冲突，不能借null伪装格式问题 |

已有GJ中国电影真实抽取wire也给出同类直接证据，未新增付费请求：OI-F3前三个metric结构合法，第4个raw=`1,971万`、value=`1971`、unit=`万人次`触发格式拒绝；CC-F2的`2,000余场`与greater_than被现有仅前缀限定规则拒绝；CC-F4的`超过90%`触发decimal错误。它们对应原独立源审中有源但格式未消费的对象。CC-F3结构验证通过、却引用不完整，是不同的来源问题，不能混作格式挽回。来源：GJ `execution/600977.SH/run/wires/002.json`、`a-assistant-audit-600977.SH.json`，原件不改。

因此应采用显式新格式策略（可v4，继承v3），在抽取、修订、保存响应恢复和落盘读回统一处理：

- 仅对已识别的纯格式错误，保整个fact及所有合法metric；问题metric原位置保留，value=null，raw_value、source_unit、期间/主体/证据和语义限定不丢，给程序原因/standardization note。
- 可逆分组/装饰只在与原文同值、同符号、同单位时处理；近似/阈值根据原文字面保留。`-`/不适用/扭亏等不能转0，百分比与百分点、万元与亿元不能混换。
- 不得捕获所有ValidationError后一律置null。错数/符号/量级、币种、未知引用、错误正文或无据断言继续原严格拒绝/局部源审隔离；value=null不能绕过单位和来源校验。
- null不是“已核”，仍过typed约束、引用及原文检查、独立源核；候选仍须自己的终核。新策略必须有持久可辨身份并经保存/新实例验证，不能只在临时validation context成功、落盘后又失败。

交接材料没有附可直接定位的600100完整原始回执路径，本轮未独立重跑其5条/3条全部提案，也不承诺留存率会接近官方模型。实现时优先复用可用原回执与已有GJ反例，分别统计纯格式挽回、实质错误仍拒、未评范围。

## 六项执行约束的客观评估

| 项目 | 当前代码核查 | 修正取舍 |
| --- | --- | --- |
| 默认300秒 | operations和StageBudget都有；已有显式计划/开发卡可覆盖，StageBudget耗尽主要停止领取新任务，并非一律在300秒强杀在途LLM | 先对真实画像入口提供足够且有限的业务预算，分清总窗/领任务/逻辑/物理/队列，不全仓盲改StageBudget |
| 准备耗时扣总窗 | execute_published_task确实扣registry/构造耗时；普通run才自动加载全市场registry，first_read/review_batch不能一概归因于此 | 准备/队列/执行分计时但总窗仍有界；不能通过“分开”偷偷延长已批准截止，定向股票不无谓准备全市场 |
| max_concurrency=1 | 当前单次drain明确为1，限制一个batch的吞吐；已有多公司外层并发和首读/审查两阶段 | 新模式在原owner按有限配置接并发，验证瓶颈后再扩大；当前acquire在semantic前，未证明PDF解析实际持有LLM池槽，不先重建pipeline |
| 620秒/2500/12000 | 工厂/请求有旧默认；新min_output floor会向上覆盖指定成员输出，不能说字面12000仍必然限制该成员 | 新计划按role取网关实际超时/输出配置，保总预算；审查修订阶段也要算32K fallback，不全profile一律32K |
| task_entry清池 | 固定模式真实存在；清池与固定retry会绕开双池策略 | 保旧v1模式，新增明确逻辑路由模式，复用原TaskService；按具体卡取总上限，不无限放开12600秒/96物理 |
| reading_budget低估 | build payload确未叠加profile.min_output_tokens，且有thinking/角色profile对齐问题；当前章底稿run_workpaper本身不调用它，主要调用来自旧report_interpretation/direct_reading/bounded_entry | 新路由主路径预检要与网关真实payload一致，所涉旧预检定向修；不拿旧路径问题解释所有当前底稿失败，不顺手重构全部旧链 |

本轮直接调用网关现有路由窗口计算函数（无transport/请求发送）：三成员均可用、max_hops=2时最多两次跨源切换，即初始加两次切换共三个成员。620秒逻辑override的首窗口约206.67秒；抽取采用当前1500秒时首窗口500秒，足以给Scorpio DeepSeek其420秒物理上限；源审1800秒时首窗口600秒，Grok实际物理上限540秒。阶段总窗/任务剩时还可能进一步截短，不能只比两个配置数字。

Scorpio DeepSeek的effective output=max(caller,32768)：选章2500也可能预留32768，抽取12000同理；这不是所有profile统一上调。预检需按真实role、每候选的effective output、output字段名、reasoning/thinking/stream/schema封装与实际builder对齐，运行仍按实际选中member逐物理尝试记账。32K floor是准入/防截断措施，不是实际用量、内容长度承诺或扩大费用授权。

## 下一实现顺序与边界

将**局部格式保真＋逻辑双池接入＋实际payload/时限预算对齐**合并为同一纵向业务卡，先用保存响应和原TaskService两阶段受控传输验证；只在发现实际吞吐瓶颈后做必要并发调整。新模式的抽取/修订走semantic_extraction，初审/候选终核走workpaper_review；旧固定合同不回算。

真实验证前使用隔离checkout/worktree的代码和冻结配置/路由指纹，核实际module/config来自该快照，凭据按现有方式注入、不复制外传；官方PDF/缓存只读复用。该动作是针对GJ已发生的共享源码漂移，不要求跨团队停止开发，也不建新快照平台。没有新真实样本/预算批准，不发LLM、不启生产或回算旧失败。

本轮必要源文件、网关配置和既有真实回执只读；没有新业务库或完整正文副本。结束删除本人文档基线临时根，既有dirty和他人材料保持。状态唯一接续至6.GK任务和当前change，公共LLM团队已完成的change不重开、不越界修改。
