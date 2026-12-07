# 6.GZ B2：原入口计划与资源准备

本轮仅工程准备，0真实模型、0网络、0新20语义输出；不commit/push。20份原 `CompanyProfileTaskPlan.v2` 已从B1固定名单生成，全部 `action=run`、`authorization_status=planned`、`approval_reference=""`。不是发送批准、20家解析成功或正式质量通过。单一机器交接入口为 [readiness.json](readiness.json)，容量依据为 [budget-estimate.json](budget-estimate.json)。业务v9、验收v2完整自动层、A/B v3与本卡继续适用；保险范围由最终具体scope授权裁决。

2026-12-07 A裁决P1后，本卡另获准修改原 `operations.py::_source_gap_follow_up`：该文件开始时HEAD/暂存/工作区干净。只对已保存的显式v19审核，在去重和最多六目标之前按模型已有 `priority` 选择core；没有core返回 `not_needed/no_core_source_requests`。建议/gaps原样保留，不用语义正则、不新增响应字段。v18/旧默认保持。三项旧fixture定向验证和新源码hash另列于readiness，不追改GY或原始controlled-result。

## 原入口与本轮补证

原 `execute_configured_task → CompanyProfileTaskService` 可显式使用v11选章/抽取、v19/shard10、高输出紧凑模式与两池。普通run先保存pending首读，再用磁盘原计划做review_batch；原writer/read owner负责持久化及读取。审核为K个自己的证据分片、一个宏观、至多一次必要合并修订和候选自身final；保留 `source_gap_follow_up=true` 的至多一次模型问题合并enrich及增量自己的原审核。全链共用一个公司绝对期限、token/物理/恢复账本，无第三审、投票或递归补读。

正式首发评分对象是A答案/人工限制之前的首次完整自动交付，包含合同内上述必要源问题补读；首读pending只作诊断。不把原GU/GX失败改分，也不把GY旧v10稿的审核效果当新v11未见表现。18/20首轮、19/20最终、核心宏召回95%、已审唯一对象99%及原分层/负例/补救/已知错零外放保持。

[controlled-result.json](controlled-result.json)证明的是**旧6.GR内联PDF fixture**的一次完整组合链：首读选章/抽取、1分片/宏观/非空修订/自身final，再一次enrich的同样六阶段，共12次替换传输请求；首稿保存且原件未改，只有一个client/budget，新建议不递归，query与原export一致、合并annual_profiles与research_profile及fresh一致。0真实模型/网络，不是新20解析、模型实效或资源成绩。临时fixture计划的offline-only授权仅供替换传输运行，已随临时根清除；交付20计划始终为空批准引用。

原GY的14工程、78事实8分片/宏观/修订/final受控链及六条真实证据只复用未受影响的既有证明，不跑广套。readiness逐一比较11个owner/网关文件与GY实际冻结源码hash：这次只operations.py因A批准的P1不同，其余10个相同；GY原freeze实物、hash及原成绩不改，不能把旧证明声称为新过滤逻辑已验证。原始controlled-result保持为P1前工程接线历史；新三case证据单列。旧v10作者/源身份不改，新普通run显式v11；真实模型/思考强度要以未来实际成功回执为准，池名不保证异模型。

本轮fixture调试曾有启动导入失败、两次消息角色分类错误和一次混合两种读取投影的断言错误；只修工程脚本，未改应用/旧测试。失败原因与实际mock次数保留在同一小证据中，不算真实模型失败或新20成绩。最后完整组合及读取检查通过；时限按A裁决由36,000改18,000时未重跑此链。

## 资源建议与算式（A已裁决时间）

每股容量情景为主稿120事实K=12、一次小enrich20事实K=2，均比GY最大78事实预留更大主稿空间。常规逻辑 `(2+12+3)+(2+2+3)=24`，加原一次紧凑重选1、已有4+4兜底额外抽取2，再留8次技术恢复，共35次物理。每逻辑最多1恢复，公司累计最多8，恢复与split都扣同一账本。120/20是估算容量，不是删事实/截分片的上限，实际K一直按ceil(facts/10)计算。

有效输出为 `min(max(请求档, profile floor), profile cap)`。当前抽取floor32768、审核floor16384或32768，所有许可cap65536；选章虽请求2500也要预留floor。普通抽取/审核/修订请求60000，源文超过40000字符的抽取请求120000、实际被cap夹到65536；恢复可升至cap。保high/xhigh，不以缩思考凑资源。

原输入软目标35–55K字符，多章合计80K、一次紧凑重选；单个不可再分核心子章仍可到160K，所选layout包上限500K，enrich没有首读80K合计保护。不能把80K误说成所有源包硬上限。按GY实际六稿中较大三稿的序列化事实均长、最大分片/全源比例向上取整，再计完整宏观/修订/final、一次小enrich、八个最大不同逻辑恢复及反馈余量：80K情景10,293,048、160K情景14,475,180保守记账token。全分片重复整大章18,675,520及500K布局压力45,195,520均超现有15M typed上限，只能到限保稿/失败；小enrich20K也是长度情景，原owner不强截源到此长度。

前瞻建议/20计划统一采用：每股15M保守token、35物理、8总恢复/每逻辑1、18,000秒绝对期限、逻辑请求2700秒、已知价部分10元。整组20家300M/700物理/160恢复、180,600秒=`ceil(20/2)*18000+600`，最多2在途，已知价部分200元。公司/组时间是运行上限，不是预计耗时；A依据GY约2522秒的78稿及新增首读/小enrich采用现实冗余，不保证35次都能吃满900秒，不重置截止。

15M是既有UTF8请求字节+256 framing+effective输出的**保守账本上限，不是实际供应商token需求预测**。未知单价总费用unknown；不以缓存、推理分项或503账差宣称节费。原配置执行器当前构造prices={}，10元是有价部分声明，不证明全部供应商发票费用可受控；不能据此承诺总价。

原HTTP同output或checkpoint锁仍串行，不能将同一HTTP根宣传为2在途。建议复用GY已有ThreadPoolExecutor(max_workers=2)调用原TaskService、各公司独立storage/output/checkpoint根，不改锁、不建runner框架。若选同根HTTP串行，20公司窗口上限需另按360,600秒记录，不能沿用双在途组时限声称保证完整。

## 新20真实输入：与fixture分开

[input-readiness.json](input-readiness.json)只读实际固定20原PDF对应的native缓存，调用原 `BusinessProfilePdfArtifactStore.read_artifact` 完整校验schema/content/extractor/parameter/artifact hash，再构造原ReportIdentity、按v11参数调用原index_sections，仅输出页/章节数和hash，不选业务章节、不产出答案。

原真实路径没有“必须先有native缓存”的要求：`OfficialAnnualReportPageSource`使用绑定原PDF，交同一 `ensure_archived_pdf_page_artifact`，缺失时由现有BusinessProfilePdfArtifactExtractor生成；已有缓存则原store完整验证后复用。之后才进入目录选择、所选layout、Evidence/原文绑定、抽取和审核。该代码路径成立不等于每份新PDF已实际解析；本轮最初实查2份已缓存通过native/schema/目录，另18份明确未验证。B1负责获准的一次本地parser补缓存及输入hash；完成后只读重核新输入，不重跑旧受控链，不把layout未测或章节语义未知隐藏。最终数量以机器回执当前值为准。

最终B1 `source/cache-index.json`已交18新/2复用的20份identity/hash有效native，cohort最终SHA256为 `987c9930f8a2412d0d23437d81ed3658513195905328bf793b7acab2df7b339f`。本轮只读重核20/20实际native的schema/content/extractor/parameter/artifact hash与B1冻结文件hash，20/20均有可构造v11目录，缺缓存数0。19份status=parsed，`000301.SZ` status=ocr_required：第1页glyph_decoding/ocr_required、blocks_numeric_candidates=true；其193/194页native可读，低文本页及两条原诊断原样记录，不把该页说成可数值使用。其余低文本页也如实保留。没有重新解析、OCR或处理新20语义，更不证明实际所选layout、来源绑定/LLM选章和质量达标。

B1名单/来源hash变动时只重生成planned并核绑定；曾有一次B1补元数据使cohort文件hash变化、公司及document_version完全未变，机械核验正确拒绝旧hash，随后重新绑定。没有换样、载入新20模型输出或重算质量。

## 发送前剩余事项与本地检查

A已裁决并授权修复上述补读触发P1；代码沿原owner、仅按已保存审核 `WORKPAPER_FOCUSED_REVIEW_POLICY(v19)` 过滤模型priority，不猜问题含义。有core只做一次core合集（至多六），没有core不计划/不发送补读，原保存的补充建议和active gaps仍可见。旧v18/默认仍允许仅补充触发原来的一次补读。该新取舍仅本地工程验证，没有改变或证明模型语义实效，也未改提示、模型、网关、共享配置或生产。

三项直接用例复用同一旧6.GR fixture，经原configured TaskService，仅替换外部传输：v19仅supplementary在源审后0次补读发送、理由no_core_source_requests且保存建议/gaps不变；v19含一个可选和两个core时只将两个core合为一次enrich，沿同一预算/原截止、增量自身审核与final，新core建议保留不递归；旧v18默认即使只有supplementary仍执行原一次enrich。每项同时核原query/export及研究合并投影fresh一致，证据为本目录 `core-follow-up-<case>.json`，不能当真实质量分或新20答案。计划run_id纳入新operations源码hash短标识，全部20typed/plan hash及readiness更新，仍planned且批准引用空；没有新增计划/响应字段。

保险覆盖不足保留B1原限制，待最终具体scope授权；A已报告20份/60核心参考完成，独立参考不得进入模型输入，最终来源/执行hash及具体模型/预算/联网授权仍由A冻结。真实输入身份/目录已核20份，所选layout/LLM实效尚未验证，不能以typed20或旧fixture替代。

同版20不热修；同核心技术根因连续两家公司失败停未派，在途保持原限；认证/外传/不可隔离污染封发送。合法open-findings、普通缺项不是技术失败。必要门槛已不可达则止损，失败/未派不剔固定分母。超限保稿，不截事实、开窗或新增公司。

可复现命令均先source `scripts/quote_dev_env.sh`，Python为 `/home/python/miniconda3/envs/Quote/bin/python -B`：运行本目录 `prepare_plans.py`只重建engineering的预算/readiness/20planned；`verify_inputs.py`只重核真实缓存/schema/目录并写一份输入证据，不触发未缓存PDF解析；`controlled_verify.py`只处理旧fixture、替换外部传输，已通过不要求重复执行。静态核AST/JSON、20typed往返、空批准引用/原run标志、名单/版本/计划hash及预算合计；不跑宽套，不把这些计作语义通过。

本次P1的实际直接命令为同一Python分别执行 `controlled_verify.py --case v19_supplementary`、`--case v19_core`、`--case v18_supplementary`。这是3个定向完整入口用例，不重跑GY14或广套；资源仍18,000/180,600及15M/35/8/每逻辑1，未因修复追加真实调用/恢复/窗口。

A末审OpenSpec strict已通过（B2未重复运行）。Ruff本卡多余 `Counter` import已移除，三helper的定向 `--select F401` 通过，helper元数据hash已重建；`operations.py`现稿与HEAD基线同有两项F401：第268行ReportIdentity、第734行prepare_review_recovery，均为既有未使用导入，本P1没有新增，不修既有代码。额外全规则helper检查列71项风格/测试脚本建议，未冒称全规则lint干净；这些不导致本次核心结果错误，按有限review后置，不自动格式化或开新修复范围。

## 清理与保护

开始时未发现本人6.GY根遗留；未知并行 `company-profile-6gz-a-*` 未触碰。本人四个fixture根均为本轮mktemp的 `QuoteBak/company-profile-6gz-engineering-*`，临时库、PDF fixture、缓存、重复导出和日志在证据保留后清；NFS中子进程退出前打开的日志曾导致finally只能部分清理，退出后核/proc无占用，再按四个确切路径清除，手动收尾量6,341,139字节，其余finally已清体积不重复计。只保一份约9KB受控摘要、预算、真实输入hash和必要20planned，无整库/PDF/原文副本。

P1新增三个直接用例的确切临时根 `_cdxp9kb`、`02nv15x2`、`mqdz94hh`（均在 `QuoteBak/company-profile-6gz-engineering-` 前缀下）退出后已核/proc无打开fd并清除，额外手动收尾4,825,743字节，finally已清部分不重复计。三份小摘要保留，其输入都能由旧内联fixture重建；没有整库/PDF/日志副本留在交付目录。

保护master既有脏改动及并行A/B1全部内容；除A明确授权的干净operations.py窄P1外，编辑/生成物只在本engineering目录。共享配置、主119/601、旧分/旧结果0写，原GY冻结实物不改。修复前HEAD干净，修复后source差异只有本卡过滤core和返回原因，未叠加其他功能。有限review只检查本P1与直接回归，P1已修、3直接用例与20输入机械核验通过，无剩余阻塞发现；保险scope/具体发送授权及未测所选layout/模型效果继续分列，不扩scope。未commit/push。B2活跃准备时间只能估算，未作为业务运行或质量成绩。

可提交paths（本轮仅列出，不暂存）：`research/company_profile/operations.py` 和当前 `workpaper-v19-prospective20-20261207/engineering/`。前者6行新增/1行替换，后者包含原工程准备、20planned及本P1直接证据；不包含A/B1来源或参考、dirty核心/配置、GY旧freeze或临时根。注意 `.gitignore:206`忽略整个openspec，后续若经授权提交工程材料需显式只force-add该精确目录，不能顺带加入整个change/openspec。
