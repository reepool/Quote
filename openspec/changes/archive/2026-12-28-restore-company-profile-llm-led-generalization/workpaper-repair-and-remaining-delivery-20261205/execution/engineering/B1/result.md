# 6.GV B1：国网持股表格转录定位交接

最新结论（A本轮裁决已执行）：**已完成显式section guide v10的源阅读局限/不确定性处理策略**，继承v9核心供源，仅替换packet.model_text的真实性说明，并用原有转录版本字段识别；16项定向验证通过。没有实施列结构恢复，不宣称国网错误或模型漏检已经修好。原页40位于直接栏、间接栏为空；空格布局混排存在显示歧义，工作底稿切片未二次删列。共享PDF引擎改造按A裁决后置，国网原UseReview的source_only及原成绩保持。当前实现可供A/B2做最窄v10注册及冻结，不需新权限或付费调用。

## v10实施与A/B2接点

- 新常量：`workpaper_llm.TABLE_COLUMN_UNCERTAINTY_SECTION_GUIDE_VERSION = "company_profile_section_guide.2026-12-05.table-column-uncertainty.v10"`。在run_workpaper中继承v9的core-source-pairing选章指令/问题指引、释义和标题索引行为；factory默认、v9/preprocessing v9及旧任务合同不改。
- 只有显式v10，`build_section_packet(table_column_uncertainty=True)`才在原packet和reading_scope的transcription_version追加`.table-column-uncertainty.v10`，不新增JSON字段。Evidence、quote字节、span位置、table_context、limitations及所选范围不变。抽取原源接续按其original_processing_identity决定是否启用，不把旧源重包成v10。
- `SectionPacket.model_text()`根据reading_scope中的版本识别新frame，替换原无条件“正常页以等宽文本保留表格布局”。如实说明空格布局不保证单元格边界/列归属，关系或量值列无法从所绑原文/表头/上下文确认时保留有据原文和unclear及局部限制，不按字符位置或空白猜、不自动改数或关系、不否定无关内容。初核/修订/终核原owner自动使用同一model_text，无需改workpaper_review.py。
- 磁盘packet重载后，以及原review owner仅用report/reading_scope/evidence重建packet（顶层transcription_version采用旧默认）时，仍保留同一v10 frame。旧packet字段形状/默认、v9 frame和旧计划hash保持。
- **A/B2最窄注册已只读确认**：`task_entry.py:supported_task_section_guides()`局部导入上述新常量，并追加到返回tuple末尾，原v6—v9顺序未变。20:19本地网络拒绝钩子下，原v2 TaskPlan带该显式值验证成功，0模型/业务任务。13家模板应显式选v10，两旧接续仍v9；B1未写task_entry.py，不将计划接纳检查冒称实际HTTP运行或语义效果。

## 原文及实际执行依据

- 唯一正式PDF：`/home/python/Quote/data/filings/announcements/blobs/9a/9a137ab5089b9f936451c96cc81d12b1f266030f969aadc5b1e2046a32bd4091.pdf`。SHA-256同文件名；由GU `source/assets.json`定位，仅读物理207页，没有下载/新OCR。
- 图像：`openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/execution/audits/images/600131-p207.png`。表头“持股比例(%)”下分直接/间接，40在直接右侧，间接为空；不把空栏当0。
- 交付：同包`execution/delivery/records/bp-work-cd554105366cb69a041d3aa4.json`，F-REV-002及source-0016/0017。0016物理207，start=225/end=1796；0017物理208，start=0/end=1713。
- 原runtime仅在`execution/original-execution.tar.gz`内用tarfile只读加载`output/company_profile_common_core.v1/checkpoints/bp-work-cd554105366cb69a041d3aa4.json`，未解包出完整运行根。其`workpaper_packet`两份Evidence与交付完全相同，重新调用当前`extract_selected_layout(..., preserve_note_markers=True)`的207页切片也逐字相同。0016 quote SHA-256=`09d01998b3f933f85aae82ddab32cd78d2758f528115568821189657f813509b`；0017=`c259fd9c9523f5b953c2c10564731a590a56c5734e4a881f8358c53c80abe45e`。
- 当前原转录身份=`shared-pdf-pypdf-layout.structured-notes.v1`；207页没有layout_limitation。`source-0017`是财务信息续页，不提供新的持股列归属，不能借它补造直接/间接关系。

## 真实root cause及责任边界

首稿原文为“直接持股40%”。初核指出间接栏后，修订写为“间接持股40%”，终核明确接受该错误关系。错误链及全部原response hash保留于verification.json；不是首读没有读到40，也不是B1把间接自动改回直接。源审模型作出了错误列解释并漏检，但在输入结构不可靠之前不能把原因只归为模型能力。

实际原行中，“直接”“间接”“40”的Python字符下标分别为61/73/66；按中文双宽显示为64/78/77。字符坐标和显示坐标给出相反的最近列，证实仅靠空格不能可靠表达列归属；该宽度演示仅用于诊断，未进入生产匹配器。

因本轮0新模型，已证明的是输入结构缺失/显示歧义和原审核确实误判；尚不能证明双宽显示是原模型误判的唯一因果解释，也不能证明补上结构后模型必会纠正。该限制不能用单纯增加提示掩盖。

同一本PDF用已安装pypdf的现有operator诊断核出：直接表头x=360.000–380.890；间接表头x=413.759–434.649；40字形x=381.000–391.384、y=414.77，表头y=444.65。字形位置与原图一致。诊断只读取已存在的PDF操作，没有引入新的生产PDF解析器；完整临时operator dump已将必要坐标摘入verification.json后清理。

共享`research/document_processing/pdf/core.py:469`调用pypdf layout并在`:488`只交NativePage.text和页宽高，未交表格单元格/空格的结构关系。`workpaper_sections.py:350`直接复用该结果，`:303`切片、`:309`存原span，无重排；`model_text():97`又称正常页保留表格布局。这是“文字/数值在，但格线、空格所属单元及可靠列对应不在”的转录保真缺口，不是可在底稿层按下标局部补一个答案的问题。

后置结构恢复的确切owner是`PypdfNativeAdapter.extract`的selected-layout分支（core.py:469/488）；若以后确有需要，可由共享owner版本化提供原生列/坐标及空单元格关系，再沿现有画像供源消费。**A已裁决本卡不进入该方向**，当前不做共享PDF引擎修改、大范围重解析或结构恢复。这不阻塞本轮v10真实性说明交付。

## 本轮确切修改与验证

仓库确切写集3个：`research/company_profile/workpaper_llm.py`、`research/company_profile/workpaper_sections.py`、`tests/unit/test_research/test_company_profile_6gv_table_context.py`。其余仅本任务临时根内的说明/验证脚本/回执；新策略显式v10，旧默认与哈希继续保持。

命令（cwd=`/home/python/Quote`）：

```bash
source scripts/quote_dev_env.sh
export QUOTE_DEV_LOG_DIR=/home/python/Quote/data/QuoteBak/company-profile-6gv-b1-20261205/logs
/home/python/miniconda3/envs/Quote/bin/python -B data/QuoteBak/company-profile-6gv-b1-20261205/verify.py --v10
/home/python/miniconda3/envs/Quote/bin/python -B -m ruff check --no-cache --select F tests/unit/test_research/test_company_profile_6gv_table_context.py
git diff --check -- research/company_profile/workpaper_llm.py research/company_profile/workpaper_sections.py tests/unit/test_research/test_company_profile_6gv_table_context.py
```

最新`verification-v10.json`/`junit-v10.xml`：16 passed/0 skipped，13.44秒，wrapper13.986秒。含原6项诊断/供源正反例、3种packet转录形状的仅版本/frame差异与磁盘/复核重建、v9/v10×终核接受/拒绝4条stage-bound v24/v18真实provider/gateway（仅替换传输）五请求链，以及3项旧默认/v1/v2计划hash兼容。真实wire的selection仍为v9问题集，抽取/初核/修订/自身终核各收到同一源包，v10新frame和v9旧frame严格分开，未通过自己的终核的候选不采纳。全部是离线受控回应，0模型；不证明LLM懂得直接持股或局部unclear语义改善。复用前半轮原PDF诊断，不再重解析。测试独立于旧runtime/本地正式PDF。此前9项初次诊断回执仍在verification.json/junit.xml，不与最新16重复加总。

专用测试及sections的Ruff F、scoped diff检查通过。对三个写集做完整Ruff F发现workpaper_llm.py原有`WORKPAPER_CONTEXT_REVIEW_POLICY`未使用导入；基线HEAD也有同项，不是本次引入，未顺手删除（可有外部导入依赖），如实列为既有非阻塞项。新改动无新增F问题。

GU41及永久fixture11采用同包`execution/engineering/result.md`与`fixture-verification.json`既有有效回执，不全量重跑。B2此时并行修改review/task_entry/runtime等文件，因此41/11仅说明其GU冻结快照，不冒称覆盖B2本轮新代码；B2当前接续由B2另交回执。B1的9项结果只对本次实际测试和边界负责。

## 原件保护、偏差、Review与清理

- 开始Git为master...origin/master，无暂存；最初授权两业务文件干净，专用测试为B1本人前半轮新增，core_evidence_selection.py/core_skeleton.py及其他既有dirty全部保护。前半轮9文件不变，v10阶段7个原件/dirty保护hash继续完全相同；两个业务文件只含上述v10变动，代码与测试hash见verification-v10.json。并行A/B2的新变动留存，B1未写workpaper_review.py/task_entry.py/runtime.py/operations.py/reads.py、配置、主库、服务或OpenSpec。未暂存、未提交、未推送。
- 本轮真实模型/新业务任务/业务联网请求为0，新增模型费用0。最初按skill调用OpenSpec CLI时，其**自动遥测**尝试访问edge.openspec.dev并DNS失败；因此不能把全会话说成零网络尝试。随后显式`OPENSPEC_TELEMETRY=0 DO_NOT_TRACK=1`关闭，获取指令成功。后续验证审计钩子拒绝socket调用，记录0网络尝试，0模型。
- 两个本地诊断启动偏差保留：pypdf顶层debug字体序列化TypeError（未运行测试），改用其已有operator debug入口；第二次pytest因禁cacheprovider但仓库strict-config有cache_dir而0测试启动，恢复cacheprovider并将cache_dir定向本根。未改业务代码/断言/历史记录，最终9项通过。
- Review：没有本轮实现引入的阻塞性缺陷。旧分支字节不变；新frame只按已有reading_scope版本启用，原来源/hash及自身终核约束保留。PDF列结构恢复明确未做；本轮只修源阅读真实性及保留不确定性的策略，不把提示称作结构恢复或模型效果证明，没有词表/别名/最近列/宽度规则或强收unclear。
- 前半轮开始本根不存在，已清可重建输出299410文件字节；v10阶段开始只有必要交接证据，未清A/B2或未知根。本轮无测试数据库；必要坐标/hash及新旧验证回执保留后，只清本人v10测试packet/paper、pytest/cache/logs（精确字节见result.json）。原件未复制/未删除。
- 因用户禁止B1写OpenSpec，报告及回执一套保留在本根供A接收持久化；**A尚未归入其权威持久交接前不得清本根**。测试已在仓库中保留可移植最小原行。B1不声称自己完成了OpenSpec持久归档。A接收后可删除本根；不删除原PDF/native缓存、旧失败与GU权威包。

下一动作：A/B2注册已就位，可冻结13家显式v10模板；两个旧保存响应接续保持v9。B1源策略写集已有限完成。国网继续既有source_only；结构恢复后置，0新真实复验；不以16个测试宣称公司质量或95%/99%提高。
