# 6.GJ R1 B最终机械交付

唯一R1已终态，不再发送或追加窗口。S完成新的源核/必要修订/自身终核；H/G/T/M因并行共享`utils/llm/client.py`发生hash漂移，原guard停止后续阶段，不能采用未终核候选。原3源码、R1plan/scope/helper/tests仍匹配冻结。环境并行漂移与模型理解/业务错误分开，不将四条未完成链说成四家LLM内容失败；S实际改进由A核原文裁决。

**资源口径须分开：** R1有20个已准入记账physical attempt，其中16个有供应商usage；另4个在本地`Guarded.state.admit_send`因冻结hash漂移抛`AssertionError`，未到`delegate.send`，不是4个供应商超时或LLM失败。四份末次wire耗时约0.1—2.1秒、无response，budget状态`failed_or_cancelled`。原账本保留4个attempt及478280保守未知预留；usage不能假0，费用unknown，不退回额度。R1已知供应商total720835＋未知预留478280＝1199115账本，0恢复，1024.071业务秒。首次＋R1合计44记账attempt，供应商有效usage为978139＋720835＝1698974，保守总账2177254；另有40份HTTP200响应，不能将44都称供应商发送。逐股累计H8/G8/S8/T9/M8，OCT新0，均未超原上限。统一原截止15:54:58保持，实际wire完成文件均早于截止；精确发送起始wall时间未另存，不从mtime冒充精确发送时间。原budget/wire/资源统计全部不覆盖，仅此交付说明与小回执澄清口径。

3源码有限Review无剩余P0—P3实现阻塞，diff检查通过；v9通用编号层级及v6经济对价优先已交，旧v5/v8、v24/v18/严格源及自身final保持。12direct＋12legacy沿`b-r1-readiness.json`精确回执，不在运行后补跑或把工程结果当新准确率。未知引用、无final和旧源形态兼容均沿原有效证据。A已读差异的非阻塞写法不再扩修；并行client文件未由B修改、还原、暂存或重绑。

`b-r1-resource-summary.json`（约63KB）保小record/阶段/wire索引、各股first＋R1累计账及截止证据；5个新canonical、2份必要S父链临时三读一致，临时23文件6728035字节已清。没有复制99家库、没有实际API或主库发布。`b-r1-original-run-seal.json`保护80文件4572016字节，sha567fe7926ebb361a007b1359327ceeadffbb6c941c6141df6410bccb79cce22a；原first134、历史546及主99/555逐字节保持。最新精确source/receipt/hash及错误分类见`b-r1-final-check.json`。

首次派生summary已按A授权将12个readings重复视图压成计数/work IDs，990803→72513字节，释放918290字节；path/hash/report/base/latest、资源及原状态不改，没有巨型旧副本。原firstseal内的b-postrun源码及阶段原件不动，hash变更说明在`b-derived-summary-reduction.json`。首次snapshot/旧交接保其当时hash，当前derived hash以该回执为准。

首次运行根已清7文件7348224字节，B R1测试根已清45文件5195261字节。当前R1实际根`/home/python/Quote/data/QuoteBak/company-profile-6gj-r1-run-NbbTmSlD`仍完整保留，等A新audit绑定publiccanonical及明确清理指令，B不会先删。官方PDF/有效cache、并行dirty及共享client变更保护。B主库写0、模型发送0、重启0、Git0；后续只由A做语义结论、交付取舍、规范和隔离Git，不再提出新恢复方案或新平台。
