# 6.HC首发未通过：本地报告ID误绑定，未进入供应商调用

用户批准后，2026-12-08北京时间04:21:25启动固定20有限托管；首批皇马603181、泰凯英920020在本地选章发送检查处失败，04:22:22整组按原停止条件结束。**2入口失败、18未派、0画像；本次正式首发未通过，模型语义质量未测到。** 没有热修冻结版本、重启、换样、追加窗口或新公司。

## 已查清的根因及责任

这是本卡执行适配的程序错误，不是LLM能力或公共网关问题：

| 对象 | 皇马603181 | 泰凯英920020 |
| --- | --- | --- |
| 适配器错误预期report_id | `1225136186`公告编号 | `1225108347`公告编号 |
| 原业务入口实际report_id | `asset_7f945179da482a61765875cc318ddcac` | `asset_27bac67dafb588fe820e29bb2c42db38` |

注册原源后，原业务owner以source_asset_id构造ReportIdentity；薄适配却根据尚未注册的raw asset缺省回退到source_announcement_id，混用了两个ID命名空间。其余股票、PDF版本、报告期、公布时间和文档类型完全相同。因此首股合法的选章请求被全等检查误拒，第二股命中已封发送marker而停，没有发生外传越界。

我负责这次入口组合预检不足：旧fixture证明了原TaskService，边界单测又人为提供匹配的expected report，两者都没有把新leaf的身份构造与实际源登记串起来。此前“工程就绪”证据没有覆盖这一真实接线。责任在本卡画像执行适配及A的预检验收，不应再让LLM网关团队调模型/超时或为单公司增加语义规则。精确零网络复现见[字段差异及调用边界](execution/diagnosis/report-identity.json)，独立检查见[boundary-review](execution/diagnosis/boundary-review.json)。

后置包装另有一个真实可见性问题：原owner已保存incomplete及PermissionError，但leaf在无画像时仍调用单股画像/导出，二次异常使host只报exit1而缺business-terminal。原结果与账仍在，不造补原business终态；该分支也已前瞻修正，未改原始运行。

## 真实调用、资源与验收口径

- 两叶同进程DNS/TLS预检成功；这是联网握手，不是带报告正文的模型调用。
- **实际供应商HTTP/LLM传输0，响应0，推理/抽取/复核0；已交付断言0，准确率不可评估，不是“模型准确率0%”。** 已核guard异常发生在原_TaskReceiptTransport.send及delegate之前，两个执行目录没有任何HTTP请求回执；这不是只凭“没有回执”推断零发送。
- 公共预算先reserve再进入guard，因此原账仍记录2笔failed_or_cancelled：146624＋131277＝277901保守预留，usage/cost unknown，reported usage0。**它们不是供应商实测消耗，也不计为2次已发送模型请求；不擅自清零/退款式释放或转成新调用额度。** 供应商账户/发票未独立查询，费用不捏造人民币值。
- 2个公司入口已用、18未派仍留固定20/60分母，未交付核心记0/60；即使余18全完成，核心理论上限54/60＝90%低于95%，足以止损。18未派不是18次模型错误，也不能删除它们制造通过。
- 组业务墙钟约57.148秒，不是超时或长进程再次被杀；两叶exit1，组派发进程正常收尾，三units均inactive/not-found/MainPID0。实际停止原因是本地report scope检查，不能将组通用`authentication_scope_or_contamination`标签误报为供应商认证失败。

完整原owner/队列状态、账本与实际not-found读取见[资源/停止证据](execution/resources.json)；全20只读query/annual均没有画像，主API与原119家公司/601文件不变，不能以状态交付冒称20画像已交。

## 已完成的最小前瞻修复与复验

只修改工作区的本卡engineering/hosted_run.py，不改执行过的sealed302文件、共享业务代码或配置：

1. 预期ReportIdentity显式绑定已批准source.asset_id，仍逐字段精确检查，不从请求载荷学习任意ID、不放宽hash/股票/报告期/外传域名。
2. 原owner无稿时先保留原失败摘要和not_found，跳过不存在画像的导出，不把缺失当成功的读取一致性。

实际两股源checkpoint正例、用公告号冒充反例、20资产身份/空ID拒绝及无稿失败路径3组直接检查通过；12个原有限派发/外传边界case通过，Ruff及OpenSpec strict通过，独立有限Review无阻塞。新专用检查从本次权威归档读取精确fixture，可在清运行副本后复验，不需要模型、网络或重建整库；没有重跑完整模型链或把离线放行称为新真实成功。原准备seal/manifest/计划是本次失败版本的历史证据，未为新20重新封存或创建可发送身份。

必要原件[368文件一套归档](execution/original-evidence-index.json)逐hash验证，包含原冻结版本/批准/计划/两checkpoint/原owner及host/账本，不含DB/PDF/凭据，无虚构wire。清理前核主601/shared13/GZ/HB/既有改动保持，三units已结束；归档后清本卡本人运行根、失败库/日志和封存副本，不删正式来源或历史证据，见[收尾](execution/closeout.json)。

本卡到此结束，不借未用额度重启，不自动再跑18、加2凑新20、开确认组或100/主库/生产。下一步如继续，应针对这次真实ID归一化入口缺口制定有界的集成验证和明确授权，而不是重做全部来源、重抽已读公司、再靠更多离线case或换样本宣称进展。
