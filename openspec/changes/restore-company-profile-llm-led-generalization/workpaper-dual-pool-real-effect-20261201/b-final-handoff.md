# 6.GL B 最终只读交付：首次与R1分列，主研究0写

最新收尾：A两独审及主A均已确认不再依赖临时根；依[b-cleanup-readiness.json](b-cleanup-readiness.json)的原件/alias、增量复现、主555/dirty、终态锁及lsof证明，两个明确B根已清，共1153文件72496727逻辑字节（分配74907648字节）。最终以[b-final-close.json](b-final-close.json)及[b-final-close.md](b-final-close.md)为准。源码只留34012字节HEAD＋四owner patch＋两dirty patch/hash和safe配置，不再保重复dirty .py；人读稿已加入A最新R1金融限制及87/90=96.67%最终裁决。以下资源和旧收尾安排保留其过程上下文，根保留计划已被本段正式清理回执接续。

已按A两次明确终态确认完成首次/R1原件封存、原reader三读、资源汇总和一次权威人读稿。唯一人读文件为[b-profiles.md](b-profiles.md)，最终只保六份最新稿：深赛格/华侨城采用首次，华泰/国海/隧道/电影采用R1；原render_workpaper及原分级delivery保留全部实际正文、指标、限用、审核意见，重复来源全文改成页码索引和canonical链接。677938→274111字节，旧九稿版本没有另存。首次失败、原首分及R1差异由短表和canonical原件承载，国海incomplete明确不能晋升，superseded壳不重复。原模型/引用/gap/API没有按人工意见改写，首次、R1及历史质量分不拼接。

## 实际结果与累计资源

| 公司 | 首次自动链 | R1实际最新源审 | 首次＋R1物理 | 保守tokens | 累计恢复 |
| --- | --- | --- | --- | --- | --- |
| 华泰601688 | 无稿失败；核心0/3、准确率不可评 | completed_with_open_findings | 5 | 451707 | 1 |
| 国海000750 | completed；C3原不足保持 | incomplete；累计10物理到限 | 10 | 653531 | 2 |
| 深赛格000058 | completed_with_open_findings | 未重跑 | 5 | 162681 | 0 |
| 隧道600820 | completed_with_open_findings；C3原不足保持 | completed | 8 | 345175 | 0 |
| 电影600977 | 有首稿、源审失败 | completed_with_open_findings | 7 | 425201 | 1 |
| 华侨城000069 | completed | 未重跑 | 5 | 190323 | 0 |

首次：26物理、1353009保守tokens、2恢复、1554.939业务秒；R1增量：14物理、875609tokens、2恢复、902.977业务秒。整卡累计40物理、2228618tokens、4恢复＝1527010供应商已知total＋701608未知预留，费用unknown。35次已知usage/5次未知。逐公司均在原10物理/1M/3恢复内，原公司绝对截止00:43:42.554538及组界限没有重置；时间两轮分列，不把等待或开发时间算成模型用时。R1 ledger只含新增尝试，恢复按prior+delta减prior计算，继承账未重复累计。

R1三条实际源审完成，国海incomplete未晋升；首组4/6完成保持原值。公司质量及局部引用限制由A独审裁决，completed/三读一致不等于99%/95%通过或新首发达标。

电影真实最新记录为bp-work-4312250faf8a956e0e15fe9b，origin=llm_generated、q=completed_with_open_findings、calls3；原result.execution_root_key仍指复制祖先deadline_exceeded，两者明确分列，不让旧诊断覆盖新源审，也不修公共函数。其generation仍原v6，R1只复核/修订/终核；初稿RM-N2欠p139续引仍留历史限制。

## 真实模型归属

完整逐stage/profile/source/model/reasoning及全部尝试见[b-resource-summary.json](b-resource-summary.json)和[b-r1-resource-summary.json](b-r1-resource-summary.json)，原wire一套保留。末端R1 summary已按A要求404694→83413字节：重复generation/scope/reading/calls改成安全计数、版本、实际成员/model/purpose及canonical/hash指针，预算、失败、局部限制和三读计数保持。首轮summary被已冻R1 plan按hash绑定，保持原字节；没有保留一套未精简R1 summary。简述实际新R1：

- 华泰：Scorpio DeepSeek选章/抽取（抽取响应model含deepseek-v4.1-flash-1017），Grok初审；未因恢复分配变更声称供应商空响应已修。
- 国海：ZAI选章、Scorpio DeepSeek抽取、官方DeepSeek源审；后续修订发送未完成，不虚标Grok或自身终核成功。
- 隧道：官方DeepSeek选章/抽取，Grok源审。
- 电影：复用首稿Scorpio选章/ZAI抽取身份；本次Grok初审→官方DeepSeek修订→Grok终核。首轮Scorpio DeepSeek的reasoning-only/length故障及未知预留保持原账。

池名不代表模型能力，Flash审核不写成Grok；报告model别名与配置候选名均保真实归属。原初发reasoning-only不完整两次、length无正文一次按协议观测单列，不称画像Schema错误。

## 三读、人读和交付限制

首次5份非空稿query/export/fresh及annual detail/batch/export/fresh一致，华泰无稿不以空列表判成功。R1四份均非空、同样两组三读一致；国海有可读限用稿不等于自动复核完成。人读稿逐层注明真实状态，原文、metrics、模型及来源由原renderer产生，仅组合标题/引用锚点适配。

A已核四处局部限制在人读前言单列：深赛格成本gap过宽；O-N01所绑p11/p20对子句不闭合；国海80%的2024比较基期未独立明确；电影RM-N2欠p139续引。没有程序改写模型结果、计算字段或原API。主99公司555文件前后hash与路径集保持；实际六现API direct/no-proxy全200以[a-current-api-verification.json](a-current-api-verification.json)为准，只证明旧主库可读，首次LAN超时也未抹去。本卡GL/R1未发布，不覆盖GI/不造新身份、不重启服务。

## 唯一必要证据与源码复现

首次[b-original-run-seal.json](b-original-run-seal.json)及b-run-evidence/、R1[b-r1-original-run-seal.json](b-r1-original-run-seal.json)及b-r1-run-evidence/均保留原writer/checkpoint/wire/失败/账本的必要字节和hash。首次持久原件116文件11674638字节，R1新增69文件8803449字节；相同movie seed/其他相同字节引用首次路径，不再复制。完整临时export/API重复投影/派生Markdown不另包归档，只留hash；两次导出验证后已清9678499字节，临时日志已关闭清理。

源码复现只存b-source-repro/（684947字节）：HEAD79b46bef547c82db9f1fcfac8372f54bef317a4f、四owner增量patch、两dirty依赖原冻结快照/patch/hash及safe route配置/指纹。没有永久13MB应用包，没有.env/API key/token/headers/数据库/PDF/cache。两dirty依赖明确是任务前用户改动，不能混入本轮产品Git；未改共享原文件。冻结环境/网关/配置不刷新，B没有commit/push或其他Git写操作。

后处理本地渲染遇到workpaper_hash导入路径错误，只改新b-render-profiles.py后复验成功；产品owner、冻结operator/plan/integrity、首次seal均没改。有限Review/实际seal复验未发现新增阻塞；模型局部错缺及旧祖先诊断按A裁决限用，不扩第四类产品修复或再次调用。A三新测试整合62passed/43.21秒/7warnings及strict通过按其回执复用，B没有再广测。

## 保留与清理时点

首次根company-profile-6gl-b-sz_3hz4l、R1根company-profile-6gl-r1-b-w2uk4pf_均暂留，未删库、快照或凭据。待A独审完成、确认上述必要证据和最小源码可复现后再按明确授权清理两本人根，并核活跃句柄/实清字节。源PDF/cache、主研究、既有dirty和a-independent-*等A写集均未触碰。本交付没有新模型/网络/API/DB调用或主库写入。
