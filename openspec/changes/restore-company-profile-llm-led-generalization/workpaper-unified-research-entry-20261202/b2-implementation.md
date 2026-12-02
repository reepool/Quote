# 6.GM B2：离线源审修复已冻结，待 A 独审 / B3 finalize

## 最新冻结：A 末端授权的一次 final 绑定窄修

本段取代下文首版静态冻结，发生在真实 freeze 前、0 模型发送。v8 改为 `candidate.evidence_ids ⊆ check.evidence_ids`；所有 check 引用仍须在同包已知源中。允许覆盖全部自身引文后多带已知上下文，不自动替候选补引文。缺少自身引文只将对应候选标为现有 `verification_failed`，其他取得自己完整 final 的候选正常采纳；未知源、整体遗漏或重复 targets 仍按原严格合同拒绝。有限 Review 无剩余本次阻塞。

最新 workpaper_review.py SHA256：`c9d03e99fba41e30f538b453eaef6ceff9c159b2bf9bb8e801b0f3501e664c9b`。
最新 test_company_profile_6gm_source_review.py SHA256：`304adf47f2c735b06fb841bdcef11b0332e3f91ebe498993bb27dde168b27b01`。
workpaper_llm.py / workpaper_sections.py 与下文首版哈希保持；v8 常量不变。

只增加 extra_known 正例和 missing_own 反例，原 unbound_final 改为验证局部限用及独立 MC-N1 仍完整采纳。以下定向复验 `5 passed, 20 deselected` / 12.67 秒，另两文件 AST 通过，没有宽测。详 final-binding-Fdbvs9/result.log 及 result.xml。

```bash
source scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/test_research/test_company_profile_6gm_source_review.py -q -k saved_movie_review_and_citation_repair_own_final --basetemp=data/QuoteBak/b2-6gm-source-review-ixTvL5/final-binding-Fdbvs9/pytest -o cache_dir=data/QuoteBak/b2-6gm-source-review-ixTvL5/final-binding-Fdbvs9/cache --junitxml=data/QuoteBak/b2-6gm-source-review-ixTvL5/final-binding-Fdbvs9/result.xml
```

本次仅改 review owner 和现有测试。普通流程、gap、旧 wire 等有效证明复用，未重跑报告或模型；0 Git、主库、服务、agent/网络操作。定向测试生成物和缓存收尾清除，仅保日志/XML待 A 纳权威证据后清理。

基线采用用户给定 HEAD `9d14cd38`；本轮 0 Git、网络、真实模型、agent、主库和服务操作。只改三个 owner 和新增一个测试文件，未改 B1 task_entry/http_tasks/runbook、utils/config 或并行 dirty。未改旧作者 hash、保存对象或历史成绩。活跃开发时间约 20 分钟（估算，不计 A/B3 等待）；真实语义效果未评估。

## 首版冻结身份（当前 review / 测试哈希见顶部）

显式常量 `EVIDENCE_REVIEW_SECTION_GUIDE_VERSION = "company_profile_section_guide.2026-12-02.evidence-review.v8"`。默认仍旧 guide；v24/v18 与 wire schema 不变。

| 文件 | SHA256 |
|---|---|
| research/company_profile/workpaper_llm.py | ab20d4385c96924937b81d13dc7ada3864c0f6ccff61614955fbaf2faabf4525 |
| research/company_profile/workpaper_review.py | 24b21a33be66434dc32ffefcbfe1e43dcc576cb0378abc71f7b70cb9f3964cfb |
| research/company_profile/workpaper_sections.py | 8a121bcd98bf04b7efd1f17e321d9e05e33aa1b1071ce8b69aeab9af354a03fe |
| tests/unit/test_research/test_company_profile_6gm_source_review.py | b3b5ba0d3f44a78192fe2bf34a270a2fa29fafa876cb06f7dea327980650688a |

## 已确认原因与最小变化

- H：原真实导航没有 p6 独立“释义”，选中包也没有该定义；F11 的 fact/metric 是 group，但本报告定义公司/母公司为发行人。v8 仅让独立释义成为候选，实际定义由模型理解；不由程序推断公司口径。不强制选全文。新包 seed 重建使用 generation 的原 guide；旧 extraction 续跑仍用原 source identity 的索引。
- M：原 Grok 输入包含 p139/source-0015，RM-N2 却只绑定 p138/source-0014。v8 要求先逐子句检查自身绑定证据，再看同包其他源；补引或收窄仍走原 finding → 一次修订 → 自身 final。v8 accepted final 必须精确覆盖候选自己的证据，不能用已知但无关的源作伪 final。
- G：信用利息 / 研究佣金所在 p250/251 未选。保留 compact 收入 / 角色附注优先通用指引，无公司、行业或固定页规则；未做新真实召回宣称。
- S/T：原真实 review payload 的全局和逐要素 limitations 都是空，而源作者稿有成本/PPP 缺项说明。旧模型未收到它们，不能声称漏检。v8 仅携带未混入审核的首读作者说明；current-draft recheck、既有 use_review/quality_review 或 recovery 中 prior review 继续清空。模型同次判断冲突，完整原句精确包含只绑定待暂停说明，程序不判语义；只暂停精确句，不动其他说明，不生成经济事实或 limitations 修订目标。

## 直接验证与命令

每条 shell 均先 `source scripts/quote_dev_env.sh`；解释器为 `/home/python/miniconda3/envs/Quote/bin/python`。以下共有 23 个新用例 + 14 个旧兼容用例取得通过证据，采用分批复验，没有再广测或重跑全部报告。

```bash
source scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/test_research/test_company_profile_6gm_source_review.py -q --basetemp=data/QuoteBak/b2-6gm-source-review-ixTvL5/pytest -o cache_dir=data/QuoteBak/b2-6gm-source-review-ixTvL5/pytest-cache --junitxml=data/QuoteBak/b2-6gm-source-review-ixTvL5/pytest.xml
```

首轮 `19 passed, 3 failed` / 121.07 秒：3 个失败仅为测试把含 ReportIdentity/类型的调用参数整体 JSON 序列化，现已改为核实际 payload。原失败日志和 XML 保留，不抹去。

```bash
/home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/test_research/test_company_profile_6gm_source_review.py -q -k 'prior_review_notes or replaces_stage_guides or citation_repair' --basetemp=data/QuoteBak/b2-6gm-source-review-ixTvL5/recheck-pytest -o cache_dir=data/QuoteBak/b2-6gm-source-review-ixTvL5/recheck-cache --junitxml=data/QuoteBak/b2-6gm-source-review-ixTvL5/recheck.xml
```

修正断言并加最终阶段 wire 检查后 `7 passed, 16 deselected` / 11.03 秒，含原 3 个失败、3 个电影保存链和 1 个新增 wire 用例。

```bash
/home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/test_research/test_company_profile_6gl_earning_consideration.py -q --basetemp=data/QuoteBak/b2-6gm-source-review-ixTvL5/legacy-pytest -o cache_dir=data/QuoteBak/b2-6gm-source-review-ixTvL5/legacy-cache --junitxml=data/QuoteBak/b2-6gm-source-review-ixTvL5/legacy.xml
```

`14 passed` / 11.46 秒，默认/v6 全 wire 指纹及 v7 兼容/负例通过。另新用例的 v7 五条完整 provider wire 指纹等于改前冻结值。

```bash
/home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/test_research/test_company_profile_6gm_source_review.py -q -k actual_definition_heading --basetemp=data/QuoteBak/b2-6gm-source-review-ixTvL5/index-pytest -o cache_dir=data/QuoteBak/b2-6gm-source-review-ixTvL5/index-cache --junitxml=data/QuoteBak/b2-6gm-source-review-ixTvL5/index.xml
```

冻结前最后 source-identity 索引调整的局部复验：`1 passed, 22 deselected` / 9.99 秒。四文件 AST 解析通过。每批均 6 条既有依赖告警，无新增质量结论。

普通非空路径：first_read → 磁盘保存计划 → 新 TaskService.review_batch → 一次修订/自身 final → query/export/新 reader 全等，保主营且新增 `review-add:missing-role`。两份实际 writer JSON、原 plan 和 research export 只保一套在 `ordinary-flow/`，测试 DB 和重复输出收尾清除。

保存电影链：原响应回放仍保 RM-N2 原缺引，不假装模型改善；加入受控现有 finding 后补 p139，自己的 final 接受并持久重新解析一致。无关已知源伪 final、未知引用、变值、无 final、坏 final、目标越界、重复目标和额外修订 lane 均拒。gap 只精确暂停，事实及其他说明不变；部分关键词、未知源、向 limitations 加事实、指向已有 fact 的越界意见均拒。

## Review、保护与收尾

有限自检未留本卡阻塞；只修源供给、说明输入、绑定和自身 final 的当前 P0-P3，不增加 schema/模型阶段/平台或自动全报告补读。A 的独立源审、真实普通 HTTP 验证和 B3 snapshot/finalize 接续；本轮没有真实模型语义通过声明。

保护字节复核：workpaper.py 仍 `2f408c569595254e24ff88df00e66aabb91448e334e065de2c743a84e10732b2`；core_evidence_selection.py 仍 `ec85df0ec7f0c89e13f6dd1bbeecd4b4838f3af587819a8c4014c95fe60f5f1d`；core_skeleton.py 仍 `288c1e58ee1f4d94096a19bc5e27df516c49bc7a2caa6b3329414dd1756027bc`。未触碰 parallel futures 改动。未执行 commit/push。

前序 GL 临时根已清；本轮开始只盘点，A/B1 在用 6.GM 根未动。本根仅为本人新建。所有测试进程已返回；清理本人测试库、重复生成物、缓存及三份改前副本，释放 2,298,364 逻辑字节，可由测试重建；保本回执、四批日志/XML和 ordinary-flow 一套供 A 核验。保留项待 A 纳入权威持久证据后可清本根，不应进入 B3 模型输入。
