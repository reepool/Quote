# 6.GY B1 有界核查

2026-12-07；核查代码 `2160377b9ca0b7be48f2f7b757370a97ba1af1b5`。结论：**指定路径和两个直接套件未发现当前任务真实阻塞，可供A合并B2入口证明后冻结；这不是模型实效通过或外呼授权。** 本轮仅新增本目录评估，不改生产代码、共享配置、dirty文件、任务状态或历史分数；未联网、未调用模型、未commit/push。

已按产品需求→验收计划§4.2—4.4→交付计划→A/B v3/本卡顺序阅读必要内容，核对当前画像change及上游 `optimize-company-profile-llm-review-and-routing` 的设计、任务和相关spec。原6.GX结论、119家/601文件及供应链可缺政策保持。B1不重复六seed恢复/计划，也不替A裁定预算或更新OpenSpec。

## 已确认

| 本卡关注点 | 当前实现和直接证据 |
| --- | --- |
| 分片自身证据 | `workpaper_review.py:498`按原要素/事实顺序分片；`:511`仅选该片绑定的evidence和有界释义。真实业务邻页不自动补入；12事实用例验证p51未进缺引片，完整包修订后显式补绑。小稿仍1片+1宏观。 |
| 覆盖与宏观权限 | `:1924`检查每片ID归属/重复，`:1977`检查聚合覆盖，`:2019`起隔离跨片事实/证据及宏观修改已有事实。宏观只收无metrics摘要与全包；enrich宏观提示只核targeted_reading。违法宏观纠正/跨片幻觉负例不触发修订。 |
| 原v10显式v19 | `task_entry.py:186`正交可选策略、`:519`按事实数预检物理容量；`operations.py:818`允许新初核显式升级，续跑保留原审核策略。原configured入口用例证明section guide仍v10、review policy实际v19，省略新字段的旧计划形状保留。 |
| 回执/归属/阶段原子性 | `workpaper_review.py:422`统一校验分片/宏观初核归属，`:1627`起按精确request_id保留完整初核。部分分片失败后不拼半截；完整初核后repair失败仅续repair/final，3初核回执+2后段回执均保留。query/export显示实际多模型去重有序列表；并不因此证明模型错误独立。 |
| 稳定前缀与schema | `stage5_provider.py:4459`起将固定安全system及report/source_text前置，schema/阶段指令在尾user。macro/repair/final前两消息字节相同。`client.py:1869`尾置schema仍使用`:1903`完整validate_data；受控错误schema触发已有有界修复，不作宽schema回退。 |
| 字面提示边界 | 两类advisory只提示、原内容不变；近似词/N/A正反例、同句精确值及负号防误报用例通过，不将提示等同源证据或程序语义裁决。 |
| 503记账与恢复 | `budget.py:458`仅http_failure+429/503+usage缺失+无已观测流输出时释放本地预留；物理发送/恢复仍计数。部分流中断保unknown_reserved；缓存/思考token和实际source摘要可读。half_open指数退避/恢复归零及旧在途失败不缩短退避用例通过。 |

## 必须保留的限制

- `http_rejected_no_inference` / `zero_inference`是**网关记账分类**。HTTP503、无输出且无usage，不能证明供应商未在内部推理或未计费；不能据本地0账本宣称真实账单为零。按本卡解释记录即可，本轮不修改共享网关。
- 前缀一致只证明布局具备缓存条件。实际cached_tokens、命中率、跨成员/跨模型缓存和费用节省尚未实测；缺失遥测保持未知。
- 14个离线用例不能证明八个真实问题已改善、99%准确率或六份大稿预算足够。78事实实际入口/容量就绪归B2，具体token/物理/时限及外传授权归A；未复跑106/243或历史大套件。
- 兼容性证据限于这两个套件覆盖的v10草稿/显式v19入口及对应负例，没有重新审查全部历史hash。主研究目录由本轮零业务写入保护，B1未重复A的119/601全量哈希核验。

## 测试回执

继承 `source scripts/quote_dev_env.sh`；四TMP变量仍为统一QuoteBak，pytest basetemp/cache及可配置日志/覆盖率缓存仅在本轮独占根。执行：

```bash
timeout 180 /home/python/miniconda3/envs/Quote/bin/python -B -m pytest -q \
  -o cache_dir=/home/python/Quote/data/QuoteBak/company-profile-6gy-b1-rnjTJu/pytest-cache \
  --basetemp /home/python/Quote/data/QuoteBak/company-profile-6gy-b1-rnjTJu/pytest \
  tests/unit/test_research/test_company_profile_v19_focused_review.py \
  tests/unit/test_utils/test_llm_503_budget_and_tail_schema.py
```

结果：**14 passed, 7 warnings in 59.89s，exit0**（画像8、网关6）；最慢configured入口52.39秒。没有新增/修改测试。首个命令用`-p no:cacheprovider`与仓库strict配置的`cache_dir`冲突，收集前exit4；改为本轮隔离cache后才执行上述14项。OpenSpec首个CLI调用缺node PATH，exit127；补临时PATH后status/instructions读取成功，未更新文档。

必要发现：阻塞0；非阻塞代码修改建议0。上述计费/缓存/语义实效限制须在实跑报告中保留，不能以工程绿灯代替业务验收。

## 保护与收尾

核对所查生产文件、共享`13_llm.json`与两个测试文件相对HEAD无diff；开始时既有dirty内容不处理，B2工程目录不触碰。本人测试进程已结束，必要回执及输入代码hash见`assessment.json`。仅清本人确切临时根`company-profile-6gy-b1-rnjTJu`（1,651,905逻辑字节，30文件；可由上述命令重建），未删除历史源/PDF/cache、并行材料或业务数据。活跃核查耗时约5分钟，不等同模型运行时间。A仍须独立判断新策略是否值得有界实测，B1未代作阶段/预算裁决。
