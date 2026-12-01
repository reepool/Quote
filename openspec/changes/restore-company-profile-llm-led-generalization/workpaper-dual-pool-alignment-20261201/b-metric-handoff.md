# 6.GK B1格式owner交接

状态：格式实现及离线直接验证完成，交A独审/与B2集成；不代表双池整卡或真实模型质量验收完成。基线授权HEAD为6ae32995；开发期间有其他团队普通提交，未做Git操作。启动时已有其他团队暂存内容及既有dirty，均未处理。

## 实际交付

- `workpaper_metric_format.py`：显式 `LOCAL_METRIC_PRESERVATION_POLICY=source_metric_unparsed_value_null.v4.local-preservation`，继承v3的可逆合法千分组处理；有限处理重复百分号、近/约/超/超过/突破/余、电影原回执的`1,971万`＋`万人次`。先比较原raw与显式value提案的数值/符号/单位；仅格式可救时原索引保null/raw/source_unit/主体/期间及原文字面限定，并附程序原因和位置note。`-`/不适用/扭亏不变0。任意类型/校验错误、坏分组、错数/符号/量级/币种不一律null。
- `workpaper.py`：v4在null提前返回前核显式单位/原始金额单位与币种，保留原合法非空指标的既有typed合同。generation与quality_review各增可选本地 `local_metric_format_policy`；空字段不序列化。落盘恢复消费上下文；只有带v4程序标记的新nullable指标扩展限定词识别，旧exact/raw-null及原model意见不被追溯改写。v24/v18常量、旧默认v2及旧v3策略不变。
- `workpaper_llm.py` / `workpaper_review.py`：抽取、修订、保存响应恢复共用策略和typed上下文。新作者的本地消费身份记generation；旧作者稿经新v4修订则只记新quality_review，原作者generation保持。修订仍须其自身final接受，格式修复不是源审结论。
- 新测试 `test_company_profile_6gk_metric_preservation.py`。未改旧测试，未改task_entry/reading_budget/operations/runtime、网关或config；8共享文档由A独占。

## 实际挽回与局限

GJ电影 `execution/600977.SH/run/wires/002.json` 原件sha256为 `7bedcd7987755bd561d04e2b7f7acc74d7e4e2f43b48c35a30c393bba2eb81fc`。用原packet/原PDF/原receipt经原run_workpaper回放，较v3仅新增 `OI-F3`、`CC-F2`、`CC-F4` 三条源绑定候选：共7指标，4个合法数值保留、3个格式问题值null，原索引分别3/1/0。原引用不全的CC-F3仍被源检查隔离。这里只复用原A源审及程序原文核验，不宣称有新的模型复核、真实准确率、主库发布或成绩改善。

六指标compound（5合法＋1格式问题）保整条及同伴；显式错数/符号、原始万元与声明元、source_unit冲突、人民币/美元冲突、未知引用、无源raw及错正文数字仍失败/隔离。未写通用自然语言数值解析器，不支持的格式继续按原合同保守处理。

旧v22作者稿→新v4 current-draft原owner修订→自身final→writer/query/export/fresh正反例均已执行；final拒绝时候选不进入展示，generation完全不变。另12份既有GJ底稿完整JSON读回与原对象相等。

## 验证与Review

所有命令先 `source /home/python/Quote/scripts/quote_dev_env.sh`，Python为 `/home/python/miniconda3/envs/Quote/bin/python`，临时均在QuoteBak。

- 新35项最终完整通过，20.15秒；随后仅增强两条已有null-reason单位反例，再跑15负例全通过，3.89秒。
- 新旧格式组合初轮125项通过，52.64秒（当时新33项＋旧格式92项；与后续数量重叠，不相加）。
- 新35＋workpaper/review两owner组合：133通过、4失败，203.23秒；其中旧review61项全过，旧workpaper37过/4失败。失败全是旧测试543行固定断言v21，而原工厂为v22。基线6ae32995四owner源码在内存加载、重载同源section类后，同一参数用例复现同断点，判C类既有问题，未改测试/工厂。第一次基线装载混用新旧Pydantic类的试验无效，已纠正，不作业务结论。
- 12份旧GJ底稿完整JSON往返一致；AST解析及本写集 `git diff --check` 通过。有限Review无新增A类阻塞；未扩成全仓治理或规则平台。

主要命令：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/test_research/test_company_profile_6gk_metric_preservation.py -q
/home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/test_research/test_company_profile_6gk_metric_preservation.py tests/unit/test_research/test_company_profile_metric_format.py tests/unit/test_research/test_company_profile_grouped_metric_format.py -q
/home/python/miniconda3/envs/Quote/bin/python -m pytest tests/unit/test_research/test_company_profile_6gk_metric_preservation.py tests/unit/test_research/test_company_profile_workpaper.py tests/unit/test_research/test_company_profile_workpaper_review.py -q
```

本轮0联网/真实模型、主库写、重启、提交/推送。开发前没有查到已结束的自有GK历史根；A根归属明确未清。收尾只清本人两个测试根，保本交接及小JSON一套，不保整测试库/全文副本；精确数量和完成状态见 `b-metric-handoff.json`。活跃开发约30分钟（估计，含必要验证与阅读），运行等待不单独精确统计；没有正式复验或付费恢复。
