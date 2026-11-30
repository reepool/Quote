# 6.GH B离线交接

四家原入口接线已就绪，0真实模型/0主库写入；不是实效结论。新适配13项通过，GG136+2按同hash复用。原99家544文件和GF原404制品核齐。只新增本目录内的B文件，未改A卡/规范/既有dirty，未commit/push。

`b-plan.json` SHA256：`80a52383320ea2d61cd3be322ea988a5df366d8d9aad4840d60eaf998d98b90b`。

实际runtime bundle SHA256：`0f077d64d00d0330de797699fd03217da4c59a340541aee8198e264e414788e6`。详细代码/配置hash在plan，当前工作树实际依赖而非仅ec7b8719。并行出现的配置/文档/测试改动不是B产生，均保留；发送前漂移会拒绝，不自行更新冻结。

沿用知识截止日`2026-11-25`，与原元数据frontier及两TaskService阶段一致，不声称11月30最新。新v23/v17/v3，Flash600秒、高阶1200物理/2450逻辑，每家6000/100万/10物理含3恢复，组四并发/7200秒/400万/40物理。有价每家10元，无价unknown。无旧导航/答案/复核或A参考进入模型；四PDF及解析缓存只读复用。

A的单个`a-source-freeze.json`已机械核齐；仅读取`references`中四条原GF文件path/hash，不解析原参考正文。四家不沿GF四类首波门槛。调度复用GA，单公司预算/provider复用FY，首读与复核复用FN的原`execute_published_task`；后者每次构造新TaskService。原保存接点在`review-plan.json`落盘后立即重读，并用重读内容更新待传递计划，另留hash回执。没有复制抽取/复核业务循环。

## A实际冻结格式

由A创建本目录`a-execution-freeze.json`，B没有代写授权文件。`method`使用本次独立源冻结索引即可，guard只检查身份/hash，不将其作为模型输入。

```json
{
  "task": "6.GH",
  "authorized": true,
  "approval_reference": "用户已批准6.GH四家公司一次完整真实处理及有效API交付；A发送前冻结",
  "runtime_stop_file": "/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/a-stop.json",
  "plan_sha256": "80a52383320ea2d61cd3be322ea988a5df366d8d9aad4840d60eaf998d98b90b",
  "method": {
    "path": "/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/a-source-freeze.json",
    "sha256": "a6cfe0d22fd8c6bcced26dffbadb5e6794b681b1c17231e753726b3a8859defa"
  },
  "full_group_source_references_frozen": true,
  "source_freeze_sha256": "a6cfe0d22fd8c6bcced26dffbadb5e6794b681b1c17231e753726b3a8859defa"
}
```

## A获准联网环境中的精确启动命令

从`/home/python/Quote`启动，以下只作交接、B未执行。运行DB临时根使用新的空mktemp，不能使用已删除的B测试根，也不把A非空参考工作根当DB根。

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
quote_6gh_runtime_root="$(mktemp -d "$TMPDIR/company-profile-6gh-b-run-XXXXXXXX")"
/home/python/miniconda3/envs/Quote/bin/python /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/b_operator.py run --freeze /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/a-execution-freeze.json --private-root "$quote_6gh_runtime_root"
```

启动先核A授权/计划/全部runtime/PDF/cache/计划/参考hash；拒绝发生在模型构造、DNS和尝试标记之前。随后复用同联网环境DNS/TLS检查，创建组独占标记，再创建每股`execution/<stock>/run/started.json`并开始原预算；该股即占唯一入口，包括0请求失败。真正物理发送在原GuardedTransport的admission后才到供应商，逐次复核runtime/source/reference及停止。组标记存在即拒绝重开，无resume/追加窗。

首次稿、磁盘复核计划、自动末稿、原始wires和账本均在`execution/<stock>/run/`；模型记录由原writer放`raw4/`。原FY公司allowance及FN请求前缀仅是复用helper字面来源，组回执已明确6.GH/4家，不是GF/GA/S2。

运行后A先独核12基础问、3赚钱缺口、2源审风险及实际输出，再决定有用安全稿。当前四家公司都有旧稿，发布必须沿`reads.py`已有exact publication successor/父hash链；先本地验证新内容/查询/导出/新实例，再核实际HTTP是否支持v17模型字段。不要删元数据或自行重启绕过部署边界。此交接没有向主研究根写入任何记录。

有限Review未发现剩余离线启动阻塞。详细验证/保护及清理回执见`b-readiness.json`。本轮临时根在交接前删除；A后续真实运行根须在正式必要证据落盘后清理，官方PDF/有效缓存/首次结果及他人工作不动。

## 本卡运行后的机械侧车

`b-postrun.py`只读原保存JSON，复用GF的`saved_profile`和`wire_metadata`。整组terminal且运行锁释放后一次生成`b-resource-summary.json`与`b-original-run-seal.json`，不复制正文/数据库，不写真值。运行中调用只回pending、不写未完成汇总：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/b-postrun.py --runtime-root /home/python/Quote/data/QuoteBak/company-profile-6gh-b-run-2RonysY7
```

`b-publication.py`使用原writer、UseReview绑定和exact publication successor协议，不修改模型原文/指标/源证据/模型审核。先在QuoteBak仅放同报告的必要旧谱系、原first与新safe，验证实际所选latest reading、技术query/技术export一致、人读年报API/annual export一致及新实例一致。两类投影不同，不能将`query()['profiles']`直接等同年报API结构。所有A选中公司先预演通过，再允许第一次主根追加；保旧544及原运行seal，失败没有自动续写。

`b-sidecar-proof.json`是本轮实际v17保存稿的临时机械证明，UseReview为空决定、明确非语义真值，0主库写。国海的`incomplete`等原状态保留，不因机械通过晋升；尚在途股票的实际特定预演由A给决定后`check`完成。不使用旧GF同first的多分支夹具冒充新首读验证。

A完整源审后创建本目录`a-publication-approval.json`。顶层字段：`task="6.GH"`、`authorized=true`、`independent_source_audit_complete=true`、`b_plan_sha256`、`publisher_sha256`、`original_run_seal_sha256`及`companies`（实际有用的1—4家）。每家公司字段：

```text
instrument_id
first_record_path / first_record_sha256
automatic_record_path / automatic_record_sha256
audit_path / audit_sha256
before_profile_sha256
previous_root_work_id / previous_root_workpaper_sha256
previous_reading_work_id / previous_reading_workpaper_sha256
use_review  （A的完整typed WorkpaperUseReview，reference_sha256必须等于audit_sha256）
```

前后原record路径/hash在资源汇总中；前三份机械证明也保存了当时现研究根的previous字段。如需要全部四家最新精确前驱，可用同一脚本的只读`bindings --result <本目录全新b-*.json>`，不能从文件名或mtime猜最新。旧独立安全限制的解除由A自己的新源审决定，B不映射事实编号自动解除。

发布器SHA256为`ddae79ab662050275cd9ffc602202ab5d17328b2764b4b011df361318a3fe8ed`。先check，再由A明确执行publish；B尚未执行这两步，亦不创建批准文件：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/b-publication.py check --approval /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/a-publication-approval.json --result /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/b-publication-check.json
/home/python/miniconda3/envs/Quote/bin/python /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/b-publication.py publish --approval /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/a-publication-approval.json --result /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-compact-real-effect-20261130/b-publication.json
```

以上实际v17只证明当前代码本地可读取原元数据；API进程是否已加载该模型由A实际HTTP核验和裁决，不删除字段、不自行重启。四家自动稿质量、A安全稿及旧GF分数继续分列。

### 实际终态机械收尾

整组已结束，业务墙钟`1071.153637`秒、19物理、703978保守账本与同数已知供应商total usage、0恢复、费用unknown。没有新增B供应商调用、在途热修或主根写入。

| 股票 | 首读 | 复核实际状态 | 物理 | 账本/usage | 恢复 | 公司秒 |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 601688.SH | completed | completed_with_open_findings | 5 | 152892 | 0 | 813.083047 |
| 000750.SZ | completed | incomplete（整公司自动链failed） | 4 | 186457 | 0 | 671.720766 |
| 000058.SZ | completed | completed_with_open_findings | 5 | 169814 | 0 | 947.339061 |
| 600820.SH | completed | completed_with_open_findings | 5 | 194815 | 0 | 1071.073958 |

四家首/末稿work ID、原record/API路径与hash、实际模型回执、阶段状态及四份磁盘plan重读证明均在唯一`b-resource-summary.json`。其中`review_batch`应用动作completed不等于模型review完整，国海仍按incomplete记录，不能据动作状态晋升。

`b-original-run-seal.json`封存98文件/10990383字节的原始运行实物，只有路径/hash而不复制正文或DB。seal SHA256：`538ebbed491f81575ecfeaec5361b190f7182b7333634d1c40174b6bc7d6d147`；resource SHA256：`a11fbc8bf67c583352f2ed17658bb90a4c51d248eac8092f81edeae0e91d8a45`。原99/544、GF404和运行依赖hash均通过，原成绩未改。

发布前A仍须全量源审并提供实际UseReview；三份已结束稿的空决定机械fixture不构成A批准，隧道的实际特定预演可与A正式`check`合并，避免重复空决定试演。实际v17字段已在当前代码本地保留读回，服务进程的加载版本及HTTP边界未作结论。

B空的`company-profile-6gh-b-post-AhH6hE8y`已删除；各次临时stage均由TemporaryDirectory退出清理且核无残留，释放字节未独立统计。主A的实际运行根`company-profile-6gh-b-run-2RonysY7`仍保留，等A确认源审/发布不再依赖后清理；B没有擅自删除或复制该DB。无commit/push，既有及并行改动未动。

### A要求的精确机械诊断（只读，未授权修复）

`b-mechanical-diagnosis.py`直接对seal内原响应调用当前typed/source检查，唯一结果为`b-mechanical-diagnosis.json`。前后98原件及99/544、GF404核齐；没有修改冻结operator、plan、source、配置、业务源码或原JSON，没有外呼、正式发布、重启或提交。本步骤不重新评价A的0/3赚钱角色结论，也不改本次成绩。

- **国海是6个未授权新ID，不是重复ID。** 原repair_targets仅`od-n1`、`cm-n1`，原回复`repaired_facts`准确返回这两条，另外`narrative_facts`返回`nf-main-01`、`nf-wealth-01`、`nf-corp-01`、`nf-sales-01`、`nf-invmgt-01`、`nf-research-01`。8条全部不同，六条在原稿中也不存在。`workpaper_review.py:1360`的两个并列条件实际触发后者`set(candidate_ids)-targets.keys()`；检查发生在逐候选源审前，因此两条目标修订也未进入final，四次物理后为incomplete。实际提示明确要求每target只用一次、不得发明ID；wire的两个数组均required但narrative可空。不能把该次归因为双lane同ID重复，后续单组typed changes应以这个实际未授权扩写来验证。
- **华泰SM-F05是首读格式拒绝，不是本轮修订拒绝。** `wires/002.json`的前三项EPS分别为1.73、1.73、1.71，`unit="元/股"`而`source_unit="元／股"`，唯一差异为U+002F与U+FF0F；NFKC比较相同。`WorkpaperMetric.decimal_value`第307行先做原字符串不等判断，纯货币装饰等例外不含每股单位，因此三项均报`source_unit cannot relabel a numeric magnitude`，继而SM-F05整条未交付。来源source-0001物理页24；本轮`wires/004.json`实际修订目标只有CM-F02。金额/主体真值由A独审，这一拒绝本身不能算模型错数。
- **隧道是源下降短语不匹配，不是EPS slash。** 初稿F-SM-01与修订`review-add:REV-OMIT-SCALE`均通过typed fact后，在同一个`归属于上市公司股东的净利润同比变动=-22.07%`源检查失败。已引source-0012/13包含物理页15“比上年同期减少\n22.07%”及“比上年同期减少23.08%”；当前`_check_fact_source`第609行的负率替代表达仅匹配句/分句起点`同比|环比`＋`下降|减少|降低`，没有“比上年同期”，实际regex匹配为空。22.07为首个失败点，23.08同类写法也不在该表达范围。该fact EPS实际返回`unit=source_unit="元"`，不是半/全角slash冲突。

以上只交证据，不自行增加兼容条件。A若另给写集，可在原合同结束后的独立离线后处理阶段合并考虑单组typed changes与严格等价字符/明确下降短语消费；旧身份和真正坏数、坏单位/倍率、期间、方向负例不能借此放行。实际v17服务加载边界继续由A裁决，B不会正式发布或重启。

### A显式授权后的离线实现已冻结

按`a-postrun-implementation-scope.md`及随后delivery写集授权完成，唯一详细回执`b-postrun-implementation.json`含9个代码/测试精确hash、命令、结果、保护和局限。当前新v24/v18/guide v5/provider wire v4：修订仅原typed repaired_facts；后段不再带八要素独立叙述创作要求；目录优先具体赚钱机制/可读收入确认与分部定义child，不以整财报大而排除child；斜杠等价及比上年同期下降幅值在新身份内消费，原raw/body/value/source_unit不改，v23双组/旧单位与负率匹配仍原义。

新增23直接通过（100.62秒，含原TaskService两阶段磁盘plan/新实例82.00秒、5次模拟发送及重复消费0发送）；相关主体/指标/旧v23回归116通过（112.61秒）。先前40小检查含重复覆盖，不另累计。语法/diff通过，有限Review没有剩余P0—P3阻塞；无新真实模型或业务网络调用。原98与旧544字节核对保持、发布脚本hash不变。

`decision.limitation`现按绑定事实copy为独立缺项/建议获取，不用关键词；实际A的RM-N01/rm-n1/N014三段及CM-F02限制在新投影可见，可靠正文未改。此变化必然影响当前profile哈希，A应在本代码冻结后重取bindings-final并重绑同106decision批准；这不是原业务失败，不回算真实0/3角色成绩。

B未触碰A卡/规范/语义裁决/配置/旧dirty，未commit/push、主根写入或重启。本人fix临时根58文件/3051432字节已删且核无残留；真实运行根2RonysY7按A要求保留。下一仅A有限Review、原writer正式安全交付及实际HTTP/必要加载裁决，B不自动发v24真实请求或采用旧未final候选。
