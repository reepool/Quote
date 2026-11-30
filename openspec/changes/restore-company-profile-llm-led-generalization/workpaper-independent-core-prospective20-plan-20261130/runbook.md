# 6.GE下一执行入口（当前未授权模型发送）

本卡`result.md`及`a-sample-manifest.json`确定20份公开源，`reference-and-audit-method.md`确定评分和源参考。`a-execution-proposal.json`只是本轮离线演练的提案，不是供应商执行授权；其中临时根按清理规则已删，不能据它重开旧窗口。

收到本卡一次整组明确批准后，由A/B在同一连续窗口完成：

1. A先读各报告目录/高价值经营章节，完成全20 `a-reference-<stock>.json`，按审核方法原格式记录三问、主要业务/收入来源、重要数字及真实风险；20份参考不送模型。不为补供应链/尾项扩全文，不用模型结果反定分母。
2. `source /home/python/Quote/scripts/quote_dev_env.sh`，`mktemp -d -t company-profile-6ge-run-XXXXXXXX`建立新的本人临时目录。只要业务代码/原调用链hash仍与GD36及本卡提案一致，复用有效回执，不重跑36全套。若有真实漂移，先说明影响并核直接受影响入口，不静默称原版同版。
3. 用当前卡的参数适配器重新`prepare --private-root <新QuoteBak根>`，更新提案中的运行根/源码/模型/官方有效源及typed plans；这一步0模型。若已生成正式freeze或group-started，prepare直接拒绝，不通过删除marker续窗。
4. A基于实际整组授权写唯一`a-execution-freeze.json`：`task=6.GE`、`authorized=true`、真实`approval_reference`、当前`plan_sha256`、`method={path,sha256}`、`runtime_stop_file=<本目录/a-stop.json>`、`full_group_source_references_frozen=true`及20个`source_references={stock:sha256}`。所有真实参考先完成，哈希准确；运行前不造授权或填dummy参考。
5. 只从工具获准联网环境执行`acceptance-operator.py run --freeze <完整freeze路径>`，原helper同环境核DNS/TLS/凭据存在与600/1200/2450时限后才占唯一group marker。固定20、原共享budget/client/deadline、第一波四类完成后余16。只发公开目录/所选章节/派生稿，不带A参考/旧答案，不热修/换样或追加窗。
6. 自动结果先封存，A独立核原文按95%/99%/18/19和其他合同条件给明确裁决。只追加已核安全研究交付到原root，原79/504保护，API缺项/实际HTTP及局部query/export/fresh验证；不再重复进程内异步API探针。旧分/自动/A保护分层不混。
7. 权威证据一套后清本人20个隔离库、临时扫描/重复seed/导出/锁，保原源/有效缓存/首次失败/尝试及原模型归因/资源。普通Git仅本人可隔离增量。本卡完成或失败都结束，S3只准备不发送。

prepare命令形状（路径仅作参数格式，不是现存运行授权）：

```text
bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130/acceptance-operator.py prepare --private-root <新QuoteBak任务目录>
```

run形状相同，将动作换成`run --freeze <A实际授权freeze>`；缺真实授权、版本/来源/参考漂移即发送前拒绝。脚本没有隐式充值、生产启用、改共享配置或第二次执行行为。
