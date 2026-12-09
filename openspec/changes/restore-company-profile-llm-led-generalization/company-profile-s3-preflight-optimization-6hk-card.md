# 公司画像 S3 前置定向优化与并发寻优任务卡（`6.HK`）

- **日期**：2026-12-09
- **授权依据**：2026-12-09 用户统一授权 A 负责例行冻结、发卡与召唤独立 B subagent 连续实施，并于 `6.HJ` 汇报后明确指令“继续”。
- **前置基线**：`6.HJ`（S2 固定 20 家全新未见新股同版本盲测）已正式通过（`7deef7b6`：19/20 首遍可用、59/60 核心召回、903/904=99.89% 准确、0 基准错、20/20 零失败）。本卡历史 S2 成绩、主研究目录（139 家 / 649 文件）、`config/13_llm.json` 及工作区既有 dirty 改动均保持不动；生产权限保持 `not_authorized`。
- **交付根目录**：`openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/`
- **统一临时目录**：强制遵循 `TMPDIR/TMP/TEMP/SQLITE_TMPDIR=/home/python/Quote/data/QuoteBak`（通过 `scripts/quote_dev_env.sh` 执行）。

---

## 1. 本卡解决的 3 项 S2 实测工程问题（窄范围、最小充分实现）

1. **`S2-F1`：`raw_value` 带单位拼接触发全量数值误隔离（`000425.SZ` 22 条数值事实全隔离）**
2. **`S2-F2`：紧凑模式下模型省略 `value`/`unit` 导致 244/979（24.9%）可见指标为 `value=NULL`，以及 `000400.SZ sm-4` 1 处地区切片指标带 `consolidated_group`**
3. **`S2-F3`：S3（100 家）与全市场（5,400+ 家）并发吞吐与本地 PDF 解析资源平衡**

---

## 2. 权威代码修改范围与硬不变量（B 角实施边界）

### 2.1 `6.HK1`：显式 `v5` 指标保真与提示规范化（`EXACT_DECIMAL_METRIC_FORMAT_POLICY`）

- **策略标识**：`EXACT_DECIMAL_METRIC_FORMAT_POLICY = "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling"`
- **严格向后兼容不变量**：
  - 既有 `v1..v4` 策略、`semantic_boundary.v2` 默认载荷/哈希与全部既有单元测试行为 **100% 保持不变**；仅当显式选择 `v5` 时启用新逻辑。
  - 严禁放宽 `_check_fact_source` / `_check_explicit_money_unit` 的数字来源核验、单位核验、负号核验或近似限定规则；绝不凭猜测填数或换算量级。
- **确定性零推断本地规范化（`workpaper_metric_format.py`）**：
  - 当 `policy == EXACT_DECIMAL_METRIC_FORMAT_POLICY` 且 `metric.value is None`、`uncertainty_reason is None`、`qualifier == "exact"`（且 `local_metric_qualifier(raw) == "exact"`）时：
    - **情形 A（模型给了兼容 `unit`，省略 `value`，如 `920069.BJ`/`000400.SZ`/`002939.SZ`/`002243.SZ`）**：`unit` 非空、`_compatible_units(metric)` 为真且非 `("%", "百分点")` 改标，将 `raw_value` 去除可选尾部精确匹配单位（`source_unit`/`unit`/同量级金额单位/`%`/`％`）后若严格为 `_PLAIN_DECIMAL` 或 `_GROUPED_DECIMAL`（无方向词、无括号负数、无近似前缀、无分号多值），则去除千分位逗号填充 `metric["value"]` 并记录 `standardization_notes`。
    - **情形 B（模型同时省略 `value` 和 `unit`，且 `raw_value` 为精确单数字+无歧义尾部金额/百分号单位，如 `000425.SZ` 的 `"100,822,903,512.12元"`）**：仅当 `unit is None and source_unit is None` 且 `raw_value` 严格匹配单数字 + `(万亿元|亿元|百万元|万元|千元|元|%|％)`（无分号、无方向词、无近似词、无括号）时，分离填充 `metric["value"]` 与 `metric["unit"]`（保持 `raw_value` 原文不变）并记录 `standardization_notes`。
    - 填充后的指标仍须 100% 通过 `WorkpaperMetric.model_validate` 与 `_check_fact_source`（含 `_check_explicit_money_unit` 与 `Decimal(metric.value) in numbers`）严格源核验；任何编造数字或与表头单位冲突的指标必须继续硬拒绝。
    - 无法满足上述精确条件的指标（含近似/方向/括号/分号多值/带 `uncertainty_reason`）沿用 `v4` 本地保真行为。
- **显式 `v5` 提示补充（`workpaper_llm.py` / `workpaper_semantic_policy.py`）**：
  - 仅在启用 `v5` 时追加紧凑清晰的 3 条规则（不改 `v1..v4` 提示词）：
    1. 每个精确无歧义数值指标必须显式给出 `value`（纯十进制字符串，无千分位逗号与单位）和 `unit`，不要在紧凑模式下省略 `value`/`unit`，不要将表头单位拼接到表格单元格 `raw_value` 中，且每个 metric 对象只放单个数值（不得用分号拼接多个指标）。
    2. 仅当原文确实无法安全标准化时才设 `value=null` 并写明 `uncertainty_reason`。
    3. 地区与销售模式切片（如华东/华北/境内/境外/中国大陆/直销/经销）属于统计切片而非 `consolidated_group` 或 `business_segment`，其逐项指标必须标记 `subject_scope="unclear"` 并注明 `uncertainty_reason`。
- **离线验证要求（0 LLM 调用）**：
  - 新增单元测试 `tests/unit/test_research/test_company_profile_6hk_metric_v5.py`，覆盖情形 A/B 正例、全套负例（编造数字拒、错单位拒、近似/方向/括号/分号不强填、已有 `uncertainty_reason` 不强填、`v4` 兼容不变、地区切片提示生效、完整 `TaskService` 计划接线）。
  - 回归运行既有 `tests/unit/test_research/test_company_profile_*.py`（排除无关未修改的既有失败项如有则如实报告）。
  - **离线回放 `6.HJ` 归档真实回执**（`000425.SZ`、`920069.BJ`、`000400.SZ`、`002939.SZ`、`002243.SZ`）：量化 `v5` 相对 `v4` 的数值事实挽回与可计算 `value` 覆盖率提升（输出至 `workpaper-s3-preflight-optimization-20261209/offline-replay-summary.json`）。

### 2.2 `6.HK2`：本地 PDF 有界并行解析压测 + S3 托管批量执行器升级

- **本地 `pdfium_native` 并行解析压测**（0 LLM 调用，临时输出放 `QuoteBak/company-profile-6hk-pdf-bench/` 用完即清）：
  - 在 `6.HJ` 20 份年报 PDF 上实测 `workers = 1, 2, 4, 8` 的墙钟耗时、页/秒吞吐、峰值内存与 CPU 负载，给出 S3（100 家）与全市场最优本地 PDF 解析并发建议（保存至 `workpaper-s3-preflight-optimization-20261209/pdf-parse-benchmark.json`）。
- **可复用 S3 托管批量执行器**（`workpaper-s3-preflight-optimization-20261209/engineering/hosted_batch_runner.py`）：
  - 基于 `hosted_s2_runner.py` 演进，修复全部 `ruff` 告警（0 errors）；
  - 支持 `--max-in-flight`（支持 1–12，S3 规划 8–10）、`--launch-stagger-seconds`（默认 5.0 秒错峰启动，避免瞬时触发 10 RPM 限流）、有界本地 PDF 预解析子命令（`preparse --pdf-workers 4`）、以及 `v5` 策略计划校验与封存；
  - 离线模拟并发测试（0 LLM 调用）：12 家 mock 公司在 `--max-in-flight 10 --launch-stagger-seconds 0.05` 下完成并发调度、`query_export_fresh_equal=True`、`status.json` 节流写盘与无竞态验证。

### 2.3 `6.HK3`：A 角独立审核与 4 家定向实测闭环（仅限 A 执行联网）

- B 角严格 **0 联网、0 真实模型调用**，完成后交接给 A。
- A 角独立审核 B 的代码改动、单元测试与离线回放结果后，在隔离 `QuoteBak` 目录对 `6.HJ` 暴露问题的 4 家诊断样本（`000425.SZ`、`000400.SZ`、`920069.BJ`、`002939.SZ`）执行一次 `v5` 有界实测（并发 4，预算上限 80 物理请求 / 6,000 万 token / 7,200 秒，不回改 S2 历史成绩、不写主 139/649），验证：
  1. `000425.SZ` 规模与分产品收入数值完整落盘且无错；
  2. `000400.SZ` / `920069.BJ` / `002939.SZ` 可计算非 null `value` 覆盖率显著提升（目标 ≥85%）且地区切片无 `consolidated_group` 误标；
  3. 0 基准错误放行、0 失败、0 recoveries。
- 通过后立即归档清理并孤立 Git 提交，无缝转入 **`6.HL`（S3 100 家全新未见新股验收，首波 8 家并发 8 gate → 余 92 家并发 8–10）**。

---

## 3. 停止与保护条件

- 不得修改 `config/13_llm.json`、`data/research/company_profile_research_v1_20261123`（649 文件）及工作区既有 dirty 文件/行；
- 严禁在 `research/company_profile/core_skeleton.py` 或 `core_evidence_selection.py`（既有 dirty 文件）中新增改动；
- 所有临时测试文件严格写入 `/home/python/Quote/data/QuoteBak/company-profile-6hk-*`，交接前清理本人无用临时目录并报告释放空间。
