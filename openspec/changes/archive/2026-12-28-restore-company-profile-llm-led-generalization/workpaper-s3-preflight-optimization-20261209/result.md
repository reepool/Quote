# 公司画像 S3 前置定向优化与并发寻优验收报告（`6.HK`）

- **任务卡**：`6.HK`（[company-profile-s3-preflight-optimization-6hk-card.md](file:///home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/company-profile-s3-preflight-optimization-6hk-card.md)）
- **审核结论**：**PASS 6.HK（全部 3 项 S2 暴露工程问题收口验证通过，具备启动 S3 100 家全新未见新股验收的工程条件）**
- **历史成绩与生产边界**：`6.HJ`（S2）历史成绩（19/20、59/60、903/904=99.89%）、主研究目录（139 家 / 649 文件）、`config/13_llm.json` 及工作区既有 dirty 改动均保持不动；生产权限仍为 `not_authorized`。
- **原始证据归档**：[original-execution-evidence.tar.gz](file:///home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/execution/original-execution-evidence.tar.gz)（SHA256 见 [original-evidence-index.json](file:///home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/execution/original-evidence-index.json)）。

---

## 1. 三项定向改进与实测验证结果

### 1.1 `6.HK1`：显式 `v5` 指标保真与提示规范化 + 6 列追溯调整跨行折行表识别
- **权威代码改动（6 文件，0 ruff 错误，100% 保持 `v1..v4` 向后兼容）**：
  - [workpaper_metric_format.py](file:///home/python/Quote/research/company_profile/workpaper_metric_format.py)：新增显式 `EXACT_DECIMAL_METRIC_FORMAT_POLICY`（`v5`），在零推断前提下对精确单数值（情形 A 省 `value`、情形 B 同时省 `value`/`unit` 且尾部带无歧义金额/百分号单位）规范化提取纯十进制 `value` 与 `unit`，仍强制通过严格源核验；非精确/近似/方向/括号/分号多值指标沿用 `v4`。
  - [workpaper.py](file:///home/python/Quote/research/company_profile/workpaper.py)：`_wrapped_table_cells` 增补 A 股百亿/千亿公司常见的 6 列比较期财务摘要表跨行折行识别（如 `100,822,903,51` + `2.12` 与 `93,037,413,551` + `.56`），严格要求比较期多年度表头、显式行标签/表头金额单位、1 对 1 列界匹配与合法 2 位小数金额，杜绝无关跨行整数误拼。
  - [workpaper_llm.py](file:///home/python/Quote/research/company_profile/workpaper_llm.py)、[workpaper_review.py](file:///home/python/Quote/research/company_profile/workpaper_review.py)、[task_entry.py](file:///home/python/Quote/research/company_profile/task_entry.py)、[http_tasks.py](file:///home/python/Quote/research/company_profile/http_tasks.py)：仅在显式启用 `v5` 时追加精确数值/单位与地区/销售模式切片 `subject_scope="unclear"` 提示，并打通 v2 任务计划与 HTTP 状态回显。
- **单元测试与回归**：
  - [test_company_profile_6hk_metric_v5.py](file:///home/python/Quote/tests/unit/test_research/test_company_profile_6hk_metric_v5.py)（21/21）+ `test_company_profile_workpaper_source_cells.py`（157/157）：**178 passed, 0 failed**；
  - `6h*` 全套回归（`6hf/6hg/6hh/6hi/6hk`）：**60 passed, 0 failed**。
- **5 家 S2 归档回执零模型离线回放**（[offline-replay-summary.json](file:///home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/offline-replay-summary.json)）：
  - `v4` `0/195（0.0%）` → `v5` **`217/221（98.19%）`** 可计算非 null 值（`+217` 非 null 指标、`+6` 挽回数值事实；`000425.SZ` `sm-01`/`sm-02` 均完整挽回）。

### 1.2 `6.HK2`：本地 PDF 并行解析压测与 S3 托管批量执行器
- **本地 `pdfium_native` 并行解析压测**（[pdf-parse-benchmark.json](file:///home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/pdf-parse-benchmark.json)，20 份年报 / 4,277 页，16 核 32G 宿主机，0 错误）：
  - `workers=1`：87.15s（49.08 页/秒，637 MB RSS）
  - `workers=2`：48.78s（87.69 页/秒，1.79x，802 MB RSS）
  - **`workers=4`（推荐平衡点）**：**28.31s（151.07 页/秒，3.08x 加速，1.10 GB RSS，loadavg 5.59）** → 推算 S3 100 份年报仅需 **~2.4 分钟**，全市场 5,400 份仅需 **~2.1 小时**
  - `workers=8`：22.60s（189.21 页/秒，效率降至 48.2%，loadavg 11.25，边际收益递减）
- **S3 可复用托管批量执行器**（[hosted_batch_runner.py](file:///home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/engineering/hosted_batch_runner.py)，0 ruff 错误）：
  - 支持 `preparse --pdf-workers 4`、`--max-in-flight 1..12`、`--launch-stagger-seconds 5.0`（错峰启动防 10 RPM 限流冲击）、`v5` 封存与离线 `inspect`；
  - 12-mock 并发证明（[runner-readiness-proof.json](file:///home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/engineering/runner-readiness-proof.json)）：`--max-in-flight 10` 下 12/12 完成、`peak_in_flight=10`、`status.json` 节流写盘、`all_query_export_fresh_equal=True`。

### 1.3 `6.HK3`：4 家诊断样本 `v5` 真实联网复验（隔离运行，不改 S2 历史分）
详细见 [live-diagnostic-summary.json](file:///home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-preflight-optimization-20261209/live-diagnostic-summary.json)。

- **运行概况**：`seal_sha256=362d55af...`，4/4 `success=True`，0 失败，0 recoveries，4/4 `query_export_fresh_equal=True`，并发 4（错峰 5.08s）耗时 **2,652.94 秒（44.2 分钟）**，53 次物理请求，1,907,610 保守 token（费用 `unknown`）。
- **前后对比（S2 `v4` 历史基线 vs `6.HK3` `v5` 实测）**：

| 公司 | S2 `v4` 可计算指标 | `6.HK3` `v5` 可计算指标 | 事实数 / 核心条件 | 地区口径错 / 基准错 | 关键改善 |
|---|---:|---:|:---:|:---:|---|
| `000425.SZ` 徐工机械 | 0 / 0（22 数值隔离，C2 缺） | **86 / 86（100.0%）** | 60 / **3/3** | 0 / 0 | 总营收 1,008.23 亿 + 7 大产品分部收入/占比/负增减 + 境内外切片（标 `unclear`）+ 担保余额与营收隔离全部精准落盘 |
| `000400.SZ` 许继电气 | 0 / 27（0.0%，1 地区口径错） | **77 / 77（100.0%）** | 59 / **3/3** | **0** / 0 | 6 大业务分部 + 直销/分地区切片全部标 `unclear`，唯一 S2 结构错归零 |
| `920069.BJ` 普昂医疗 | 0 / 41（0.0%） | **31 / 31（100.0%）** | 37 / **3/3** | 0 / 0 | 全部结构化数值由 `null` 转为精确可计算十进制值 |
| `002939.SZ` 长城证券 | 0 / 53（0.0%） | **54 / 54（100.0%）** | 37 / **3/3** | 0 / 0 | 利润表/分部/净资本/不含代理款总负债 641.11 亿全部精确可计算 |
| **合计（4 家）** | **0 / 121（0.0%）** | **248 / 248（100.0%）** | **193 / 12/12** | **0 / 0** | **从 0.0% 跃升至 100.0%，4/4 可用、0 基准错** |

---

## 2. 下一步：`6.HL`（S3 100 家全新未见新股规模化盲测验收）
- 采用已验证的 `v5` 封板版本 + `hosted_batch_runner.py`；
- 本地 PDF 预解析使用 `preparse --pdf-workers 4`（100 份约 ~2.4 分钟）；
- 联网执行采用 **先首波 8 家 gate（`--max-in-flight 8 --launch-stagger-seconds 5.0`）** → A 抽核工程零故障与质量无漂移 → 放行余 92 家（`--max-in-flight 8..10`），预计 100 家总窗口约 **5–7 小时**。
