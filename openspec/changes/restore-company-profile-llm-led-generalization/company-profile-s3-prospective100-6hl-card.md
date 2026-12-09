# 公司画像 S3 固定 100 家全新未见新股同版本自动化验收任务卡（`6.HL`）

- **日期**：2026-12-09
- **授权依据**：2026-12-09 用户统一授权（例行冻结/发卡/B 实施由 A 推进、费用暂记 `unknown`、并发按每 provider ~20 规划并与本地 PDF 解析资源平衡）+ `6.HK` 阶段汇报后用户明确指令“非常好，启动后续工作”。
- **前置基线**：
  - `6.HJ`（S2 固定 20 家未见盲测）正式通过（`7deef7b6`：19/20 首遍可用、59/60=98.33% 核心召回、903/904=99.89% 准确、0 基准错、20/20 零失败）。
  - `6.HK`（S3 前置定向优化与并发寻优）正式通过（`540b63a5`：显式 `v5` 精确十进制/单位保真、6 列重述比较期折行表还原、4 家问题样本实测可计算非 null 率 0.0%→100.0% [248/248] 且 0 地区误标/0 基准错、`pdfium_native` `workers=4` 最优并行 151.07 页/秒、S3 托管批量执行器 `hosted_batch_runner.py` 并发 1–12 + 5s 错峰就绪）。
- **交付根目录**：`openspec/changes/restore-company-profile-llm-led-generalization/workpaper-s3-prospective100-20261209/`
- **统一临时目录**：强制遵循 `TMPDIR/TMP/TEMP/SQLITE_TMPDIR=/home/python/Quote/data/QuoteBak`（经 `scripts/quote_dev_env.sh` 启动），严禁写入 `/tmp`。
- **保护边界**：主研究目录 `data/research/company_profile_research_v1_20261123`（139 家 / 649 文件）、`config/13_llm.json`、全部历史成绩（`6.HJ`/`6.HK` 等）及工作区既有 dirty 文件/未跟踪文件保持不动；生产权限继续保持 **`not_authorized`**。

---

## 1. 固定 100 家全新未见样本配额与去重要求

依据 `docs/development/company_profile_acceptance_program.md` §2 及本地 2025 年报全量语料盘点（4,542 份严格未见有效 PDF）：

| 主分层 | 正式名额 | 有序候补 | 分层约束与透明说明 |
| --- | :---: | :---: | --- |
| `manufacturing`（制造） | 30 | ≥6 | 覆盖机械设备、电子、电力设备、基础化工、汽车、医药生物、轻工制造、有色金属、国防军工、家用电器、建筑材料、食品饮料、纺织服饰、钢铁等 |
| `services`（非金融服务） | 30 | ≥6 | 覆盖计算机、交通运输、商贸零售、环保、传媒、社会服务、通信、建筑装饰、公用事业、农林牧渔等非金融服务/运营类 |
| `financial`（金融） | 20 | ≥6 | 严格未见金融共 35 家，取 **6 银行（2 国有大行 + 1 股份制 + 3 农商行）+ 8 证券 + 6 多元金融（期货/信托/租赁/支付/金控）**；A 股 6 家纯保险集团均已出现在历史样本中（0 家未见纯保险），同 `6.HJ` 如实声明限定，不冒称保险覆盖 |
| `multiple_businesses`（综合/多业务） | 20 | ≥6 | 选取多元实业/产城+物流+制造/煤电+新能源+贸易/双主业控股型公司，在 A 角源参考冻结阶段对照原 PDF 确认多主业属性 |
| **合计** | **100** | **≥24** | **沪市 ≥30、深市 ≥30、北交所 ≥10（目标 SH 44 / SZ 42 / BJ 14）；申万一级行业 ≥15 个（目标 ≥22 个）** |

- **严格未见去重**：与 `openspec/`、`data/research/`、`data/checkpoints/`、`research.db` 全部 11 张画像表以及 `quotes.db.instrument_master_metadata` 全部别名映射交集为 **0**（0 重叠于历史 1,052 个已见身份，含主 139 家与 S2 20 家）。
- **源资产硬核验**：活跃非 ST/非退市、2025 年度完整生产态年报（`is_full_report=1`, `availability='local_valid'`, `integrity_status='valid'`, `signature_status='valid_pdf'`）、本地 PDF 存在且字节 `SHA256 == content_hash`。
- **固定分母铁律**：进入运行后每家公司计一次，失败/超时/未发布保留在 100 家分母，严禁换样或追加第 101 家。

---

## 2. 冻结处理版本与 S3 验收门槛（§5 & §5.1 完整自动流程口径）

- **唯一代码与策略快照**：当前已提交基线 `540b63a5`（`workpaper_metric_format_policy = source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling`、`v11`/`v19`、`semantic_boundary.v2`、`owner-binding v2`、`6 列重述比较期折行表还原`）。100 家全程同版冻结，中途不调参、不热修。
- **S3 通过标准（同时满足）**：
  1. **首发完全自动可用公司**：**≥90/100**（且四大主分层各自首发可用率 **≥80%**）；
  2. **补救后可用公司**：**≥95/100**（其余 ≤5 家明确限用/隔离及原因）；
  3. **首发核心宏观召回**：**≥95%**（四大主分层各自 **≥90%**，各适用视图 **≥90%**）；
  4. **首发已审唯一对象准确率**：**≥99%**（100 家三视图与核心/高风险对象全部核对原 PDF；补充对象按冻结种子每家抽审目标 20 条、总目标 2,000 条，不足 20 条则全查）；
  5. **已知底线错误外放**：**0**（发现即隔离并扩查同类受影响公司）；
  6. **交付一致性**：100 家 `query_export_fresh_equal=True`，并实证验证 **停止/续跑（Wave 1→Wave 2 断点续跑不重跑已完成公司）** 与 **同版本重复更新不产生重复写入**；
  7. **补救成本**：人工补救 ≤10 家、每家额外活跃人工补救 ≤30 分钟；
  8. **工程与资源透明**：单列冷/热 PDF 预解析耗时、墙钟总耗时、单公司 P50/P90、吞吐（家/小时）、物理请求、保守与实报 token（推理/缓存分列），费用记 `unknown`。

---

## 3. 执行架构、预算上限与两段式门禁（Gate）

- **本地 PDF 并行预解析**：复用 `hosted_batch_runner.py preparse --pdf-workers 4`（`6.HK2` 实测最优平衡点：151.07 页/秒、~1.10 GB RSS，100 份约 2.4 分钟），完全与远端模型并发解耦。
- **单公司硬上限**（沿用 `6.HJ`/`6.HK3` 成熟包络）：`18,000s` 墙钟 / `15,000,000` 保守 token / `35` 物理请求（含最多 `8` 次恢复，单逻辑步最多 `1` 次恢复 / `2,700s`）。
- **整组 100 家硬上限**：
  - 组墙钟上限：`108,000s`（30 小时；并发 8–10 预计实际 **5–7 小时**）；
  - 组保守 token 上限：`1,500,000,000`（预计实际 ~4,500–5,500 万，占上限 ~3.5%）；
  - 组物理请求上限：`3,500`（预计实际 ~1,250–1,400 次，占上限 ~40%）；
  - 组最大恢复次数：`800`；费用：`unknown`。
- **两段式托管执行门禁**：
  - **Wave 1（首波 8 家，四层各 2 家，`--max-in-flight 8 --launch-stagger-seconds 5.0`）**：验证 0 限流风暴、0 环境崩溃、8/8（或至少 7/8 且无系统性故障）`success=True`、`query_export_fresh_equal=True`、`v5` 可计算指标覆盖正常。
  - **Wave 2（剩余 92 家，同一封存 runtime 续跑，`--max-in-flight 10 --launch-stagger-seconds 5.0`，若 Wave 1 出现任何 429/退避则保持 `8`）**：直接实证 S3 要求的**停止/续跑不重跑已完成公司**；每完成 20 家（20/40/60/80/100）形成检查点，全程通过显式 `schedule` 定时巡检。
- **止损条件**：若确认失败/无法交付公司数达到 **11 家**（使首发 ≥90/100 理论上限失效）或出现不可恢复的供应商/环境故障，立即止损停止未派发名额并保留已完成样本与固定 100 分母。

---

## 4. A/B 分工与顺序任务

1. **`6.HL1`（B 角独立子代理，严格 0 联网、0 模型调用、0 读 PDF 语义内容）**：
   - 编写并执行 `workpaper-s3-prospective100-20261209/source/prepare_s3_sources.py`：仅读本地 DB 元数据与 PDF SHA256，生成并核验 100 家正式名单 + 24 家有序候补的 `cohort.json`、`qualification.json`（确认 0 重叠、配额/交易所/行业全部满足、100+24 PDF SHA256 全部一致）。
   - 使用 `hosted_batch_runner.py preparse --pdf-workers 4`（或等效调用现有权威 `pdfium_native` 解析器）对 100 家正式 PDF 执行并行本地预解析，输出 `source/cache-index.json`（含页数、耗时、RSS、0 错误）。
   - 离线验证 S3 新增的两项交付一致性不变量并写入 `engineering/s3-consistency-proof.json`（0 模型调用）：
     1. 托管批量执行器 **停止/续跑（stop/resume）**：第一段只跑前 2 家 mock、第二段同一 runtime 跑全部 4 家，证明前 2 家跳过不重发、后 2 家补齐、最终 4/4 `query_export_fresh_equal=True`；
     2. 权威写入器 **同版本重复更新幂等不重复写入**：同一公司同一 `document_version`/`processing_identity` 重复发布/写入，验证事实数/记录数/文件哈希不膨胀、无重复条目。
   - 若为支持两段式 `--only-instruments` 或 `--max-companies` 续跑需对 `hosted_batch_runner.py` 做最小增量补充，须附 0 ruff 错误与离线单测证明；不得改动 `research/company_profile/` 业务语义逻辑（保持 `540b63a5` 业务版本不动）。
   - 清理本人全部 `QuoteBak/company-profile-6hl-*` 临时目录，输出 `engineering/b-handoff.md`。
2. **`6.HL2`（A 角）**：独立审核 B 的 `cohort.json`/`qualification.json`/`cache-index.json`/`s3-consistency-proof.json`，独立阅读 100 家原生 PDF 缓存冻结 300 项独立核心参考（`reference-freeze.json`，绝不送给模型），封存 100 家运行快照（`hosted_batch_runner.py seal`）。
3. **`6.HL3`（A 角，获准联网环境）**：执行 Wave 1（8 家门禁）→ 核验通过后原封存续跑 Wave 2（92 家），每 15–20 分钟挂 `schedule` 定时器巡检 20/40/60/80/100 检查点。
4. **`6.HL4`（A 角独立审核）**：对照原 PDF 核查全部 100 家核心 300 问、高风险对象与冻结种子补充抽样（目标 2,000 条），核算质量/资源/一致性指标，形成 `quality-summary.json`、`resources.json`、`result.md`。
5. **`6.HL5`（A 角收口）**：唯一归档原始执行证据、清理本轮 `QuoteBak` 临时目录、核验保护项完好、更新验收/交付/任务文档、孤立 Git 提交推送并向用户汇报 S3 最终裁决。
