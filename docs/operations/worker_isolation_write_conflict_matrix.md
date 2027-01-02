# Worker-Loop Isolation 写冲突矩阵与回滚手册 (Stage 4B / ARCH-20)

本文档记录 Quote 调度器 **全部 32 个已启用自动任务** (`enabled: true` 且 `manual_only: false`) 迁入独立 Worker 事件循环 (`parameters.run_on_main_loop: false`) 后的 **32 任务 × 7 SQLite 数据库** 写冲突矩阵、分批发布顺序、单写者串行化约束与单任务回滚 SOP。

相关配置与代码入口：
- 调度配置：`config/05_scheduler.json`（`worker_isolation.default_run_on_main_loop` 保持 `true`，用于未验证手工任务的安全默认值与单任务回退逃生舱）
- 数据库注册：`config/04_database.json`
- 调度器与托管提交 / 优雅停机：`scheduler/scheduler.py`
- 协作式取消与进度检查点：`utils/worker_context.py`（`yield_checkpoint`）
- 适配器检查点：`scheduler/adapters/{quotes,corporate_actions,market_data,research,operations}.py`

---

## 1. 矩阵图例

- **`W`**：主写入目标（Single-Writer Owner，采用 WAL + 事务边界 + `max_instances=1`）
- **`R`**：只读访问（不产生写锁冲突）
- **`S`**：非破坏性备份快照读取（SQLite backup API）
- **`-`**：不直接访问该数据库

7 个按域隔离的 SQLite 数据库（来自 `config/04_database.json`）：
1. `quotes.db`：行情、交易日历、主数据、公司行为、复权因子与缺口修复
2. `research.db`：行业分类/指数分析、年报资产元数据、研究快照
3. `financials.db`：财务公告披露、股东摘要与行业财务补充
4. `valuation.db`：估值输入（股本/市值）与估值历史序列
5. `interests.db`：无风险利率及多期限国债/AAA中短票收益率曲线、PIT 中国宏观景气度序列
6. `futures.db`：商品期货日线/连续序列及特殊商品价格、产业指标与政策治理
7. `fx.db`：外汇主数据、交易日历、汇率观测与衍生序列

---

## 2. 32 自动任务 × 7 SQLite 数据库写冲突矩阵

### Batch 1：低风险运维、健康检查、备份、日历、利率与宏观（7 个任务）

| # | `job_id` | Trigger (Asia/Shanghai) | `max_runtime_s` | `quotes` | `research` | `financials` | `valuation` | `interests` | `futures` | `fx` | `yield_checkpoint` 覆盖 |
|---:|---|---|---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| 1 | `system_health_check` | interval 1h | 120 | R | - | - | - | - | - | - | `operations.py`（状态检查/源修复/资源/孤儿/TG） |
| 2 | `market_dependency_version_check` | cron `* 12:00` | 120 | R | - | - | - | - | - | - | 短任务（单步外部依赖版本探测） |
| 3 | `cache_warm_up` | cron `* 08:20` | default | R | - | - | - | - | - | - | 短任务（缓存预热，无写库） |
| 4 | `database_backup` | cron `mon 01:15` | default | S | S | S | S | S | S | S | `operations.py`（启动/单库完成回调/结束） |
| 5 | `trading_calendar_update` | cron `day=1 01:00` | default | W | - | - | - | - | - | - | 短任务（月度交易日历增量更新） |
| 6 | `risk_free_rate_sync` *(+ Wave 2)* | cron `mon-fri 17:30` | default | - | - | - | - | W | - | - | `market_data.py`（同步前后，含 `include_multi_tenor: true` 多期限国债/AAA曲线） |
| 32 | `macro_prosperity_sync` *(Wave 2)* | cron `sat 10:30` | 1800 | - | - | - | - | W | - | - | `market_data.py`（同步前后，NBS/PBoC 8 项 PIT 宏观景气度序列） |

### Batch 2：研究、财务披露、估值与垂直市场（17 个任务）

| # | `job_id` | Trigger (Asia/Shanghai) | `max_runtime_s` | `quotes` | `research` | `financials` | `valuation` | `interests` | `futures` | `fx` | `yield_checkpoint` 覆盖 |
|---:|---|---|---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| 7 | `shareholder_incremental_sync` *(Stage 4A)* | cron `* 06:30` | 7200 | R | - | W | - | - | - | - | `research/shareholder_sync.py`（既有） |
| 8 | `shareholder_reconciliation_sync` *(Stage 4A)* | cron `sat 12:30` | 18000 | R | - | W | - | - | - | - | `research/shareholder_sync.py`（既有） |
| 9 | `financial_disclosure_incremental_sync` *(Stage 4A)* | cron `* 21:45` | 14400 | R | - | W | - | - | - | - | `research/financial_disclosure_incremental_sync.py`（既有） |
| 10 | `financial_disclosure_reconciliation_sync` *(Stage 4A + Wave 1)* | cron `sun 09:30` | 18000 | R | R | W | - | - | - | - | `financial_disclosure_incremental_sync.py` + `financials_disclosure.py`（监管 PDF 补齐 `sync_regulatory_pdfs`） |
| 11 | `industry_standard_sync` *(+ Wave 1)* | cron `* 19:15` | 7200 | R | W | - | - | - | R | - | `research.py`（同步前后 + V3 商品敞口桥接 `sync_commodity_exposures`） |
| 12 | `industry_index_analysis_sync` | cron `mon-fri 10:45` | 3600 | - | W | - | - | - | - | - | `research.py`（同步前后） |
| 13 | `annual_report_asset_daily_update` | cron `mon-sun 00:15` | default | R | W | - | - | - | - | - | 独立适配器 `research_company.py`（后续可下沉） |
| 31 | `company_profile_annual_batch_sync` *(Phase 2 M5)* | cron `mon-sun 01:30` | 864000 | R | R | - | - | - | - | - | `batch_runner.py`（子进程隔离 + `yield_checkpoint` + 跨进程 Plan A `flock`） |
| 14 | `valuation_input_sync` | cron `mon-fri 23:00` | 7200 | R | - | R | W | - | - | - | 独立适配器 `financials_disclosure.py`（后续可下沉） |
| 15 | `valuation_history_rebuild` | cron `tue-sat 04:45` | 7200 | R | - | R | W | - | - | - | 独立适配器 `financials_disclosure.py`（后续可下沉） |
| 16 | `valuation_history_weekly_reconcile` | cron `sat 05:45` | 14400 | R | - | R | W | - | - | - | 独立适配器 `financials_disclosure.py`（后续可下沉） |
| 17 | `fx_rate_sync` | cron `mon-fri 10:45` | 1800 | - | - | - | - | - | - | W | `market_data.py`（同步前后） |
| 18 | `futures_market_data_sync` | cron `mon-fri 21:30` | 7200 | - | - | - | - | - | W | - | 独立适配器 `market_data_futures.py`（后续可下沉） |
| 19 | `special_commodity_overseas_daily_price_sync` | cron `tue-sat 08:00` | 3600 | - | - | - | - | - | W | - | `market_data.py`（共享观测同步前后） |
| 20 | `special_commodity_domestic_spot_price_sync` | cron `mon-fri 22:30` | 3600 | - | - | - | - | - | W | - | `market_data.py`（共享观测同步前后） |
| 21 | `special_commodity_industrial_indicator_sync` | cron `mon-fri 16:30` | 1800 | - | - | - | - | - | W | - | `market_data.py`（逐 `scope_run` 循环边界） |
| 22 | `special_commodity_international_monthly_price_sync` | cron `day=10,20 08:40` | 1800 | - | - | - | - | - | W | - | `market_data.py`（共享观测同步前后） |
| 23 | `special_commodity_policy_governance_sync` | cron `day=15 09:10` | 1800 | - | - | - | - | - | W | - | `market_data.py`（政策发现前后） |

> 注：任务 7–10 在 Stage 4A 已设置 `run_on_main_loop: false`；任务 1–6 与 11–30 共 26 个任务在 Stage 4B 迁入 Worker 循环。

### Batch 3：核心股票行情、维护与公司行为（7 个任务）

| # | `job_id` | Trigger (Asia/Shanghai) | `max_runtime_s` | `quotes` | `research` | `financials` | `valuation` | `interests` | `futures` | `fx` | `yield_checkpoint` 覆盖 |
|---:|---|---|---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| 24 | `hk_daily_data_update` | cron `mon-fri 17:30` | 7200 | W | - | - | - | - | - | - | `quotes.py`（入口 + 委托 `daily_data_update`） |
| 25 | `daily_data_update` *(+ Wave 1/2)* | cron `mon-fri 20:00` | 21600 | W | - | - | - | - | - | - | `quotes.py`（逐交易所日历/更新前后 + 派生涨跌停 `sync_derived_price_limits`；BSE 指数路由 `tencent -> akshare`） |
| 26 | `a_share_cninfo_corporate_action_daily_sync` | cron `tue-sat 03:30` | 21600 | W | - | - | - | - | - | - | 独立适配器 `corporate_actions_cninfo.py`（后续可下沉） |
| 27 | `a_share_tdx_corporate_action_weekly_full_refresh` | cron `sun 07:15` | 21600 | W | - | - | - | - | - | - | `corporate_actions.py`（回补前后及投影前） |
| 28 | `weekly_data_maintenance` *(+ Wave 1/2)* | cron `sun 02:00` | 18000 | W | R | - | - | - | - | - | `quotes.py`（缓存/日志/因子/ST区间/CSIndex成分股权重 `sync_csindex_constituents`/校验/优化阶段间） |
| 29 | `find_gap_and_repair` | cron `sun 15:00` | 14400 | W | - | - | - | - | - | - | `quotes.py`（修复服务调用前后） |
| 30 | `monthly_data_integrity_check` | cron `day=2 11:00` | default | W | - | - | - | - | - | - | `quotes.py`（逐缺口修复循环边界） |

> 总计：Batch 1 (7) + Batch 2 (18) + Batch 3 (7) = **32 个已启用自动任务**。

> **说明（Wave 2 公开/官方网络研究数据并轨与零冲突调度）**：
> - `#6 risk_free_rate_sync` (`include_multi_tenor: true`, `lookback_days: 30`)：单次 `bond_zh_us_yield_em` 拉取 `2Y`/`5Y`/`10Y`/`30Y` 国债，并分片调用 `bond_china_yield` 拉取 `1Y`/`3Y` 国债与 `3Y`/`5Y` AAA 中短票，仅写入已持有的 `interests.db::risk_free_rate_*`。
> - `#25 daily_data_update`：通过 `config/03_data.json` 将 `routing.daily.BSE.index` 调整为 `["tencent", "akshare"]`，复用既有工作日日更链路持续刷新 `899050.BJ`，无新增定时任务。
> - `#28 weekly_data_maintenance` (`sync_csindex_constituents: true`)：按 `config/market_benchmarks.json` 刷新 `000852.SH` 官方 CSIndex 成分股与权重快照，仅写入已持有的 `quotes.db::index_composition_*`，失败隔离不影响核心维护。
> - `#32 macro_prosperity_sync` (`cron sat 10:30`, `run_on_main_loop: false`)：唯一新增自动任务，仅写入 `interests.db::{macro_prosperity_series, macro_prosperity_observations}`，与 `#6 risk_free_rate_sync` (`mon-fri 17:30`) 时间窗口完全错开，**零 `interests.db` 写冲突**。

> **说明（Wave 1 本地研究数据并轨，无新增独立定时任务、无新增写冲突）**：
> - `#10 financial_disclosure_reconciliation_sync` (`sync_regulatory_pdfs: true`)：只读 `research.db::industry_memberships` 与本地年报资产，仅写入已持有的 `financials.db::financial_numeric_facts`（银行/保险/券商监管指标离线提取，幂等跳过已落库记录）。
> - `#11 industry_standard_sync` (`sync_commodity_exposures: true`)：只读本地 Phase 1 V3 `company_profile_read_index.sqlite3` 与 `futures.db` 目录，仅写入已持有的 `research.db::company_commodity_exposures`（不覆盖 `review_status='approved'` 行，索引未变时通过 `data_change_log` 水位快速跳过）。
> - `#25 daily_data_update` (`sync_derived_price_limits: true`)：仅写入已持有的 `quotes.db::daily_price_limit_revisions`（按当日行情派生 A 股板制涨跌停，`availability_quality='rule_derived_from_local_quotes'`，保持 `config/backtest_data_rollout.json` 旧门控 `enabled: false` 不变）。
> - `#28 weekly_data_maintenance` (`sync_security_state_intervals: true`)：只读 `research.db::{announcement_audit, official_announcements}`，仅写入已持有的 `quotes.db::{security_state_current_observations, security_state_events, security_state_interval_revisions}`。

> **说明（`#31 company_profile_annual_batch_sync`）**：对 `quotes.db` / `research.db` 严格只读（`?mode=ro` + `PRAGMA query_only=ON`），仅写入独立研究目录 `data/research/company_profile_research_v1_20261123`（及衍生只读索引 `company_profile_read_index.sqlite3`、`company_profile_evolution.v1`）；与 `00:15` `annual_report_asset_daily_update` 错峰 75 分钟、与周一 `01:15` `database_backup` 错峰 15 分钟。除 APScheduler `max_instances=1` 外，非只读运行（非 `dry_run` 且非 `triage_only`）强制持有操作系统级非阻塞排他文件锁 `output_root/.company_profile_batch.lock`（Plan A：跨进程或 `t+1` 重叠时立即返回 `skipped_already_running` 并发送 Telegram 提醒，绝不并发抢写或覆盖 `batch_progress.json`）。

---

## 3. 单写者串行化与并发重叠说明

1. **按任务去重与实例上限**：
   - 全部 32 个自动任务均配置 `max_instances: 1`。
   - 通过 `TaskScheduler.submit_managed_job(job_id, ..., deduplicate=True)` 提交的任务，若在 `_managed_runs`、`_worker_runs` 或 `running_tasks` 中已存在活跃实例，会直接返回 `{"accepted": False, "status": "already_running", ...}`，避免并发双写。
2. **同时刻跨库并发（无写冲突）**：
   - `17:30 mon-fri`：`hk_daily_data_update` (`W: quotes.db`) 与 `risk_free_rate_sync` (`W: interests.db`) **写不同库**，可安全并行。
   - `10:45 mon-fri`：`industry_index_analysis_sync` (`W: research.db`) 与 `fx_rate_sync` (`W: fx.db`) **写不同库**，可安全并行。
3. **同库错峰与潜在尾部重叠**：
   - `quotes.db`：工作日 `17:30` (HK) / `20:00` (A股) / `03:30` (CnInfo CA)；周日 `02:00` (周维护) / `07:15` (TDX 全量) / `15:00` (缺口修复)。若 `weekly_data_maintenance` 或 `a_share_cninfo_corporate_action_daily_sync` 超时拖尾，应优先关注锁等待日志。
   - `interests.db`：工作日 `17:30` (`risk_free_rate_sync`) 与周六 `10:30` (`macro_prosperity_sync`) 完全错开，零写冲突。
   - `financials.db`：日常 `21:45` 与 `06:30` 错开；周末周六 `12:30` 与周日 `09:30` 错开。
   - `valuation.db`：工作日 `23:00` 输入同步、`tue-sat 04:45` 重建、`sat 05:45` 周校验，均按写入先后错峰。
   - `futures.db`：`futures_market_data_sync` (`mon-fri 21:30`, `max_runtime=7200s`) 与 `special_commodity_domestic_spot_price_sync` (`mon-fri 22:30`, `max_runtime=3600s`) 存在 1 小时窗口重叠；两者写入独立表族且 `futures.db` 开启 WAL + `busy_timeout_ms=30000` 串行化短事务。若持续观察到 `database is locked`，可将 `special_commodity_domestic_spot_price_sync` 后移至 `23:45`。
   - `database_backup` (`mon 01:15`)：仅通过 SQLite backup API 读取快照 (`S`)，在周一凌晨低写入窗口运行，不阻塞只读 API。
4. **优雅停机与事务完整性**：
   - 收到 `SIGTERM` 或调用 `await scheduler.stop()` / `shutdown_worker_runs(grace_seconds=...)` 时，调度器会向所有活跃 worker 注入取消并在 `worker_isolation.shutdown_grace_seconds`（默认 `30s`）内等待协作式退出；
   - 已落库的事务保持原子提交，未完成候选在下一个 `yield_checkpoint` 中断并回滚，下次运行可幂等续跑。

---

## 4. 单任务回滚 SOP（`run_on_main_loop=true` 逃生舱）

当某个已迁移任务出现异常线程亲和性问题、不可取消阻塞或主/工作循环切换回归时，按以下最小范围回滚，无需整体回退：

### 4.1 临时止血（运行时覆盖，立即生效）

1. 查询并取消当前异常运行：
   - 托管提交运行：调用 `scheduler.cancel_managed_run(run_id)`；
   - 调度触发或直接运行：调用 `scheduler.request_stop_job("<job_id>")`。
2. 确认活跃快照清空：`scheduler.get_worker_run_snapshots()` 中不再包含该 `<job_id>`。
3. 使用单次运行参数临时切回主循环验证：
   ```json
   {
     "run_on_main_loop": true
   }
   ```
   调度器优先级为：**显式运行参数 `parameters.run_on_main_loop` > 任务配置 `job.parameters.run_on_main_loop` > 全局默认 `worker_isolation.default_run_on_main_loop`**。

### 4.2 持久化单任务回退（仅影响目标任务）

1. 编辑 `config/05_scheduler.json`，将目标 `<job_id>` 的 `parameters.run_on_main_loop` 从 `false` 改为 `true`（**不要**修改其它 29 个任务）。
2. 执行 `python main.py config-check` 校验 JSON 与 schema。
3. 重载配置或按静默窗口重启调度器（见 `docs/operations/deployment_topology_runbook.md`）。
4. 观察一次完整运行：
   - 确认日志无 worker 线程异常/死锁；
   - 确认 API 主循环延迟 P95 < 500ms（如该任务在主循环引发阻塞，应优先补 `yield_checkpoint` 或拆分同步 I/O，而非长期驻留主循环）。
5. 根因修复并补回归测试后，将该任务 `parameters.run_on_main_loop` 改回 `false` 重新上线。
