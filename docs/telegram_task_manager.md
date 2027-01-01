# Telegram 任务管理器文档

## 📖 概述

Quote System 提供了功能完整的 Telegram 机器人任务管理界面，允许用户通过 Telegram 实时监控和管理系统的定时任务。该管理器支持智能时间显示、任务控制、配置热重载等高级功能。

## 🚀 功能特性

### ✨ 核心功能
- **实时任务监控** - 查看所有定时任务的状态和下次执行时间
- **智能时间显示** - 根据时间差自动选择最佳显示格式
- **任务控制** - 启用/禁用/暂停/恢复任务
- **数据补充** - 指定日期补充缺失的历史数据
- **配置热重载** - 运行时动态更新任务配置无需重启
- **受控服务重启** - 管理员二次确认后重启固定 systemd 服务
- **权限管理** - 基于用户ID的访问控制
- **实时通知** - 任务执行状态和系统告警通知

### 🤖 智能时间显示
系统根据时间差自动选择最合适的显示格式：

| 时间差 | 显示格式 | 示例 |
|--------|----------|------|
| < 1小时 | "X分钟后" | "15分钟后" |
| < 24小时 | "今天 HH:MM" | "今天 20:00" |
| < 7天 | "周一 HH:MM" | "周一 14:00" |
| ≥ 7天 | "MM-DD HH:MM" | "10-25 14:00" |

## 🔧 配置设置

### Telegram 配置
在 `config/02_tg.json`（模板见 `config/02_tg.json.example`）中配置 Telegram 机器人。**密钥字段**（`api_id`、`api_hash`、`bot_token`）及授权列表应严格通过 `.env` / 规范环境变量 `QUOTE_TELEGRAM_*`（如 `QUOTE_TELEGRAM_API_ID`、`QUOTE_TELEGRAM_API_HASH`、`QUOTE_TELEGRAM_BOT_TOKEN`、`QUOTE_TELEGRAM_CHAT_IDS`）注入，禁止将明文密钥提交至版本控制：

```json
{
  "telegram_config": {
    "enabled": true,
    "api_id": "your_api_id",
    "api_hash": "your_api_hash",
    "bot_token": "your_bot_token",
    "chat_id": ["471105519"],
    "session_name": "MsgBot",
    "connection_retries": 3,
    "retry_delay": 5,
    "auto_reconnect": true,
    "timeout": 30,
    "ops": {
      "service_restart": {
        "enabled": false,
        "mode": "self_exit",
        "service_name": "quote-system.service",
        "systemctl_path": "systemctl",
        "use_sudo": false,
        "delay_seconds": 2,
        "timeout_seconds": 15,
        "exit_code": 1
      }
    },
    "intervals": {
      "tg_msg_retry_interval": 3,
      "tg_msg_retry_times": 5,
      "tg_connect_timeout": 30,
      "tg_auto_reconnect": true,
      "tg_max_reconnect_attempts": 5,
      "tg_reconnect_delay": 10
    }
  }
}
```

### 权限配置
系统只允许配置文件中指定的 `chat_id` 访问任务管理功能。

### 服务重启配置

Telegram 服务重启入口默认关闭；推荐使用 `self_exit` 模式：机器人先发送确认消息，然后当前 Python 进程以非 0 退出码退出，由 systemd 的 `Restart=on-failure` 自动拉起服务。该模式不依赖 `sudo`，适合启用了 `NoNewPrivileges` 的服务进程。

```json
{
  "telegram_config": {
    "ops": {
      "service_restart": {
        "enabled": true,
        "mode": "self_exit",
        "service_name": "quote-system.service",
        "systemctl_path": "systemctl",
        "use_sudo": false,
        "delay_seconds": 2,
        "timeout_seconds": 15,
        "exit_code": 1
      }
    }
  }
}
```

`self_exit` 模式要求 systemd unit 具备自动拉起策略，例如：

```text
Restart=on-failure
RestartSec=10s
```

如果确实需要让机器人直接调用 systemd，可将 `mode` 设为 `systemctl`；此时仍只允许重启配置中的固定服务，不支持从 Telegram 传入任意命令。如果运行 `quote-system.service` 的用户没有 systemd restart 权限，将 `use_sudo` 设为 `true`，并在 sudoers 中只放行固定命令，例如：

```text
quoteuser ALL=NOPASSWD: /bin/systemctl restart quote-system.service
```

不要授予通配符 systemctl 权限，也不要把任意 shell 命令接入 Telegram。

## 📱 使用指南

### 启动任务管理器

```bash
# 启动完整系统（包含任务管理器）
python3 main.py full --host 0.0.0.0 --port 8000

# 或分别启动调度器和API服务
python3 main.py scheduler
python3 main.py api --host 0.0.0.0 --port 8000
```

### 可用命令

#### 基础命令
- `/start` - 显示主菜单和帮助信息
- `/help` - 显示帮助信息

#### 任务管理命令
- `/status` - 查看所有任务状态和下次执行时间
- `/detail <task_id>` - 查看指定任务的详细信息
- `/reload_config` - 热重载配置文件
- `/restart_system` - 显示重启确认提示
- `/restart_system confirm` - 重启配置中的固定 systemd 服务

#### 任务控制命令
- `/run <task_id>` - 立即执行指定任务
- `/stop` - 列出当前在 worker 事件循环上运行中的任务（含 run_id、阶段、耗时）
- `/stop <task_id>` - 请求停止运行中的任务实例；取消在任务下一个 await 检查点生效（默认 ≤30s，取决于当前阶段批次粒度），并推送停止通知。主循环上运行的任务（隔离未启用或显式豁免）不受 `/stop` 支持，回复中将说明
- `/run <task_id> key=value` - 携带运行参数；未覆盖的键仍继承任务配置 `parameters` 默认值（含 `max_runtime_seconds` 与 `run_on_main_loop`），显式传入的键优先生效
- `/run daily_data_update <日期>` - 以补数据模式执行每日更新（跳过交易日检查）
- `/run shareholder_shadow_sync` - 手工执行股东摘要全量刷新，刷新本地 `shareholder_snapshots`
- `/run shareholder_reconciliation_sync` - 立即执行股东摘要周期复核与补足，全量读取后只写变化或本地缺失/覆盖不完整标的
- `/run shareholder_incremental_sync` - 立即执行股东摘要每日增量检查，公告驱动且有变化才写入
- `/run financial_l1_full_import` - 手工执行财务 L1 本地核心层全量导入或补处理，写入 `data/financials.db`
- `/run financial_disclosure_incremental_sync` - 手工执行财务公告驱动增量检查，按定期报告公告候选定向补处理
- `/run financial_disclosure_reconciliation_sync` - 手工执行财务周度对账修复，补缺失或变化的财务报告期
- `/run risk_free_rate_sync` - 手工执行无风险利率序列同步（中国 10Y 国债收益率，全量拉取+幂等 upsert，写入 `data/interests.db`）；也在周一至周五 `17:30` 自动运行
- `/run a_share_stock_master_sync` - 手工执行 A 股股票主数据同步（官方源优先，回填 `lot_size=100`/`tick_size=0.01`，不下载日更行情）
- `/run hkex_instrument_master_sync` - 手工执行港股主数据同步（`lifecycle_write`，从官方证券名单 board lot 回填 `lot_size`，`tick_size` 港股价位表暂为 null）
- `/run company_profile_annual_batch_sync [参数...]` - 公司画像全市场年报每日滚动增量批量处理（**每日 `01:30 Asia/Shanghai` 自动运行**，`manual_only=false`、`category="prod_daily"`、`run_on_main_loop=false`、`max_instances=1`、`coalesce=true`；支持手工 `/run` 覆盖参数与 Plan A 跨进程排他文件锁 `output_root/.company_profile_batch.lock`，若前一轮仍在跑则立即返回 `skipped_already_running` 并推送提醒，`dry_run=true` / `update_strategy=triage_only` 只读豁免锁）：
  - `fiscal_year=auto|2025`（默认 `auto`，动态读取 `effective_annual_reports` 最新 `fiscal_year`）
  - `fiscal_years=2025,2026`（多财年回补，单公司按财年升序串行、跨公司并发，若 FY `N` 失败则跳过 FY `N+1`）
  - `update_strategy=auto|triage_only|revisions_only|reconcile_only|incremental_only|full_only`（默认 `auto`：新公司 `initial` 全量，老公司 0-LLM 分诊路由 `I1` [20req/8M tok] / `F1` [35req/15M tok] / `F2` [35req/15M tok + `BusinessRegime`]，先跑 S4 `R0 -> R1 -> F1` 与 S4b 更正公告预通道，发布后解耦执行跨期对账）
  - `change_tiers=tier_1,tier_2,tier_3,tier_4,initial`（支持按变更分层分波执行，兼容全称 `tier_1_routine` 等）
  - `st_inclusion_policy=all_active_st|existing_profiled_st|exclude_st`（默认 `all_active_st`）
  - `include_delisted_backfill=false|true`（默认 `false`）
  - `include_correction_notices=true|false`（默认 `true`，S4b 独立更正公告筛选/增补）
  - `include_prior_year_revisions=true|false`（默认 `true`，往期修订回溯处理）
  - `exchanges=SH,SZ,BJ`、`instrument_ids=000420.SZ,300973.SZ`、`skip_existing=true`、`dry_run=true|false`、`limit=N`、`concurrency=16`
  - 断点续跑、每 30 分钟 / 50 家 Telegram 进度推送、`/status` 实时进度与 `/stop company_profile_annual_batch_sync` 安全停止。
- `/backfill <日期> [交易所...]` - 补充指定日期的缺失数据
- `/backfill <开始日期> <结束日期> [交易所...]` - 以区间模式补充日期范围内缺失数据
- `/industry_standard_sync [force]` - 申万官方分类日更同步；默认使用 source manifest，官方文件未变化时短路
- `/industry_standard_rebuild [force] [drop_source_files]` - 申万官方分类全量重建；清理 strict Shenwan 行业标准层后重载
- `/industry_index_analysis_sync [limit=N]` - 申万行业指数分析日频指标同步；只写 `industry_index_analysis_daily`
- `/industry_index_analysis_backfill start=YYYY-MM-DD end=YYYY-MM-DD [limit=N] [chunk=month|day|quarter|year|none]` - 申万行业指数分析历史回补；只写 `industry_index_analysis_daily`
#### 期货治理、复权核对与缺口补足

| 命令 | 用途 |
|---|---|
| `/futures_calendar_backfill exchange=SHFE start=YYYY-MM-DD end=YYYY-MM-DD [dry_run 或 write] [max_days=N]` | 回补选定范围的官方期货交易日历。必须给定起止日期，默认 dry run，`write` 显式写入。 |
| `/futures_master_governance exchange=GFEX [start=YYYY-MM-DD] [end=YYYY-MM-DD] [dry_run 或 write] [max_days=N]` | 运行指定交易所的品种、合约主数据治理。默认 dry run，`write` 显式写入。 |
| `/futures_master_discovery_governance exchange=GFEX [start=YYYY-MM-DD] [end=YYYY-MM-DD] [dry_run 或 write] [max_days=N]` | 执行选定范围的官方历史主数据发现与治理。默认 dry run，`write` 显式写入。 |
| `/audit_factors [交易所] [resume 或 full] [limit=N]` | 执行 `audit_tdx_factors` 托管任务。支持 `SSE`、`SZSE`、`BSE`，默认 `SSE resume`，也可用 `exchange=`、`mode=` 传参。 |
| `/audit_tdx_factors [交易所] [resume 或 full] [limit=N]` | 与 `/audit_factors` 共用处理器，触发同一复权核对任务。 |
| `/hkex_review pending [limit]`、`/hkex_review list [limit]` | 前者运行只审计模式并列出待复核样本，后者读取历史人工复核记录。 |
| `/smart_fill_gaps [exchange=SZSE] [min_gap_days=N] [batch_size=N] [dry_run=true]` | 通过托管任务补足长段行情缺口。发送 `dry_run=true` 可先查看计划。 |

期货治理命令还支持用 `scope=<范围 ID>`、`categories=`、`instrument_ids=`、`series_ids=` 缩小执行范围。

追加港股人工复核证据的格式为 `/hkex_review <证券代码> <active 或 suspended 或 delisted> [YYYY-MM-DD] [原因] [evidence=官方证据URL]`。例如 `/hkex_review 00005.HK suspended 2026-05-30 已核对停牌公告`。

发送 `/detail <task_id>` 后可通过详情页的按钮启用或禁用任务。

### 使用示例

```bash
# 在Telegram中发送命令
/status                                  # 显示任务状态
/detail daily_data_update                # 查看每日数据更新任务详情
/run daily_data_update                   # 立即执行每日更新
/run daily_data_update 2026-03-27        # 补充 3/27 的缺失数据
/run shareholder_shadow_sync             # 手工触发股东摘要全量刷新
/run shareholder_reconciliation_sync     # 手工触发股东摘要周期复核与补足
/run shareholder_incremental_sync        # 手工触发股东摘要每日增量检查
/run financial_l1_full_import            # 手工触发财务 L1 全量导入/补处理
/run financial_disclosure_incremental_sync  # 手工触发财务公告驱动增量检查
/run financial_disclosure_reconciliation_sync # 手工触发财务周度对账修复
/run company_profile_annual_batch_sync dry_run=true          # 预检公司画像待处理候选数与预计耗时（0 LLM、不抢写锁）
/run company_profile_annual_batch_sync update_strategy=triage_only fiscal_year=auto  # 0 LLM 全市场分诊分布（不抢写锁）
/run company_profile_annual_batch_sync update_strategy=revisions_only dry_run=true   # 预检待处理 S4 修订与 S4b 更正公告
/run company_profile_annual_batch_sync update_strategy=reconcile_only dry_run=true   # 预检待补跑跨期演进对账
/run company_profile_annual_batch_sync fiscal_years=2025,2026 change_tiers=tier_1,tier_2  # 多财年按分层分波滚动（单公司升序串行）
/run company_profile_annual_batch_sync limit=50 concurrency=16  # 试跑 50 家公司画像（自动跳过已有同版本）
/run company_profile_annual_batch_sync                       # 统一 auto 增量滚动处理（默认 fiscal_year=auto、concurrency=16、skip_existing=true）
/stop company_profile_annual_batch_sync                      # 在检查点安全停止并落盘 batch_progress.json，重跑自动续接
/backfill 2026-03-27                     # 补充 3/27 所有交易所数据
/backfill 2026-03-27 SSE                 # 仅补充上交所 3/27 数据
/backfill 2026-04-09 2026-05-21 SSE SZSE BSE  # 一次性补充 A 股日期区间
/industry_standard_sync                  # 申万官方分类日更同步
/industry_standard_sync force            # 强制重新拉取官方文件并同步
/industry_standard_rebuild force         # 清理 strict Shenwan slice 后全量重建
/industry_index_analysis_sync limit=20   # 小样本同步申万指数分析指标
/industry_index_analysis_backfill start=2024-10-25 end=2024-10-25 limit=20  # 小样本回补历史申万指数分析指标
/industry_index_analysis_backfill start=2023-12-01 end=2023-12-29 chunk=day # 按日补缺申万指数分析历史缺口
/reload_config                           # 重载任务配置
/restart_system                          # 显示重启确认提示
/restart_system confirm                  # 重启 quote-system.service
```

申万指数分析历史回补的 CLI 入口为 `scripts/research_ops/industry_index_analysis_backfill.py`。
该脚本默认按“月份 + index_type”分块提交，适合直接给大日期范围；失败后可用同一命令重跑，已成功分块会通过主键 upsert 保持幂等。
当某个月份出现分页 404、上游限流或局部缺口时，使用 `--chunk-frequency day` 做按日补缺；Telegram 对应参数为 `chunk=day`。`chunk=month` 适合全量或按年回补，`chunk=day` 适合修复少量缺失交易日。

股东摘要当前没有单独的 Telegram 专用命令，使用通用 `/run shareholder_shadow_sync` 手工触发全量刷新，使用 `/run shareholder_reconciliation_sync` 触发周期复核与补足，使用 `/run shareholder_incremental_sync` 触发公告驱动增量检查。全量刷新任务在 scheduler 中配置为 `manual_only=true`，不会自动注册为周六定时任务，但仍会出现在 `/status` 中，状态为仅手工执行入口；周期复核默认周六 `12:30` 执行，全量读取后通过与日更相同的归一化内容 hash 和 required scope 判断，只写变化、本地缺失或覆盖不完整标的；每日增量检查默认 `06:30` 执行。增量检查按 CNInfo 定期报告分类流和权益变动窄扫描发现候选标的，再做结构化股东数据 hash 比较，只有变化或 required scope 缺失才写入快照；`max_candidates=0` 表示当日候选全部处理完。公告先到、data20 结构化数据滞后的候选会进入 5 个自然日 pending recheck，同一批公告的截止时间固定为第一次进入 pending 的时间加 `pending_recheck_days`，不会滚动延长。配置变更后使用 `/reload_config` 可刷新同进程内的 scheduler 与 `DataManager` 运行时配置；如果 API 是单独进程，需要重启 API 进程才能加载修改后的 research 配置。

股东信息更新任务分工：

| 任务 | 触发方式 | 读取范围 | 写入策略 |
|---|---|---|---|
| `shareholder_incremental_sync` | 每日 `06:30` / `/run` | CNInfo 公告候选、缺失 required scope、pending recheck 标的 | hash 变化、缺失或 required scope 不完整才写 |
| `shareholder_reconciliation_sync` | 周六 `12:30` / `/run` | `SSE / SZSE / BSE` 全量活跃股票 | `changed_only`，与日更相同的归一化内容 hash 和 required scope 相同则跳过 |
| `shareholder_shadow_sync` | 仅 `/run` | `SSE / SZSE / BSE` 全量活跃股票 | `refresh_all`，用于手工全量刷新 |

财务 L1 维护任务分工：

当前实现状态（`2026-06-10`）：`financial_l1_full_import` 已作为 `manual_only` 任务接入 `/run`；`financial_disclosure_incremental_sync` 已启用为每日 `21:45` 自动运行，避开港股日更和 A 股日更主窗口，并通过 `config/05_scheduler.json` 的 `dependencies.post_success` 配置在成功后自动触发券商专项财务后置任务 `broker_risk_control_incremental_sync`；`financial_disclosure_reconciliation_sync` 已启用为周日 `09:30` 自动运行。公告筛选已收紧为正式定报、更正/修订、延期披露和定报相关停牌/退市风险公告；补数源路由为 `CNInfo data20 -> THS -> Sina`，其中 CNInfo data20 是官方结构化优先源，THS/Sina 只做缺失、失败或语义不明确字段的补齐。L1 required facts 使用 `net_income_parent / equity_parent` 等精确口径，不再用旧的 `net_income / equity` 泛化字段作为本地核心层准入要求。券商风控事实使用正式年报/半年报内嵌“净资本及风险控制指标”表，按 `listed_broker_dealer_scope` gate 只处理确认上市券商，写入同一财务事实表；源路由统一封装在服务层，Telegram 任务只展示结果和配置化依赖节点摘要，不直接维护各源 fallback 细节。

| 任务 | 触发方式 | 读取范围 | 写入策略 |
|---|---|---|---|
| `financial_l1_full_import` | 仅 `/run` | `SSE / SZSE / BSE` active 股票池和最近 rolling 报告期 | 可续跑：`resume=true` 且未指定 `log_dir` 时复用最近未完成目录；`needs_review` 批次下次会重试未齐标的；已完整落库的标的/报告期跳过 |
| `financial_disclosure_incremental_sync` | 每日 `21:45` / `/run` | CNInfo 四类定报 category、披露异常关键词窄流、BSE 官方定报 subtype、pending recheck、本地缺失报告期 | 当天处理全部公告候选，不再按数量截断；扫描未完成时降级且不推进游标；先用 CNInfo data20，缺口再用 THS/Sina |
| `broker_risk_control_incremental_sync` | `financial_disclosure_incremental_sync` 成功后的后置任务 / `/run` | 确认上市券商范围内最近公告窗口的正式年报/半年报 | 写 `financial_numeric_facts_hot`；提取 `net_capital`、风险覆盖率、资本杠杆率、LCR、NSFR 等券商监管事实 |
| `financial_disclosure_reconciliation_sync` | 周日 `09:30` / `/run` | 最近 rolling 报告期全市场覆盖情况 | 只补缺失、变化或 required core facts 不完整的 instrument-period |

券商风控历史 12 个季度回补不通过 Telegram 自动触发，使用 CLI 显式执行；不带 `--write` 为 dry-run，正式写库命令如下：

```bash
/home/python/miniconda3/envs/Quote/bin/python scripts/dev_validation/backfill_broker_risk_control_reports.py \
  --as-of-date 2026-06-10 \
  --quarters 12 \
  --limit-instruments 0 \
  --per-instrument-max-pages 1 \
  --write \
  --output /tmp/broker_risk_control_all_12q_write.json \
  > /tmp/broker_risk_control_all_12q_write.log 2>&1
```

财务公告驱动任务识别正式年度报告、半年度报告、一季报、三季报、更正/修订公告和披露异常公告。业绩说明会预告、英文版、图文版、问询函/回复、专项说明、投资者接待日和摘要类公告默认过滤，不进入 `pending_recheck`。历史缺报且公告显示停牌、退市风险警示或可能终止上市时，报告中应显示“待退市风险/披露异常待补”，不把该类缺口误报为字段映射错误。

日更候选只包含新公告和固定重试截止时间内的 pending 状态；`accepted_disclosure_gap` 留给周度对账复核，不再每天占用候选上限。业绩预告、预增/预减和业绩快报也按非正式定报过滤。超过截止时间仍未就绪的 pending 转为 `pending_recheck_expired`，保留原公告和时间证据。CNInfo 官方结构化补数出现路由错误时，即使 fallback 成功，任务状态仍为 `degraded`，报告会同时显示 fallback 写入结果和后续官方对账提示。
明确无法按期披露的候选记录为 `accepted_disclosure_gap`，不再每日调用 CNInfo/THS/Sina 反复补数；等正式定报主公告出现后再作为新事件触发补处理。
历史 `pending_recheck` 会在再次处理前按当前公告规则复核；旧逻辑遗留的说明会、英文版、图文版、问询函专项说明等噪声会显示在“旧噪声过滤”，不再进入补数源路由。
报告期结束日早于股票上市日的本地缺口或历史 pending 会显示为 `accepted_gap/pre_listing_period`，不会进入 CNInfo/THS/Sina 补数源统计；这类数量增加不是 CNInfo 失败，而是主数据生命周期解释生效。
公告先到但 CNInfo data20 与 THS/Sina 结构化财报未更新时，候选进入 `pending_recheck`；同一公告的重查截止时间以首次 pending 为硬上限，不会因每日扫描滚动延长。

财务任务报告应重点看四组数字：

- `candidate_count`：公告、pending recheck 或对账发现的待处理 instrument-period。
- `changed_count / unchanged_count`：本次实际修复写入与已完整跳过数量。
- `pending_recheck_count / pending_delisting_risk_count`：公告先到但结构化源滞后，或公告解释为待退市风险的数量。
- `source_routing`：CNInfo data20 官方尝试、CNInfo ready、CNInfo 批处理通过、缺失/歧义，以及 THS/Sina fallback 尝试/成功数量。`ready` 才代表 required canonical facts 已满足；批处理通过只代表 CNInfo 源请求没有把该 instrument-period 判为失败。
- `accepted_gap_count / mapping_policy_gap_count / source_missing_gap_count / blocking_gap_count`：可审计解释的缺口、字段标准或映射准入缺口、源数据缺口和其他 blocker 数量。`mapping_policy_gap` 不会反复调用 CNInfo/THS/Sina，应先修正字段标准或 mapping catalog；`source_missing` 才进入补数源路由。

### BotFather 命令映射

提供给 BotFather `/setcommands` 的当前命令列表：

```text
start - 显示主菜单
help - 查看帮助
status - 查看任务状态
detail - 查看指定任务详情
run - 立即执行任务
backfill - 补充指定日期行情数据
backfill_factors - 回填复权因子
industry_standard_sync - 申万官方分类日更同步
industry_standard_rebuild - 申万官方分类全量重建
industry_index_analysis_sync - 申万指数分析日频同步
industry_index_analysis_backfill - 申万指数分析历史回补
audit_factors - 审计自研复权因子
smart_fill_gaps - 智能补足大段缺口
find_gap_and_repair - 精确逐日修复缺口
reload_config - 热重载配置
restart_system - 重启系统服务
```

## 📋 内置任务列表

系统预置了多个定时任务，每个任务都有详细的配置和执行计划：

### 1. 每日数据更新 (daily_data_update)
- **执行时间**: 每周一至周五 20:00
- **功能**: 自动更新当日股票数据
- **特点**: 支持交易日检查、市场收盘等待；普通 A 股日更通过 `master_governance.job_requirements` 声明 `a_share_stock` 与 `a_share_index` 前置治理，默认强制刷新 `SSE/SZSE/BSE` 股票主数据，并在读取 active/tradable universe 前执行指数生命周期治理
- **主数据报告**: 日更报告包含“证券主数据同步”段落，展示新增、停用、活跃数量、来源和 warnings/errors；该段落来自共享 `instrument_master_governance` 治理入口，但保留日更兼容字段 `instrument_master_sync`。A 股股票主数据按 `exchange_official -> BaoStock -> AkShare` 路由，官方源失败时会在报告中降级为 `baostock_fallback` 或 `akshare_fallback`；HKEX 使用专项 lifecycle_write 治理，报告中的 `source=` 来自 `source_usage`，会显示 `hkex_securities_list`、`hkexnews_active_list`、`hkexnews_delisted_list` 等官方来源组合。历史补数模式默认跳过当前主数据同步，避免用今天的股票池语义污染历史回补。午夜后重跑前一交易日例外，例如 2026-06-16 00:18 执行 `/run daily_data_update 2026-06-15` 仍属于当前日更重试，应强制运行 A 股股票和指数主数据治理。
- **无行情指数**: 指数治理会把 CNIndex 官方列表中没有 6 位纯数字 `深交所行情代码`、只有 `.CNI`/CNI 主数据编号的指数保存为 metadata-only 身份；本地遗留的错误行情型 key（如 `005125.SZ`、`005126.SZ`、`006125.SZ`）和非 6 位 `.SZ` key（如 `39926401.SZ`）会被标记为 `metadata_only` 并从 `tradable_only` 日更 universe 排除。Telegram 报告中的指数主数据治理段会展示 metadata-only、invalid-quote 遗留停用数量和少量样例；若日志仍看到这些代码被行情源反复空抓，优先检查当次任务是否跳过了指数前置治理。
- **指数官方行情源**: 普通 A 股指数日线按指数族使用官方源优先，`SSE index = CSIndex -> BaoStock -> AkShare`，`SZSE index = CNIndex -> BaoStock -> AkShare`。官方源返回非空但最新行情日早于请求区间内最后一个交易日时会继续 fallback，避免把 stale 数据误判为成功；同一轮同源同目标交易日连续 stale 达到配置阈值后会临时熔断该官方源，后续指数直接走 fallback，降低 CNIndex/CSIndex 批量晚更新时的重复请求。主循环结束后会对仍未覆盖的失败代码按 `daily_update_unresolved_retry` 再请求配置源（默认官方主源，忽略本轮熔断）；挽回数量出现在 Telegram「完整性」的「补拉」。
- **行情追补**: 普通 A 股日更会对本地无行情的新股和最近短缺口执行 `data_config.daily_update_catchup` 小窗口追补。主数据或行情源晚一天可接受，但标的进入主表后，上市日至目标日附近的缺口会自动尝试补齐；超出窗口的大缺口仍由 `/backfill` 或 `find_gap_and_repair` 兜底。
- **历史修复治理**: `/find_gap_and_repair`、月度完整性检查和区间回补会先执行本地 `repair_universe_governance` 过滤；停编指数、退市后窗口、metadata-only/stale-no-quote 指数，以及 HKEX `status=suspended,trading_status=0` 且请求区间晚于本地最新行情日的长期停牌股，会在行情源请求前跳过或裁剪。A 股指数优先按 `index_lifecycle_evidence.last_quote_date` 裁剪，缺失最终行情日时才退到 `effective_date`，本地 stale-no-quote 或短 delisted-date 规则会以 `*_fallback` reason 和 `degraded_fallback_count` 显示为降级兜底。HKEX active/tradable 但缺少 `listed_date` 的当前标的，会用本地首个行情日作为检测起点，避免把上市前或入库前窗口算成缺口。周度 `/find_gap_and_repair` 会在检测前仅对 `hkex_instrument` scope 执行 HKEX lifecycle 前置治理，不触发 A 股全市场刷新。报告的“生命周期过滤”段落会展示数量、原因、裁剪原因和样例。对本地完全没有行情记录但仍为 active 的指数，系统不会直接判定停编，而是在 `/find_gap_and_repair` 中按 `max_index_no_data_failures_per_instrument` 做指数连续无数据失败熔断，避免单次任务反复请求外部源。
- **缺口报告口径**: `/find_gap_and_repair` Telegram 摘要中的 `total_gaps`、`affected_stocks` 和 top 列表按本轮实际进入修复尝试的缺口统计；原始检测量保留在结构化报告的 `summary.detected_gaps`。已命中失败跳表、HKEX guard 或单标的 no-data 熔断的段不会继续占据 top。

### 1.1 研究/财务任务的主数据治理

通过 `/run` 手工触发或由 scheduler 自动执行的当前研究、财务和快照类任务，在解析 active 股票池前会先经过同一个证券主数据治理入口。包括公司画像、行业、严格申万、股东、财务摘要、完整财报、分析师预测、研报、舆情事件、技术快照和风险快照等任务。A 股股票治理复用同一官方优先路由，不另开 BaoStock/AkShare 旁路股票池。

`master_governance.job_requirements` 是新的主数据前置需求配置；旧 `force_refresh_job_names` 仅作为迁移期 fallback 的强制刷新策略列表，不是“接入治理的任务列表”。当前默认强制刷新的自动任务是 `daily_data_update` 和 `industry_standard_sync`；其他已接入治理的当前任务通常采用 freshness-gated 策略，即本地主数据过期时才触发 BaoStock/AkShare 主数据同步。

维护报告会显示“证券主数据治理”段落：

- `fresh/reused_fresh_master` 表示本地 `instruments` 在新鲜度窗口内，任务没有重复访问上游主数据源。
- `synced` 表示本次任务触发了 A 股股票官方优先主数据同步；报告中的 `source_authority` 会区分官方源成功、官方源加备源字段补充、BaoStock fallback、AkShare fallback 或 degraded。
- `skipped` 表示配置禁用、历史/回补语义跳过，或请求市场未启用主数据策略。
- `warning/error` 会单独显示，即使业务任务本身成功；例如 BSE 只有 AkShare fallback 数据时会继续提示退市日期不具权威性。

历史估值回补和行情 `/backfill` 默认不使用当前股票主数据刷新替代历史时点股票池；如需强制刷新，应通过代码入口显式传入 force refresh，并保留报告证据。

`/run a_share_stock_master_sync`、`/run index_master_governance_sync` 与 `/run hkex_instrument_master_sync` 是手工运维入口，不是业务任务内部依赖边界。它们现在也通过模块化 policy contract 执行，报告仍保留各自的市场专项字段；其中 A 股股票任务只刷新 `SSE/SZSE/BSE` 股票主数据，不下载行情，也不触发指数治理。

### 2. 系统健康检查 (system_health_check)
- **执行时间**: 每小时执行一次
- **功能**: 检查数据源状态、数据库健康、系统资源
- **特点**: 自动告警、性能监控

### 3. 每周数据维护 (weekly_data_maintenance)
- **执行时间**: 每周日 02:00
- **功能**: 日志清理、周度复权因子同步、完整性验证、数据库优化。通用幽灵/僵尸标的自动停用已废弃，生命周期由交易所主数据治理任务写入
- **港股因子**: `routing.factor.HKEX.maintenance_sync_enabled=true` 时由本任务周度同步，日更仍由 `routing.factor.HKEX.daily_sync_enabled=false` 控制为跳过

### 4. 行情依赖版本检查 (market_dependency_version_check)
- **执行时间**: 每日 12:00
- **功能**: 检查 `pytdx`、`baostock`、`akshare`、`akshare_proxy_patch`、`yfinance`、`curl_cffi` 是否有 PyPI 新版本
- **特点**: 只发送 Telegram 升级提醒，不自动安装或升级依赖

### 5. 月度数据完整性检查 (monthly_data_integrity_check)
- **执行时间**: 每月 2 日 11:00
- **功能**: 检查上月数据缺口并自动修复

### 6. 数据库备份 (database_backup)
- **执行时间**: 每周一 01:15
- **功能**: 通过统一数据库备份工作流备份 `data/*.db` 下的生产 SQLite 数据库
- **特点**: 配置化数据库清单、每库最多保留两份备份、SQLite online backup、每库完成通知、整轮汇总通知、大库 open-only 校验避免 NAS quick_check 长时间阻塞

### 7. 缓存预热 (cache_warm_up)
- **执行时间**: 每日 08:20
- **功能**: 预加载热门数据到缓存

### 9. 交易日历更新 (trading_calendar_update)
- **执行时间**: 每月1日 01:00
- **功能**: 更新各交易所交易日历

## 📊 状态显示示例

### /status 命令响应示例
```
📊 任务状态概览

• 总任务数：8
• 运行中：8
• 已禁用：0

🟢 运行中的任务：
• 每日数据更新任务 (daily_data_update) - 周一 20:00
• 系统健康检查 (system_health_check) - 45分钟后
• 每周数据维护 (weekly_data_maintenance) - 周日 02:00
• 月度数据完整性检查 (monthly_data_integrity_check) - 下月2日 11:00
• 海外特殊商品日频价格同步 (special_commodity_overseas_daily_price_sync) - 周二至周六 08:00
• 大宗商品非价格产业指标聚合同步 (special_commodity_industrial_indicator_sync) - 周一至周五 16:30
• 国内特殊商品现货价格与基准同步 (special_commodity_domestic_spot_price_sync) - 周一至周五 22:30
• 国际特殊商品月频价格基准同步 (special_commodity_international_monthly_price_sync) - 每月10日、20日 08:40
• 特殊商品政策目录发现与事件治理 (special_commodity_policy_governance_sync) - 每月15日09:10自动 write；发现并保存证据/候选、对账正式事件，但不自动批准新政策
• 特殊商品政策候选审核 (special_commodity_policy_candidate_review) - 仅手工运行；直接复制发现报告中的 `candidate_ref=<8位短码> decision=approved|rejected notes=...`，批准默认同步完成正式提升
• 特殊商品扩品候选目录 (special_commodity_series_catalog_sync) - 仅手工运行，不自动上线候选
• 缓存预热 (cache_warm_up) - 每天 08:20
• 交易日历更新 (trading_calendar_update) - 下月1日 01:00
• 数据库备份任务 (database_backup) - 周一 01:15

*可用的任务控制命令：*
• /run <task_id> - 立即运行任务
• /enable <task_id> - 启用任务
• /disable <task_id> - 禁用任务
• /detail <task_id> - 查看任务详情
```

## \ud83d\udce5 \u6570\u636e\u8865\u5145\u529f\u80fd

\u5f53\u5b9a\u65f6\u4efb\u52a1\u672a\u6b63\u5e38\u66f4\u65b0\u6570\u636e\u65f6\uff0c\u53ef\u4ee5\u901a\u8fc7\u4ee5\u4e0b\u4e24\u79cd\u65b9\u5f0f\u8865\u5145\u6307\u5b9a\u65e5\u671f\u7684\u7f3a\u5931\u6570\u636e\u3002

### \u65b9\u5f0f\u4e00\uff1a`/backfill` \u547d\u4ee4\uff08\u63a8\u8350\uff09

\u4e13\u7528\u7684\u6570\u636e\u8865\u5145\u547d\u4ee4\uff0c\u652f\u6301\u6307\u5b9a\u4ea4\u6613\u6240\u3002

```
/backfill 2026-03-27              # \u8865\u5145\u6240\u6709\u4ea4\u6613\u6240
/backfill 2026-03-27 SSE          # \u4ec5\u8865\u5145\u4e0a\u4ea4\u6240
/backfill 2026-03-27 SSE SZSE     # \u8865\u5145\u4e0a\u4ea4\u6240\u548c\u6df1\u4ea4\u6240
/backfill 2026-05-20 BSE          # \u8865\u5145\u5317\u4ea4\u6240\u67d0\u4e2a\u4ea4\u6613\u65e5
/backfill 2026-04-09 2026-05-21 SSE SZSE BSE  # \u4ee5\u533a\u95f4\u6a21\u5f0f\u8865\u5145 A \u80a1\u7f3a\u53e3
```

> A 股普通日更已经会先刷新股票主数据，并对本地无行情的新股和最近短缺口自动做小窗口追补。若报告显示追补窗口被截断、缺少上市日，或缺口超出 `daily_update_catchup` 配置窗口，再执行 `/backfill <开始日期> <结束日期> SSE SZSE BSE`。单日 `/backfill` 仍走 `daily_data_update(target_date=...)` 的补数模式；时间段 `/backfill` 走区间补数路径，每个交易所只读取一次 active 股票池、每个品种只请求一次连续日期范围，并默认跳过 TDX Phase 2.5 审计。

### \u65b9\u5f0f\u4e8c\uff1a`/run daily_data_update <\u65e5\u671f>`

\u901a\u8fc7\u5728 `/run` \u547d\u4ee4\u540e\u8ffd\u52a0\u65e5\u671f\u53c2\u6570\u89e6\u53d1\u8865\u6570\u636e\u3002

```
/run daily_data_update 2026-03-27
```

### \u4e24\u79cd\u65b9\u5f0f\u7684\u5dee\u5f02

| \u7ef4\u5ea6 | `/backfill` | `/run daily_data_update <\u65e5\u671f>` |
|------|------------|-----------------------------------|
| \u4ea4\u6613\u6240 | \u9ed8\u8ba4 SSE+SZSE\uff0c\u53ef\u8ffd\u52a0\u6307\u5b9a | \u4ece\u914d\u7f6e\u6587\u4ef6\u8bfb\u53d6 |
| instrument\_types | \u4f7f\u7528\u65b9\u6cd5\u5185\u9ed8\u8ba4\u503c | \u4ece\u914d\u7f6e\u6587\u4ef6\u8bfb\u53d6 |
| \u4f9d\u8d56\u8c03\u5ea6\u5668 | \u4e0d\u4f9d\u8d56\uff0c\u5355\u65e5\u8d70 daily update\uff0c\u533a\u95f4\u8d70 range backfill | \u4e0d\u4f9d\u8d56\uff0c\u76f4\u63a5\u8c03\u7528 |
| \u7b49\u5f85\u6536\u76d8/\u4ea4\u6613\u65e5\u68c0\u67e5 | \u81ea\u52a8\u8df3\u8fc7 | \u81ea\u52a8\u8df3\u8fc7 |

> **\u63d0\u793a**\uff1a\u5355\u65e5 `/backfill` \u4e0e `/run daily_data_update <\u65e5\u671f>` \u57fa\u672c\u4e00\u81f4\uff1b\u65f6\u95f4\u6bb5 `/backfill` \u4f1a\u4f7f\u7528\u533a\u95f4\u8865\u6570\u5165\u53e3\uff0c\u907f\u514d\u5bf9\u6bcf\u4e2a\u4ea4\u6613\u65e5\u91cd\u590d\u8dd1\u4e09\u5e02\u5168\u91cf\u626b\u63cf\u548c TDX \u5ba1\u8ba1\u3002

## 📈 复权因子回补

`/backfill_factors` 现在直接调用系统内置的正式回补逻辑，不再依赖独立脚本子进程。

```text
/backfill_factors
/backfill_factors SSE SZSE
/backfill_factors HKEX missing
/backfill_factors HKEX full
```

参数说明：

- 交易所参数可选，支持 `SSE`、`SZSE`、`BSE`、`HKEX`、`NASDAQ`、`NYSE`
- `missing` 模式：仅处理当前完全没有因子记录的股票，适合常规补缺
- `full` 模式：对目标交易所全部股票执行全量重抓并 upsert，适合清理错误因子后的重建

港股修复建议：

- 替换旧口径或脏数据时，使用 `/backfill_factors HKEX full`；`missing` 模式会跳过已有任意因子记录的股票，不适合全量替换。
- 当前正式路由会按 `routing.factor.HKEX.primary` 执行；生产配置应使用 `akshare` 港股 `qfq-factor` 乘法因子转换逻辑，`yfinance` 只作为失败时的少量补位，不承担主源角色。
- `routing.factor.HKEX.daily_sync_enabled` 控制日更是否自动同步港股因子；`routing.factor.HKEX.maintenance_sync_enabled` 控制周维护是否自动同步港股因子；两者都不会阻止显式 `/backfill_factors`。

## 🔔 任务启动通知

调度器自动触发的定时任务在执行前，会向 Telegram 发送一条启动通知，便于用户感知系统运行状态。

### 配置方式

每个任务可通过 `pre_run_notify` 字段独立控制是否发送启动前通知：

```json
{
  "daily_data_update": {
    "pre_run_notify": true
  },
  "system_health_check": {
    "pre_run_notify": false
  }
}
```

### 默认配置

| 任务 | 通知 | 说明 |
|------|:---:|------|
| daily_data_update | ✅ | 每日数据更新 |
| weekly_data_maintenance | ✅ | 每周数据维护 |
| monthly_data_integrity_check | ✅ | 月度完整性检查 |
| find_gap_and_repair | ✅ | 数据缺口修复 |
| trading_calendar_update | ✅ | 交易日历更新 |
| database_backup | ✅ | 数据库备份 |
| system_health_check | ❌ | 每小时执行，过于频繁 |
| cache_warm_up | ❌ | 轻量级任务 |

> **注意**：手动通过 `/run` 触发的任务已有即时回显，不会额外推送通知。通知发送失败不影响任务正常执行。

## 🛠️ 技术实现

### 架构组件
```text
utils/task_manager/
├── task_manager.py              # 主控制器类
├── handlers.py                  # 薄聚合兼容门面（委托至 handler_modules/*）
├── handler_modules/             # 7 个命令域模块
│   ├── core.py                  # 公共上下文与辅助逻辑
│   ├── status_handlers.py       # 状态/详情/进度查询命令
│   ├── job_handlers.py          # /run、/stop 等任务控制命令
│   ├── maintenance_handlers.py  # /backfill、/backfill_factors、行业/维护命令
│   ├── system_handlers.py       # /reload_config、/restart_system 等系统命令
│   ├── futures_market_handlers.py      # 期货/特殊商品行情命令
│   └── futures_governance_handlers.py  # 期货/特殊商品治理命令
├── models.py                    # 数据模型
├── formatters.py                # 消息格式化器
├── keyboards.py                 # 键盘布局
└── __init__.py
```

分层与安全边界：
- **零 `utils -> scheduler` 跨层导入**：命令处理器通过运行时注入/协议访问调度器与任务服务，避免模块层循环依赖。
- **零生产 `create_subprocess_exec` 脚本旁路**：`handler_modules/` 内所有任务、回补与治理命令统一经调度器/应用服务执行，不再派生独立脚本子进程（仅 `task_manager.py` 的受控固定 `systemctl restart` 服务重启入口保留系统命令执行）。

### 核心类
- **TaskManagerBot**: 主控制器，管理Telegram连接和消息处理
- **TaskManagerHandlers**: 消息处理器，处理用户命令和交互
- **TaskStatusInfo**: 任务状态信息模型
- **TaskManagerFormatters**: 消息格式化器

### 时间处理机制
系统使用 `utils/date_utils.py` 中的智能时间格式化功能：

```python
# 智能时间格式化示例
from utils.date_utils import DateUtils

# 格式化下次执行时间
next_run_time = task.next_run_time
status = DateUtils.get_task_status_display(next_run_time, "running")
# 结果: "45分钟后" 或 "周一 20:00"
```

## 🔐 安全特性

### 权限控制
- 基于 `chat_id` 的访问控制
- 只有授权用户可以使用任务管理功能
- 防止未授权访问和恶意操作

### 错误处理
- 完善的异常处理机制
- 自动重连和错误恢复
- 详细的错误日志记录

### 会话管理
- 持久化会话连接
- 自动重连机制
- 连接状态监控

## 📝 开发指南

### 添加新命令
1. 在 `utils/task_manager/handler_modules/` 对应的命令域模块中添加新的命令处理方法（必要时经 `handlers.py` 门面导出）
2. 在 `__init__.py` 中注册新命令
3. 更新帮助文档和示例

### 扩展任务管理功能
1. 修改 `models.py` 添加新的数据模型
2. 在 `utils/task_manager/handler_modules/` 对应域模块中实现相应的处理逻辑
3. 更新 `formatters.py` 添加新的消息格式

### 自定义时间显示
可以在 `utils/date_utils.py` 中修改时间格式化逻辑：

```python
@staticmethod
def format_next_run_time(next_run_time, task_status="running") -> str:
    # 自定义时间显示逻辑
    pass
```

## 🐛 故障排除

### 常见问题

1. **机器人无响应**
   - 检查Telegram配置是否正确
   - 确认 `chat_id` 是否在授权列表中
   - 查看系统日志获取详细错误信息

2. **任务状态显示异常**
   - 检查调度器是否正常运行
   - 确认任务配置是否正确
   - 重启调度器服务

3. **时间显示不准确**
   - 检查系统时区设置
   - 确认 `date_utils.py` 中的时间处理逻辑
   - 验证APScheduler的时间配置

### 日志查看
```bash
# 查看任务管理器日志
grep "TaskManager" log/task.log

# 查看调度器日志
grep "Scheduler" log/task.log

# 查看Telegram连接日志
grep "tgbot" log/task.log
```

## 📈 性能优化

### 缓存机制
- 任务状态信息缓存，减少数据库查询
- 消息格式化结果缓存，提高响应速度

### 异步处理
- 所有网络操作采用异步处理
- 消息发送使用异步队列

### 资源管理
- 定期清理过期会话
- 优化数据库连接池

---

## 📞 技术支持

如需技术支持或报告问题，请查看系统日志或联系项目维护者。

**Note**: Telegram任务管理器是Quote System v2.3.0的核心功能之一，提供了现代化的任务管理体验。
