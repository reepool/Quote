# 数据库备份工作流

## 状态

当前生产数据库备份由独立周任务 `database_backup` 统一负责。旧的 `backup_config` 和 `weekly_data_maintenance -> data_manager.backup_data()` 不再定义生产备份语义。

## 目标

- 统一备份入口，避免独立任务和周维护任务各自执行不同备份逻辑。
- 通过配置声明需要备份的数据库、目标目录、命名规则和保留数量。
- 默认覆盖当前 `data/*.db` 中的生产 SQLite 数据库：`quotes / research / financials / valuation / futures / fx / interests`。
- 每个数据库默认最多保留 2 个备份文件。
- 使用 SQLite online backup，降低直接复制活跃 SQLite 文件导致不一致备份的风险。
- 每个数据库完成后发送 Telegram 通知，整轮结束后发送汇总报告。

## 配置

生产配置位于 `config/04_database.json` 的 `database_backup_config`：

```json
{
  "database_backup_config": {
    "enabled": true,
    "backup_directory": "data/PVE-Bak/QuoteBak",
    "default_max_backup_files": 2,
    "default_filename_pattern": "{stem}_backup_{timestamp}.db",
    "timestamp_format": "%Y%m%d_%H%M%S",
    "include_globs": [
      "data/*.db"
    ],
    "exclude_globs": [
      "data/*-wal",
      "data/*-shm"
    ],
    "skip_missing": true,
    "continue_on_database_failure": true,
    "notification_enabled": true,
    "per_database_notification": true,
    "performance": {
      "mode": "sqlite_online_backup",
      "max_parallel_databases": 1,
      "chunk_pages": 1000,
      "chunk_sleep_seconds": 0.05,
      "busy_timeout_seconds": 30,
      "min_free_space_multiplier": 1.5,
      "require_backup_mount": false,
      "expected_mount_paths": [],
      "max_database_seconds": 25200,
      "max_total_seconds": 36000,
      "progress_stall_seconds": 900,
      "progress_log_interval_seconds": 30,
      "validation_mode": "quick_check_small_open_large",
      "quick_check_max_bytes": 2147483648,
      "validation_timeout_seconds": 900
    },
    "databases": [
      {"name": "quotes", "path": "data/quotes.db", "enabled": true, "filename_pattern": "quotes_backup_{timestamp}.db", "max_backup_files": 2},
      {"name": "research", "path": "data/research.db", "enabled": true, "filename_pattern": "research_backup_{timestamp}.db", "max_backup_files": 2},
      {"name": "financials", "path": "data/financials.db", "enabled": true, "filename_pattern": "financials_backup_{timestamp}.db", "max_backup_files": 2},
      {"name": "valuation", "path": "data/valuation.db", "enabled": true, "filename_pattern": "valuation_backup_{timestamp}.db", "max_backup_files": 2},
      {"name": "futures", "path": "data/futures.db", "enabled": true, "filename_pattern": "futures_backup_{timestamp}.db", "max_backup_files": 2},
      {"name": "fx", "path": "data/fx.db", "enabled": true, "filename_pattern": "fx_backup_{timestamp}.db", "max_backup_files": 2},
      {"name": "interests", "path": "data/interests.db", "enabled": true, "filename_pattern": "interests_backup_{timestamp}.db", "max_backup_files": 2}
    ]
  }
}
```

## 调度

`config/05_scheduler.json` 中的 `database_backup` 是唯一生产周度备份任务，当前默认每周一 `01:15` 执行，与周末批处理任务错峰。

`weekly_data_maintenance` 不再调用旧备份入口，也不再在维护报告中宣称数据库备份成功；备份状态应以 `database_backup` 的每库通知和汇总报告为准。

## 执行流程

1. 解析 `database_backup_config`。
2. 合并显式数据库清单和 `include_globs` 自动发现结果。
3. 跳过 disabled 数据库；对缺失数据库按 `skip_missing` 决定跳过或失败。
4. 创建并校验目标目录，检查可用空间。
5. 默认串行备份每个 SQLite 数据库。
6. 使用 SQLite online backup 分批复制，按 `chunk_pages` 和 `chunk_sleep_seconds` 控制 I/O 压力，并通过每库最长耗时和进度停滞阈值避免长时间无响应。
7. 备份完成后先打开备份文件确认 SQLite 可读；小库执行 `PRAGMA quick_check`，超过 `quick_check_max_bytes` 的大库默认只做 open-only 校验，避免在 NAS 上全量扫描几十 GB 文件拖死调度进程。
8. 按每库 `max_backup_files` 清理旧备份。
9. 发送每库 Telegram 通知和整轮汇总报告。

## 存储前提

生产环境中 `data/` 是 Quote 本地数据卷；`data/PVE-Bak` 和 `data/QuoteBak` 是 NAS 子挂载点。备份任务写入 `data/PVE-Bak/QuoteBak` 前，应确认该路径落在预期备份挂载下，避免 NAS 不可用时把大库写回本地数据卷。

如果需要强制挂载校验，可在 `database_backup_config.performance` 中启用：

```json
{
  "require_backup_mount": true,
  "expected_mount_paths": ["data/PVE-Bak"]
}
```

## 结果判断

- 单库 `success`：备份文件生成、大小非零、SQLite 可打开；小库还要求 `PRAGMA quick_check=ok`，大库默认返回 `open_only_large_database`。
- 单库 `skipped`：配置允许跳过且源库不存在或被禁用。
- 单库 `failed`：复制、校验、空间、锁等待或目标目录校验失败。
- 整轮 `success`：无 failed 数据库。
- 整轮 `failed`：任一必需数据库 failed；调度任务返回 `False`，不会只因为 APScheduler 包装层完成而被视作业务成功。

## 兼容说明

生产备份要求 `database_backup_config`。同时存在旧 `backup_config` 时，工作流记录弃用告警。只有旧配置时，工作流拒绝启动。

## 大库校验策略

2026-07-04 的周备份中，`financials.db` 的 SQLite online backup 已在 `06:27` 完成并生成约 57GB 文件，但后续 `PRAGMA quick_check` 在 NAS 备份文件上长时间扫描，导致任务没有进入 `valuation/futures/fx`，Telegram 重启也受到正在等待的备份线程影响。

为避免同类问题，默认策略为：

- `validation_mode=quick_check_small_open_large`：小库执行完整 `quick_check`，大库只做 SQLite open-only 校验。
- `quick_check_max_bytes=2147483648`：超过 2 GiB（2,147,483,648 字节）的备份文件不在周任务里做 NAS 全量扫描。2026-10-19 周备份中 research（4.8GB）的 quick_check 因 NAS 冷缓存随机读仅约 3MB/s，900 秒内无法完成而超时失败；按该校验预算 2 GiB 是当前阈值，research/valuation/quotes/financials 均走 open-only，完整一致性巡检移出备份窗口单独执行。
- `validation_timeout_seconds=900`：需要执行 quick_check 时最多等待 15 分钟，超时后该库失败并按 `continue_on_database_failure` 继续后续库。
- `max_database_seconds=25200`、`progress_stall_seconds=900`：备份复制阶段如果单库耗时过长或进度长期不变，将主动失败，不再无限等待。`financials.db` 约 67GB，备份目标为 NFS 挂载，实测整库拷贝吞吐在 2.7–7.4 MB/s 波动（2026-07-04 无上限时实跑 5.2 小时），单库上限按慢速日预留 7 小时；整轮预算 `max_total_seconds=36000`（10 小时）覆盖 financials 拉长后的最坏情况。

如果需要对某个大库做完整一致性巡检，应在非周备份窗口单独执行校验任务，避免与生产调度和 Telegram 管理进程竞争资源。
