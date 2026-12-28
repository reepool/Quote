## Why

The current database backup behavior is split across two paths and is not reliable enough for production operations. The scheduled `database_backup` job fails closed on a stale configured database path (`data/market_data.db`), while `weekly_data_maintenance` still exposes an older single-database backup path and can report backup success without producing the intended NAS backup artifacts.

This change is needed now because the platform has multiple large SQLite databases (`quotes`, `research`, `financials`, `valuation`, `futures`, `fx`) and backup execution must be configurable, observable, and safe to run alongside normal scheduled data tasks.

## What Changes

- Introduce a unified database backup workflow driven by a single configuration contract.
- Replace hard-coded database source lists with configured databases plus optional `data/*.db` discovery.
- Add per-database retention with a default of 3 backup files.
- Add configurable backup target directory, filename pattern, timestamp format, missing-file policy, and per-database enablement.
- Use a SQLite-safe backup strategy with bounded chunking, busy timeout, and serialized large-database execution by default.
- Send Telegram notifications after each database finishes and send one final summary notification.
- Validate backup artifacts with SQLite open; run `PRAGMA quick_check` for small files and use configurable open-only validation for large database backups that would otherwise scan tens of GB on NAS during the weekly window.
- Remove the production backup responsibility from `weekly_data_maintenance` and prevent its report from claiming backup success.
- **BREAKING**: the legacy `backup_config` / `database_config.backup_enabled` semantics will no longer define the production weekly backup workflow; they must be migrated to the new unified backup configuration or retained only as explicit compatibility aliases during implementation.

## Capabilities

### New Capabilities

- `database-backup-workflow`: Defines the unified database backup configuration, execution, validation, retention, notification, and performance-control contract.

### Modified Capabilities

- `scheduler`: Defines that `database_backup` is the only production scheduled database backup entry point and that weekly maintenance must not perform or report legacy database backup work.

## Impact

- Affected code:
  - `scheduler/tasks.py`
  - `scheduler/scheduler.py` and scheduler dependency/report surfaces as needed
  - configuration loading and validation around database backup settings
  - Telegram report formatting/templates for per-database and summary backup results
  - legacy `data_manager.backup_data()` usage and tests
- Affected configuration:
  - `config/04_database.json`
  - `config/05_scheduler.json`
  - `config/config*.json.example`
- Affected docs:
  - `docs/development/database_backup_workflow_requirements.md`
  - `docs/DATABASE_BACKUP_IMPLEMENTATION.md`
  - `docs/features/scheduler_system.md`
  - `docs/telegram_task_manager.md`
  - configuration documentation
- Operational impact:
  - weekly backups become observable per database
  - missing stale database paths no longer block all valid database backups when configured to skip missing files
  - backup I/O is throttled to reduce contention with long-running daily and research tasks
