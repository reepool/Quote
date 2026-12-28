## 1. Configuration And Planning

- [x] 1.1 Add `database_backup_config` defaults and examples covering backup directory, filename pattern, timestamp format, default retention of 3, missing-file policy, notification flags, and performance controls
- [x] 1.2 Define current default database entries for `quotes`, `research`, `financials`, `valuation`, `futures`, and `fx`
- [x] 1.3 Remove stale `market_data.db` from production backup defaults or mark it disabled/non-blocking if retained as compatibility config
- [x] 1.4 Add config validation for duplicate paths, invalid filename templates, invalid retention values, invalid globs, and invalid performance settings
- [x] 1.5 Add deprecation diagnostics for legacy `backup_config` and `database_config.backup_enabled` production-backup semantics

## 2. Backup Service

- [x] 2.1 Create a database backup service module with typed config/result models for backup plans, per-database results, cleanup results, and run summaries
- [x] 2.2 Implement explicit-source and glob-discovery resolution with enabled flags, duplicate suppression, and skip-missing behavior
- [x] 2.3 Implement backup target preflight including directory creation, NAS/mount safety checks, and free-space checks
- [x] 2.4 Implement SQLite online backup with configurable page chunks, chunk sleep, busy timeout, and default serial database execution
- [x] 2.5 Implement per-database artifact validation with file existence, non-zero size, SQLite open, bounded small-file `PRAGMA quick_check`, and configurable large-file open-only validation
- [x] 2.6 Implement per-database retention cleanup using filename patterns and per-database `max_backup_files`
- [x] 2.7 Ensure required database failures produce unsuccessful final structured results while preserving partial success details

## 3. Scheduler Integration

- [x] 3.1 Refactor `scheduler.tasks.database_backup` to call the unified backup service and return failure when required backup outcomes fail
- [x] 3.2 Remove production backup execution from `weekly_data_maintenance`
- [x] 3.3 Update weekly maintenance report data so it no longer reports database backup success unless backup is represented as an explicit dependency result
- [x] 3.4 Confirm `database_backup` remains the only scheduled weekly production backup entry point in `config/05_scheduler.json`
- [x] 3.5 Keep manual compatibility surfaces only if they are clearly documented as non-production or migrated to the unified service

## 4. Telegram And Observability

- [x] 4.1 Add per-database Telegram notification payloads for success, failure, and skip outcomes
- [x] 4.2 Add final database backup summary notification with success, failure, skipped, cleanup, duration, target directory, and final status
- [x] 4.3 Add stage logs for plan resolution, preflight, each database start, progress, validation, cleanup, and summary
- [x] 4.4 Ensure scheduler logs and task results do not mask backup failure behind wrapper-level APScheduler success

## 5. Tests

- [x] 5.1 Add unit tests for config parsing, explicit sources, glob discovery, duplicate suppression, disabled databases, and missing-file policies
- [x] 5.2 Add SQLite fixture tests proving online backup artifacts pass `PRAGMA quick_check`
- [x] 5.3 Add retention tests for default 3-file retention and per-database retention overrides
- [x] 5.4 Add failure-policy tests for missing databases, busy/invalid databases, validation failure, and continue-vs-stop behavior
- [x] 5.5 Add scheduler task tests proving `database_backup` propagates failed backup results
- [x] 5.6 Add weekly maintenance tests proving it no longer invokes the legacy production backup path or misreports backup success

## 6. Documentation And Validation

- [x] 6.1 Update `docs/DATABASE_BACKUP_IMPLEMENTATION.md` from obsolete summary to the new unified workflow description after implementation
- [x] 6.2 Update scheduler, Telegram task manager, and configuration docs to match the new single-entry backup workflow
- [x] 6.3 Update `docs/development/database_backup_workflow_requirements.md` with any implementation decisions that differ from the initial requirements
- [x] 6.4 Run targeted backup tests and scheduler tests
- [x] 6.5 Run OpenSpec validation for the change and full spec set
