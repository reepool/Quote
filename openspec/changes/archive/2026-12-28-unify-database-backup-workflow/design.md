## Context

Quote currently has two database backup paths:

- `database_backup` is a standalone scheduled task, but it reads a stale explicit source list containing `data/market_data.db`. Because the task validates all configured sources before copying any database, one missing file blocks the whole backup run.
- `weekly_data_maintenance` still contains a legacy call to `data_manager.backup_data()`, which is single-database oriented and not aligned with the NAS backup workflow. Its maintenance report can show database backup success based on input flags rather than actual production backup artifacts.

The platform now stores production data in several SQLite databases under `data/`, including large files such as `financials.db` and `quotes.db`. Backups may overlap with daily quote updates, futures/FX sync, valuation jobs, and research maintenance. The replacement workflow needs to be SQLite-safe, throttled, configurable, and observable per database.

## Goals / Non-Goals

**Goals:**

- Provide one production backup entry point: the scheduled `database_backup` job.
- Move backup behavior behind a unified configuration and service layer.
- Support explicit database entries plus automatic `data/*.db` discovery.
- Support per-database retention, defaulting to 3 files.
- Use SQLite online backup with chunking and busy timeout instead of raw file copy for SQLite databases.
- Send Telegram notifications for each database result and for the overall run.
- Remove production backup behavior and misleading report text from `weekly_data_maintenance`.
- Keep NAS mount safety checks visible before large writes.

**Non-Goals:**

- Implement incremental or differential backups.
- Add cloud, SSH, object storage, or remote replication backends.
- Redesign all scheduler reporting.
- Guarantee zero performance impact during backup; the goal is bounded and observable impact.
- Replace manual one-off maintenance scripts that create explicit safety backups for migrations.

## Decisions

### Decision 1: Introduce a Backup Service Boundary

Implement a focused database backup service, for example `scheduler/database_backup.py` or `services/database_backup.py`, and keep `scheduler/tasks.py` as the task orchestration surface.

Rationale:

- Backup source resolution, validation, copying, retention, and notification are currently mixed into scheduler task code.
- A service boundary allows unit testing without starting APScheduler or Telegram.
- The scheduler task can remain responsible for task lifecycle, dependency reporting, and operator notifications.

Alternative considered: keep expanding `scheduler/tasks.py`. This is lower-effort initially but would preserve the current coupling and make the next failure harder to diagnose.

### Decision 2: Use `database_backup_config` as the New Contract

Add a unified `database_backup_config` object with explicit database entries, discovery globs, target directory, filename templates, missing-file policy, per-database retention, notification flags, and performance settings.

Rationale:

- `backup_config` and `database_config.backup_enabled` currently mean different things in different paths.
- A new top-level name makes migration visible and reduces ambiguity.
- Compatibility aliases can be read during rollout, but the production contract should be explicit.

Alternative considered: mutate the existing `backup_config`. This avoids config churn but keeps old semantics ambiguous and makes it easier for stale fields like `market_data.db` to block the task again.

### Decision 3: Prefer SQLite Online Backup

Use Python's SQLite backup API for SQLite databases, with configurable page chunks and sleep between chunks.

Rationale:

- Raw copying a SQLite file while writes are active can create inconsistent backups, especially when WAL or SHM files are involved.
- Online backup is built for concurrent SQLite usage and can be throttled.
- Chunking gives an operational lever to reduce I/O pressure during long backups.

Alternative considered: direct `shutil.copy2`. It is simpler and may be faster, but it is not safe enough for active SQLite databases and does not provide backpressure controls.

### Decision 4: Serialize Databases by Default

Default `max_parallel_databases` to 1.

Rationale:

- The biggest risk is disk saturation and SQLite lock contention during large copies.
- Serial execution is easier to reason about and easier to report.
- Parallelism remains configurable for future small databases if evidence supports it.

Alternative considered: parallel backup of all databases. This improves wall-clock time but increases I/O contention and makes daily job overlap worse.

### Decision 5: Report Per-Database Results as First-Class Outcomes

Each database backup result should include status, source path, backup path, size, duration, validation result, cleanup result, and error summary. The scheduler task result should return `False` if any required database fails.

Rationale:

- APScheduler can log "executed successfully" even when a task catches exceptions internally.
- Operators need to know whether the data task succeeded, not merely whether the wrapper returned.
- Per-database results make partial success and skip behavior auditable.

Alternative considered: only send final summary. This is too coarse for long-running backups where one database may fail after several successful copies.

### Decision 6: Make Large-Database Validation Bounded

Small backup files should still run `PRAGMA quick_check`, but large backup files should use configurable open-only validation by default during the weekly backup window.

Rationale:

- `PRAGMA quick_check` scans the backup file and can take longer than the online backup itself for tens-of-GB databases on NAS.
- A long validation query can block the scheduler task from reporting per-database completion and prevent later databases from starting.
- SQLite online backup already creates a consistent destination database; open-only validation confirms the artifact is non-empty and SQLite-readable, while full quick-check can be run separately as an operator action.

Alternative considered: always run `PRAGMA quick_check`. This maximizes validation strength but is operationally unsafe for the weekly workflow once `financials.db` grows into tens of GB.

## Risks / Trade-offs

- [Risk] SQLite online backup can still wait behind long writers. -> Mitigation: configure busy timeout, per-database failure policy, progress logs, and continue/stop behavior.
- [Risk] Backup duration can become long with `financials.db`. -> Mitigation: default serial execution, chunk sleep controls, per-database timeouts, large-database validation thresholds, and per-database notifications so operators see progress.
- [Risk] NAS mount detection can be environment-specific. -> Mitigation: implement conservative checks and allow explicit configured expected mount prefixes or device ids; fail closed if the target appears to be a local fallback directory.
- [Risk] Compatibility aliases may hide old config mistakes. -> Mitigation: log deprecation warnings and update config examples/docs as part of the same change.
- [Risk] Skipping missing explicit databases could hide a typo. -> Mitigation: default behavior should be explicit in config; skipped databases must be visible in summary notifications and logs.

## Migration Plan

1. Add the unified backup config with current expected databases: `quotes`, `research`, `financials`, `valuation`, `futures`, and `fx`.
2. Implement the backup service and result models.
3. Move `database_backup` task to the service and ensure its boolean result reflects required database outcomes.
4. Remove backup execution from `weekly_data_maintenance` and update its report content.
5. Update configuration examples and operator docs.
6. Add unit tests for config resolution, online backup validation, retention, missing-file policy, and weekly maintenance cleanup.
7. Run a small fixture backup smoke test locally.

Rollback:

- Restore the previous scheduler/config files if the new service cannot run.
- Do not delete existing backup artifacts during rollback.
- Keep manual migration scripts that create explicit safety backups independent from the scheduled production backup workflow.

## Open Questions

- Should NAS mount validation require a configured expected filesystem/source, or is "not the same filesystem as `data/`" sufficient for the first implementation?
- Should per-database notifications include full absolute paths or project-relative paths to reduce Telegram noise?
