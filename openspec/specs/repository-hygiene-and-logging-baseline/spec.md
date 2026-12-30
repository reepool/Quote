# repository-hygiene-and-logging-baseline Specification

## Purpose
TBD - created by archiving change establish-architecture-fitness-gates-and-repo-hygiene. Update Purpose after archive.
## Requirements
### Requirement: Repository root and stale worktrees SHALL be free of obsolete ad-hoc test artifacts
Before Stage 0B and subsequent refactoring slices begin, the repository MUST remove the 6 ad-hoc root diagnostic scripts (`test_akshare.py`, `test_data_api.py`, `test_db.py`, `test_db2.py`, `test_env.py`, `test_requests_v8.py`), the empty 0-byte `CLAUDE.md`, and the 5 completed historical `.worktrees/` directories (`add-daily-sync-change-watermarks`, `financial-pit-pair-efficiency`, `financial-reconciliation-efficiency`, `financial-reconciliation-integration`, `integrate-daily-sync-change-watermarks`) after verifying none holds unmerged unique work, without disturbing any active uncommitted user files or production data directories.

#### Scenario: Root hygiene cleanup preserves repository integrity and active work
- **WHEN** the Stage 0A hygiene cleanup completes
- **THEN** none of the 6 ad-hoc root `test_*.py` files, 0-byte `CLAUDE.md`, or 5 completed historical `.worktrees/` remain, `git worktree list` reports only the active primary workspace, and all production tests and pre-existing user changes remain intact

### Requirement: Production logging configuration SHALL contain zero dangling deleted modules and default noisy core modules to `INFO`
`config/01_log.json` MUST remove the 3 dangling `DEBUG` module configurations whose source modules were physically deleted by `ARCH-17` (`research.business_profile_semantic_extraction`, `research.business_profile_semantic_runtime`, `research.business_profile_async_production`) and MUST set production default logging levels for `Scheduler`, `TaskManager`, `TelegramBot`, and `Report` from `DEBUG` to `INFO` while preserving all log file paths (`sys.log`, `task.log`, `access.log`), rotation policy, and structured format.

#### Scenario: Logging manager initializes cleanly with normalized production levels
- **WHEN** the logging subsystem loads `config/01_log.json` after Stage 0A
- **THEN** no deleted `research.business_profile_*` module key exists in `logging_config.modules`, `Scheduler`/`TaskManager`/`TelegramBot`/`Report` default to `INFO`, and log separation across `sys.log`, `task.log`, and `access.log` continues operating identically

