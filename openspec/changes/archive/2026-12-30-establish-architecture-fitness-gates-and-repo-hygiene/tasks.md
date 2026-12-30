## 1. Pre-Flight Baseline & Front-Loaded Static Violation Cleanup

- [x] 1.1 Record baseline `git status --short --branch` and verify `TMPDIR=/home/python/Quote/data/QuoteBak` is mounted and writable via `scripts/quote_dev_env.sh`.
- [x] 1.2 Replace the hardcoded `/tmp/py-yfinance` cache path at `data_sources/yfinance_source.py:71` with a `QuoteBak`-backed cache path respecting `TMPDIR`, and clear the 4 hardcoded `/tmp/quote_*.json` path literals at `research/financial_source_field_mapping.py:230,266,479,502`.
- [x] 1.3 Replace the bare `except:` at `utils/tgbot.py:324` with an explicit narrow exception handler and add unit regression coverage.

## 2. Five Automated Architecture Fitness Gates

- [x] 2.1 Create `tests/architecture/ratchet_baseline.json` encoding the `HEAD=b9365521` line ceilings for the 5 controlled monoliths (`data_manager.py` 38,776, `research/storage.py` 15,300, `scheduler/tasks.py` 14,136, `database/operations.py` 10,239, `api/routes.py` 5,061), the 8-entry shrink-only `scripts/` import allowlist, existing >1,500-line file baseline, and structured §9.2 exception schema.
- [x] 2.2 Implement `tests/architecture/test_architecture_fitness.py` covering Gate 1 (zero new production imports of `scripts/`, `tests/`, `openspec/`), Gate 2 (downward layer dependency rules), Gate 3 (core monolith ratchet & 1,500-line new-file ceiling), and Gate 4 (zero `/tmp` hardcoding & zero bare `except:` in production code).
- [x] 2.3 Implement Gate 5 (`tests/architecture/test_cold_startup_budget.py`) measuring `main.py --help` subprocess wall time and heavy-library import set (`akshare`, `yfinance`, `baostock`, `pytdx`, `paddleocr`, `fastapi`, `telethon`) in baseline-report mode ready for Stage 0B hard threshold enforcement.

## 3. Repository Hygiene & Production Logging Normalization

- [x] 3.1 Verify zero unmerged commits or uncommitted edits inside the 5 `.worktrees/` directories (`add-daily-sync-change-watermarks`, `financial-pit-pair-efficiency`, `financial-reconciliation-efficiency`, `financial-reconciliation-integration`, `integrate-daily-sync-change-watermarks`), then remove them via `git worktree remove` and `git worktree prune`.
- [x] 3.2 Remove the 6 ad-hoc root test scripts (`test_akshare.py`, `test_data_api.py`, `test_db.py`, `test_db2.py`, `test_env.py`, `test_requests_v8.py`) and 0-byte `CLAUDE.md`, confirming zero production or test imports break.
- [x] 3.3 Update `config/01_log.json` to remove the 3 dangling deleted `research.business_profile_*` module entries and change `Scheduler`, `TaskManager`, `TelegramBot`, and `Report` default log levels from `DEBUG` to `INFO`; verify logging initialization tests pass.

## 4. Baseline Test Repairs, Golden Financial Invariant Suite & CI Wiring

- [x] 4.1 Diagnose and fix existing offline unit test failures/hangs (`test_models`, `test_operations`, `test_change_watermarks`, and baseline futures test failures `FUT-QUALITY-001`/`FUT-CALENDAR-002` etc.) without relaxing financial assertions or skipping broken checks.
- [x] 4.2 Assemble the offline Golden Financial Invariant Suite (marker/entrypoint covering adjustment factors incl. official reference-price & shareholder-return modes, financial PIT `available_at`, three-state equity trading calendar admission, delisting/suspension point-in-time filtering, and canonical instrument codes).
- [x] 4.3 Update `.github/workflows/test.yml` to target `master` (replacing `main`/`develop`) and add a fast offline `architecture-gate` job; add `check-arch` and `test-golden` targets to `Makefile`.

## 5. Verification, Ledger Sync & Archive

- [x] 5.1 Execute `make check-arch` and `make test-golden` offline under `scripts/quote_dev_env.sh` and confirm 100% green results with zero temporary artifacts left outside `data/QuoteBak`.
- [x] 5.2 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-23` -> `completed`/`archived`, `ARCH-24`/`ARCH-28` Stage 0 notes), clean temporary test artifacts, validate with `openspec validate establish-architecture-fitness-gates-and-repo-hygiene --strict`, and archive the change.
