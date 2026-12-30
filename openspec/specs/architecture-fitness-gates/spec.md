# architecture-fitness-gates Specification

## Purpose
TBD - created by archiving change establish-architecture-fitness-gates-and-repo-hygiene. Update Purpose after archive.
## Requirements
### Requirement: CI workflow and local targets SHALL enforce offline architecture gates on the `master` branch
The CI configuration in `.github/workflows/test.yml` MUST trigger on `push` and `pull_request` events targeting `master` (replacing stale `main`/`develop` branch filters), and both CI and `Makefile` MUST expose a fast offline architecture-fitness and golden-invariant check entrypoint that runs without external network access and honors `TMPDIR=/home/python/Quote/data/QuoteBak`.

#### Scenario: Master branch push or pull request triggers fast offline architecture gate
- **WHEN** a commit is pushed to `master` or a pull request targets `master`
- **THEN** `.github/workflows/test.yml` triggers an offline fitness-gate job executing AST architecture assertions and the golden financial invariant test suite without calling external APIs or paid LLM endpoints

#### Scenario: Developer executes architecture gate locally via Makefile
- **WHEN** a developer runs `make check-arch` or `make test-golden`
- **THEN** the command runs through `scripts/quote_dev_env.sh` with `TMPDIR=/home/python/Quote/data/QuoteBak` and exits 0 only when all 5 fitness gates and golden financial invariant tests pass

### Requirement: Automated AST gates SHALL block reverse dependencies, `/tmp` hardcoding, and bare `except:` clauses
The architecture fitness test suite MUST statically scan all production Python files (`main.py`, `data_manager.py`, `api/`, `config/`, `data_sources/`, `database/`, `research/`, `scheduler/`, `utils/`) and enforce:
1. Zero new production imports of `scripts/`, `tests/`, or `openspec/`, locking the 8 pre-existing production→`scripts/` imports in a strict shrink-only allowlist until `ARCH-06` eliminates them;
2. Strict downward layer dependencies preventing domain, repository, provider, and shared-primitive modules from introducing new reverse imports of `api/`, `scheduler/`, `utils/task_manager/`, or `main.py`;
3. Zero hardcoded `/tmp` filesystem paths in executable production code (clearing the 5 existing occurrences in `data_sources/yfinance_source.py` and `research/financial_source_field_mapping.py`);
4. Zero bare `except:` handlers in production code (clearing `utils/tgbot.py:324`).

#### Scenario: Introducing a new production import from `scripts/` fails the gate
- **WHEN** any production module outside the 8-entry shrink-only allowlist adds `import scripts...` or `from scripts... import ...`
- **THEN** the architecture fitness test fails with the exact offending file path and line number

#### Scenario: Production codebase passes zero `/tmp` and zero bare `except:` assertions
- **WHEN** the static fitness suite runs after clearing `data_sources/yfinance_source.py:71`, `research/financial_source_field_mapping.py` (4 lines), and `utils/tgbot.py:324`
- **THEN** both the hardcoded `/tmp` check and the AST bare `except:` check report 0 violations across all production modules

### Requirement: Core monolith line-count ratchets SHALL lock `HEAD=b9365521` baselines and enforce new-file limits
The architecture fitness suite MUST enforce a shrink-only line-count ratchet anchored at `HEAD=b9365521` for the five controlled core monoliths (`data_manager.py` ≤38,776, `research/storage.py` ≤15,300, `scheduler/tasks.py` ≤14,136, `database/operations.py` ≤10,239, `api/routes.py` ≤5,061) and enforce a 1,500-line ceiling on newly introduced production Python files, permitting temporary growth only when explicitly registered with an owner, line budget, and sunset stage in the machine-readable ratchet exception registry synchronized with `docs/development/system_architecture_refactoring_requirements.md` §9.2.

#### Scenario: Unregistered growth in a controlled monolith blocks CI
- **WHEN** a change adds lines to `database/operations.py` beyond its locked ratchet ceiling without a registered §9.2 exception entry
- **THEN** the ratchet fitness test fails and reports the exact baseline ceiling, current line count, and required exception registration path

#### Scenario: Shrinking a controlled monolith passes and allows lowering the ratchet
- **WHEN** a refactoring slice removes lines from any of the five controlled monoliths
- **THEN** the ratchet fitness test passes and supports updating the stored baseline downward to permanently lock in the size reduction

### Requirement: Cold-startup budget harness and golden financial invariant suite SHALL provide repeatable offline regression baselines
The test suite MUST establish:
1. A repeatable offline cold-startup measurement harness capturing `main.py --help` wall time and top-level imported heavy-library sets (`akshare`, `yfinance`, `baostock`, `pytdx`, `paddleocr`, `fastapi`, `telethon`) so Stage 0B can flip hard budget thresholds without altering harness interfaces;
2. Green execution of repaired baseline unit tests (`test_models`, `test_operations`, `test_change_watermarks`, and baseline futures unit tests) plus a dedicated offline Golden Financial Invariant Suite verifying adjustment factors (including official reference-price and shareholder-return modes), financial PIT `available_at` truncation, three-state equity trading calendar admission, delisting/suspension point-in-time filtering, and canonical instrument code normalization.

#### Scenario: Golden financial invariant suite executes completely offline
- **WHEN** `pytest` runs the Golden Financial Invariant Suite with no network access and temporary SQLite files under `data/QuoteBak`
- **THEN** all invariant test cases pass deterministically with zero external HTTP calls and zero writes to production databases

