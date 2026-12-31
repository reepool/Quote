# company-profile-post-retirement-modularization Specification

## Purpose
TBD - created by archiving change modularize-oversized-vertical-domain-modules. Update Purpose after archive.
## Requirements
### Requirement: Retained >1,500-line `research/company_profile/` modules SHALL be split into focused cohesive submodules
Building on archived `company-profile-dual-generation-retirement` (`ARCH-17` dual-generation retirement), the six retained oversized modules in `research/company_profile/` (`work_infra.py` 3,170L, `workpaper_review.py` 2,724L, `reads.py` 2,679L, `workpaper.py` 2,268L, `batch_service.py` 2,263L, `operations.py` 1,743L) MUST be decomposed into focused submodules ≤1,500 lines each (e.g., splitting `work_infra.py` into storage/work-queue/shared-asset-registration modules and `reads.py` into read-index, query-projection, and plan/export modules) while keeping zero legacy `business_profile_*` reachability.

#### Scenario: Phase 1 5,275-company corpus, read index, and batch dry-run remain 100% intact after modularization
- **WHEN** `CompanyProfileReadService` reads live `data/research/company_profile_research_v1_20261123` and `company_profile_read_index.sqlite3` and executes `run_company_profile_annual_batch(dry_run=True)` after splitting all six retained modules
- **THEN** zero V3 JSON files or SQLite rows are mutated, zero LLM calls occur, all single/batch/catalog/export/enrichment-plan outputs match pre-split golden snapshots, and every module in `research/company_profile/` is ≤1,500 lines

### Requirement: Company-profile Phase 2 architecture guardrails SHALL prevent logic backflow into legacy monoliths
Architecture fitness tests MUST enforce Phase 2 guardrails aligned with `docs/development/company_profile_annual_update_requirements.md`: new Phase 2 capabilities (1:1 snapshot + 1:N logical views, 6-mode routing, cross-period reconciliation, diff APIs) MUST reside in dedicated submodules under `research/company_profile/` and `api/company_profile_routes.py` and MUST NOT add company-profile business logic to `data_manager.py`, `scheduler/tasks.py`, or `api/routes.py`.

#### Scenario: Fitness gate blocks company-profile business backflow into core monoliths
- **WHEN** static AST checks scan `data_manager.py`, `scheduler/tasks.py`, and `api/routes.py` for new company-profile orchestration imports or logic outside existing thin bindings
- **THEN** any unauthorized backflow fails the fitness gate immediately

