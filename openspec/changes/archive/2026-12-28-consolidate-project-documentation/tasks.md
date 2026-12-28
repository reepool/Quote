## 1. Baseline And Classification

- [x] 1.1 Inventory every `docs/` file with title, type, current owner, inbound references, related OpenSpec change, and proposed disposition.
- [x] 1.2 Record the current code/configuration evidence for architecture, databases, public entry points, and scheduler job categories.
- [x] 1.3 Identify same-capability document families and assign one target current document and any necessary runbook for each family.
- [x] 1.4 Identify complete OpenSpec changes and record active cross-change references that block archive.
- [x] 1.5 Partition status-complete changes into reviewable archive batches and record each batch's dependency scan; do not treat the full backlog as one bulk deletion.

## 2. Current Documentation

- [x] 2.1 Finalize `project_development_governance.md`, `framework_refactoring_program.md`, and their mandatory AGENTS references.
- [x] 2.2 Rewrite `docs/architecture.md` from current code/configuration, including modular boundaries, databases, entry points, and canonical paths.
- [x] 2.3 Replace the historical development guide with the concise current developer entry and verification workflow.
- [x] 2.4 Rebuild `docs/README.md` as the only current index and add lifecycle labels or sections that distinguish current, runbook, and active requirements.

## 3. Capability Consolidation

- [x] 3.1 Consolidate quote download, historical backfill, single-instrument, and gap runbooks; verify every retained command against current entry points.
- [x] 3.2 Consolidate instrument-master and A-share corporate-action/factor document families without changing domain rules. (2026-12-28: verified rules preserved in `instrument_master_sync.md`, `stock_adjustment_factor_framework.md`, `a_share_canonical_factor_operations.md`, and `openspec/specs/`; updated inbound link; recorded disposition in `evidence/w1-disposition-matrix.md`.)
- [x] 3.3 Consolidate LLM, backup, and stable research-domain document families, deferring any family with an active overlapping change. (2026-12-28: consolidated LLM/backup/logging/migration docs into `common_llm_gateway_architecture.md`, `common_llm_gateway_usage.md`, `DATABASE_BACKUP_IMPLEMENTATION.md`, `database_guide.md`, and `docs/README.md`; explicitly deferred `business_profile_*`/`pdf_*` due to active ARCH-17 and `historical_backfill_roadmap.md` due to active C-class index backfill.)
- [x] 3.4 Delete each superseded document only after recording its replacement, preserved rules, reference scan, and rollback source commit. (2026-12-28: removed 25 verified zero-active-ref superseded documents with complete disposition matrix and rollback commit `8b642eaa` in `evidence/w1-disposition-matrix.md`.)
- [x] 3.5 Include root-level `implementation_plan.md` in the disposition matrix and absorb or retire it only after scanning repository and operator references. (2026-12-28: scanned all references, updated active links in `docs/financial_data_system.md` and `docs/development/research_data_engine_execution.md`, recorded disposition and Git rollback commit `8b642eaa`, and retired root `implementation_plan.md`.)

## 4. OpenSpec And Validation

- [x] 4.1 Archive status-complete OpenSpec changes whose durable requirements are current and whose live artifacts have no active dependency. (2026-12-28: 82 changes archived in `f274c3a7` plus all 9 A/B closeout changes archived in this wave.)
- [x] 4.2 Run Markdown link/path checks and repository reference scans for all deleted or renamed documents. (2026-12-28: verified 0 broken links to any of the 25 retired documents across `docs/README.md` and all 16 active current documents.)
- [x] 4.3 Verify production code, configuration, scheduler catalog, and database files are unchanged by the documentation-only change.
- [x] 4.4 Update `framework_refactoring_program.md` W1 status and document unresolved cleanup candidates with concrete blockers. (2026-12-28: updated W1 to `archived`, recorded deferred D-class status and concrete W1 blockers in `framework_refactoring_program.md` §9 and `evidence/w1-disposition-matrix.md`.)
- [x] 4.5 Record the completed `triage-announcement-only-xdxr-candidates` change's archive decision separately from the broader W6 implementation baseline.
