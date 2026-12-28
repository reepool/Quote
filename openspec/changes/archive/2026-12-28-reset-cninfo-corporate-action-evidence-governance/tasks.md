## 1. Reset And Evidence Lifecycle

- [x] 1.1 Add database operations that preview and delete selected non-resolved CNInfo evidence, analyses, reviews, terms, states, and unreferenced documents while preserving resolved-event lineage.
- [x] 1.2 Add research-storage cleanup for corporate-action announcement audit and scan-state rows selected for rebuild.
- [x] 1.3 Add a dry-run-first, explicit-confirmation manual scheduler reset task with bounded parameters and Telegram summary.

## 2. Applicability And Candidate Routing

- [x] 2.1 Add deterministic A-share scope-mismatch classification for explicit old/restricted/non-A shareholder distributions.
- [x] 2.2 Project consistent LLM `non_effective` and `scope_mismatch` applicability into terminal non-blocking states.
- [x] 2.3 Restrict semantic candidates to implementation-grade announcement roles and retain other titles as context/rejected evidence.
- [x] 2.4 Prevent unclassified legacy evidence from making an event eligible for semantic resolution.

## 3. Archive Boundary And Audit Identity

- [x] 3.1 Add best-anchor calculation and terminal `official_archive_unavailable` handling for complete no-candidate scans before 2002-01-01.
- [x] 3.2 Keep post-cutoff no-candidate events retryable/reviewable and preserve CNInfo/TDX source isolation.
- [x] 3.3 Add event and bounded-window identity to common announcement scan scopes and reports.

## 4. Verification And Documentation

- [x] 4.1 Add unit tests for reset preservation/deletion boundaries and dry-run behavior.
- [x] 4.2 Add tests for applicability, candidate tiers, legacy exclusion, archive cutoff, and event-window scan identities.
- [x] 4.3 Update CNInfo corporate-action requirements and operator commands for reset then rebuild.
- [x] 4.4 Run focused database, discovery, governance, scheduler, and LLM-resolution tests plus OpenSpec validation.
