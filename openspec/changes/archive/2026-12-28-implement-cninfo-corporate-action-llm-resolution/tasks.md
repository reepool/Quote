## 1. Storage and Document Artifacts

- [x] 1.1 Add additive database models for corporate-action document artifacts, page text, LLM analysis results, and resolution reviews
- [x] 1.2 Add idempotent database operations for artifact/page/analysis persistence and paginated lineage/review queries
- [x] 1.3 Implement governed CNInfo PDF download, immutable archive, native page extraction, and optional OCR adapter behavior
- [x] 1.4 Add storage and document fixture tests for invalid PDF, idempotency, page hashes, and OCR-unavailable handling

## 2. Company-Action LLM Adapter

- [x] 2.1 Define the versioned company-action request/response JSON Schema and business enums
- [x] 2.2 Implement bounded page selection and event-scoped prompts through `LlmClientProtocol`
- [x] 2.3 Implement exact quote/date/unit/stage/conflict gates and candidate-only result normalization
- [x] 2.4 Add fake-client tests for valid dates, missing economic fields, hallucinated dates, expected/cancelled language, and conflicting candidates

## 3. Historical and Incremental Orchestration

- [x] 3.1 Add a DataManager workflow that selects unresolved candidate events and runs document/LLM stages in bounded batches
- [x] 3.2 Add deterministic checkpoint/resume, input/version identity, per-event failure isolation, and classified reporting
- [x] 3.3 Support future incremental partial events by optionally running candidate discovery before analysis without treating no-candidate events as complete
- [x] 3.4 Add orchestration tests for dry-run/write isolation, continuation offsets, resume, idempotency, and partial failures

## 4. Review, API, and Factor Boundaries

- [x] 4.1 Add read-only API queries for document, analysis, gate, review-queue, and event-lineage status
- [x] 4.2 Add explicit review validation and persistence for resolved/rejected/conflict decisions with reviewer lineage
- [x] 4.3 Ensure factor derivation reads only one non-conflicting reviewed resolved date and retains raw CNInfo fields unchanged
- [x] 4.4 Add API/review/factor tests for missing evidence, conflicting dates, candidate leakage, and successful reviewed resolution

## 5. Scheduler and Operations

- [x] 5.1 Add a manual scheduler task and Telegram report for bounded CNInfo company-action LLM resolution
- [x] 5.2 Add default-disabled incremental scheduler configuration and operator/LLM profile gates
- [x] 5.3 Document dry-run, targeted pilot, historical pagination, resume, review, and incremental operating commands
- [x] 5.4 Add scheduler/task-manager parsing and default-disabled regression tests

## 6. Verification

- [x] 6.1 Run focused database, document, LLM adapter, DataManager, scheduler, API, and factor tests
- [x] 6.2 Run existing CNInfo backfill, discovery, factor, and common LLM gateway regressions
- [x] 6.3 Perform a final review for source isolation, evidence lineage, secret redaction, production-factor non-impact, and unrelated-worktree isolation

## 7. Post-review correctness hardening

- [x] 7.1 Bind every extracted economic value to a matching official quote and compatible source event type
- [x] 7.2 Require action-specific reviewed field completeness before unblocking partial factor events
- [x] 7.3 Apply reviewed overlays only to missing or quality-governed zero-placeholder fields
- [x] 7.4 Enforce one event-level prompt budget with truncation lineage and fail-closed validation
- [x] 7.5 Reject unconfigured OCR requests and add an explicit immutable-document refresh control
- [x] 7.6 Add targeted tests and rerun CNInfo, factor, scheduler, API, database, and common LLM regressions
