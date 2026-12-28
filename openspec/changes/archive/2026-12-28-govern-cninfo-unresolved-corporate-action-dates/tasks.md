## 1. Applicability And State Projection

- [x] 1.1 Implement a versioned event/date applicability policy and pure state derivation helpers.
- [x] 1.2 Add the additive corporate-action resolution-state model and idempotent persistence/query operations.
- [x] 1.3 Add read-only API filters for governance state and unresolved workload.

## 2. Deterministic Stage Inputs

- [x] 2.1 Add optional source-event-key filters to CNInfo announcement discovery.
- [x] 2.2 Add optional source-event-key filters to CNInfo LLM candidate resolution.
- [x] 2.3 Preserve stable ordering, offsets, reviewed-event exclusion, and BSE source boundaries.

## 3. Full-Market Orchestration

- [x] 3.1 Implement bounded inventory and authoritative state refresh for current CNInfo events.
- [x] 3.2 Orchestrate discovery, resolution, state refresh, and optional factor rebuild scopes with stage logging and item-isolated failures.
- [x] 3.3 Report terminal, retryable, candidate, manual, unsupported, and factor-blocking counts with continuation state.

## 4. Scheduler Operations

- [x] 4.1 Add the manual full-market governance scheduler task and report formatter.
- [x] 4.2 Route the existing default-disabled incremental task through the same governance policy.
- [x] 4.3 Add scheduler configuration defaults that remain manual/dry-run guarded.

## 5. Tests And Verification

- [x] 5.1 Test applicability, terminal-state conservatism, evidence-unavailable retryability, and idempotent state projection.
- [x] 5.2 Test exact event-key stage routing, dry-run isolation, partial failures, scheduler delegation, and API filters.
- [x] 5.3 Run focused regression, compile, diff, OpenSpec strict validation, and a targeted live inventory dry run.

## 6. Role-Aware Announcement Discovery

- [x] 6.1 Implement trading-calendar effective-date candidates and role-clustered bounded search windows.
- [x] 6.2 Implement a common-gateway LLM title-classification schema, prompt, exact-ID validation, and bounded batching.
- [x] 6.3 Replace keyword hard filtering with LLM relevant/possibly-relevant/unrelated decisions while retaining lexical diagnostics only.
- [x] 6.4 Persist candidate and rejected title decisions in the existing evidence layer with prompt/model/request lineage.
- [x] 6.5 Add governance and scheduler parameters, stage logging, report diagnostics, and retry-safe failure handling.
- [x] 6.6 Test outlier dates, trading-day candidates, compensation-share titles, exact response coverage, dry-run isolation, and write persistence.
- [x] 6.7 Run focused regression, strict OpenSpec validation, and repeat the ten-event live dry run before permitting write mode.
