## 1. Lifecycle Completeness

- [x] 1.1 Load latest local quote dates for inactive A-share stocks that lack `delisted_date` during historical repair-universe resolution.
- [x] 1.2 Admit those stocks with a degraded last-quote terminal boundary and preserve explicit diagnostics without mutating master data.
- [x] 1.3 Add focused tests for bounded fallback inclusion and unresolved lifecycle exclusion.

## 2. Persisted XDXR Completeness Audit

- [x] 2.1 Add a persisted pending-factor summary with affected instruments, cash-event counts, and bounded samples.
- [x] 2.2 Add local event-date reconciliation between `adjustment_factors_tdx` and non-unit BaoStock/AkShare production factors.
- [x] 2.3 Add tests for overlap, TDX-only, reference-only, unavailable-reference, and pending-factor results.

## 3. Optional Pending Quote Repair

- [x] 3.1 Add and validate the checkpoint-bound `repair_pending_factor_quotes` task parameter.
- [x] 3.2 Reuse the delisted A-share quote backfill for pending instruments and re-run factor derivation when explicitly enabled.
- [x] 3.3 Add tests for disabled behavior, incompatible dry-run behavior, bounded repair execution, and remaining pending reporting.

## 4. Scheduler Quality Gates And Reporting

- [x] 4.1 Add completeness and pending-quote-repair stages to structured results and checkpoints.
- [x] 4.2 Return `partial` for pending factors, unresolved lifecycle exclusions, degraded A-share lifecycle fallbacks, provider failures, or reference-only events.
- [x] 4.3 Expand Telegram reporting with full corporate-action counters, completeness counters, and remediation samples.
- [x] 4.4 Add scheduler tests covering success, partial, resume, and report formatting semantics.

## 5. Verification And Documentation

- [x] 5.1 Update historical backfill operator documentation and configuration examples.
- [x] 5.2 Run focused unit tests and Python compile checks.
- [x] 5.3 Validate the OpenSpec change and record implementation verification notes.
