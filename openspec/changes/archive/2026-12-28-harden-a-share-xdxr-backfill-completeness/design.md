## Context

The unified manual A-share historical backfill already freezes a governed universe, downloads TDX category-1 XDXR events, preserves raw cash/bonus/rights fields, derives audit factors when prior-close evidence exists, and checkpoints successful chunks. A live full-market run showed that chunk success is weaker than business completeness: inactive stocks without `delisted_date` were excluded, missing historical quotes left pending factors, and the final report omitted both conditions.

The implementation must remain additive. TDX rows stay isolated in `adjustment_factors_tdx`, production factors stay routed through BaoStock/AkShare, daily jobs are unchanged, and potentially expensive quote repair requires an explicit operator option.

## Goals / Non-Goals

**Goals:**

- Prevent inactive A-share stocks with usable local terminal evidence from being silently omitted.
- Make pending-factor quote repair available inside the unified manual workflow without enabling it by default.
- Compare TDX event-date coverage with independent production factor sources.
- Make the top-level task status reflect business completeness rather than only provider/chunk execution.
- Return bounded, actionable diagnostics and retain idempotent checkpoint behavior.

**Non-Goals:**

- Do not infer or persist an official `delisted_date` from local quotes.
- Do not promote TDX audit factors into `adjustment_factors`.
- Do not automatically run full-history quote repair in existing commands.
- Do not treat provider-empty instruments as proven complete without independent evidence.
- Do not add a database table or external dependency.

## Decisions

### Use a degraded last-quote lifecycle boundary without mutating master data

For inactive/delisted SSE, SZSE, or BSE stocks with no `delisted_date`, historical repair-universe resolution will load the latest local quote date. When present, that date becomes a bounded terminal window with reason `a_share_stock_delisted_last_quote_fallback` and `degraded_fallback=true`. The instrument remains eligible, but diagnostics and completeness status expose the degraded evidence.

This is preferred to `override_lifecycle_filter`, which removes bounds, and to writing an inferred date into master data, which would misrepresent local evidence as an official lifecycle fact.

### Keep historical quote repair explicit and reuse the existing service

Add `repair_pending_factor_quotes=false` to the manual task. When enabled with `factors` in write mode, the task queries pending XDXR instruments, calls the existing delisted A-share quote backfill for the bounded instrument set, and re-runs XDXR factor derivation for those instruments. Final pending counts are read from persisted audit rows, so reporting is based on database state rather than additive retry counters.

The option is rejected for dry-run/source-scan modes and is part of checkpoint identity. This avoids surprising network work and prevents a checkpoint created under one repair policy from being reused under another.

### Reconcile event dates against existing independent production sources

Add a local completeness audit that reads TDX XDXR rows and non-unit production factor rows from `adjustment_factors` for the requested instruments and date range. Production rows retain their `source` values, normally BaoStock or AkShare. The audit reports overlap, TDX-only, reference-only, source distribution, pending rows, affected instruments, and bounded samples.

Exact event-date coverage is used as evidence; factor-value equivalence is not used as a hard gate because provider cumulative-factor semantics differ. Reference-only dates make completeness `partial`; TDX-only dates are reported but do not by themselves prove a TDX omission.

### Separate execution status from completeness status

The corporate-action stage may execute all chunks successfully while a new `completeness` stage returns `partial`. The top-level result returns `partial` when any of the following remain: pending factors, unresolved inactive-without-boundary exclusions, degraded A-share lifecycle fallbacks, provider errors/timeouts, or reference-only events. `success` means both execution and completeness gates passed.

Provider-empty instruments remain visible as a warning counter. They only become a hard failure when independent reference rows show an event missing from TDX.

### Persist only stable checkpoint summaries

Checkpoint summaries will include final corporate-action and completeness counters, but detailed samples remain bounded in the task result. Resume continues to skip completed provider chunks; local completeness reconciliation always runs after resume so final status reflects current database state.

## Risks / Trade-offs

- [Last local quote is not an official delisting date] -> Mark it degraded, never persist it into master data, and keep the final task `partial` until authoritative lifecycle data is available.
- [Production factor dates can contain provider-specific resets] -> Exclude unit baselines, report source provenance, and use reference-only rows as review evidence rather than deleting or rewriting either dataset.
- [Opt-in quote repair can be expensive] -> Restrict it to pending instruments and reuse lifecycle-clipped, timeout-aware, idempotent quote backfill.
- [A first run can discover pending rows only after XDXR download] -> Run the optional repair after the provider pass and then re-derive only the affected instruments.
- [Resume counters can differ from the original execution counters] -> Read final pending and reconciliation counts from persisted database state instead of relying only on current-run additive counters.

## Migration Plan

1. Add lifecycle fallback and focused repair-universe tests.
2. Add pending summary, local reconciliation, optional quote repair, and tests.
3. Add scheduler completeness gates, report fields, and checkpoint summaries.
4. Run focused unit tests, compile checks, and OpenSpec validation.
5. Run a dry-run and a small write-mode sample before any full-market repair.

Rollback is configuration and code only: omit `repair_pending_factor_quotes`, disable the manual task if necessary, and revert the additive completeness logic. Existing database rows remain compatible and no schema rollback is required.

## Open Questions

- Official exchange lifecycle evidence should eventually replace the degraded last-quote boundary for the seven affected SSE stocks.
- Persistent normalized corporate-action reconciliation records remain a future option if event-level review needs workflow state beyond bounded task reports.

## Verification Notes

- Focused lifecycle, XDXR persistence, helper, and scheduler tests passed.
- Python compile checks passed for the modified runtime and test modules.
- Local read-only smoke validation produced 5,864 governed candidates, seven degraded last-quote fallbacks, 273 pending factors across 24 instruments, and 665 BaoStock/AkShare reference-only event dates.
- Strict OpenSpec validation passed. Ruff was not available in the project Python environment.
