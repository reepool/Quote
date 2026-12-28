## Context

The project has several mature but independent A-share history paths. `DataManager.download_all_historical_data()` provides legacy batching and a global progress file, `ScheduledTasks.daily_data_backfill_range()` provides range-oriented quote repair, repair-universe governance includes inactive instruments and lifecycle clipping, `backfill_adjustment_factors()` updates production factors, and `FactorAuditManager` writes TDX-derived audit factors. Telegram commands invoke several of these paths directly, bypassing Scheduler dependency, concurrency, runtime, and result semantics.

The implementation must be additive because daily quote updates and existing operator commands are production workflows. The new workflow therefore needs its own manual task, defaults to planning only, reuses the existing quote and master APIs, and writes XDXR data only to the existing TDX audit table.

## Goals / Non-Goals

**Goals:**

- Provide one Scheduler-managed manual workflow for governed A-share historical backfill.
- Support explicit stage scopes for master readiness, calendar readiness, quotes, dividends, and factors.
- Include inactive and delisted stocks while respecting listed/delisted lifecycle dates.
- Make quote execution conditional on complete calendar coverage for the requested range.
- Preserve raw XDXR cash-dividend events even when factor calculation lacks a prior close.
- Make long runs resumable using parameter-bound checkpoints.
- Return one normalized structured result suitable for Scheduler and Telegram reporting.
- Preserve existing daily and historical task behavior unless the new task is explicitly invoked.

**Non-Goals:**

- Replacing the normal `daily_data_update` task or changing its schedule.
- Removing legacy `/backfill`, factor-audit, or gap-repair commands in this change.
- Writing TDX-derived rows to the production `adjustment_factors` table.
- Rebuilding historical master snapshots that are not present in the current local master model.
- Adding a new corporate-action database table in the first implementation.
- Automatically running a full-market production backfill after deployment.

## Decisions

### Add a dedicated manual orchestration task

Add `ScheduledTasks.a_share_daily_data_historical_backfill()` and configure it with `manual_only=true`, no cron trigger, `max_instances=1`, and `dry_run=true`. The method accepts strings or date objects and normalizes all parameters before any work starts. This isolates the new behavior from existing jobs while using Scheduler concurrency, timeout, dependency, and report delivery infrastructure.

Alternative considered: add only a configuration entry for `daily_data_backfill_range`. This fails because the current method does not accept Scheduler's injected `job_config`, does not return Scheduler status semantics, and does not orchestrate dividends or resumable stages.

### Use an internal stage pipeline rather than Scheduler dependency nodes

Master, calendar, quote, dividend, and factor stages share a frozen universe, checkpoint, and result manifest, so they run inside one task method in a deterministic sequence. Generic Scheduler dependencies remain available for external prerequisites, but are not used to pass a mutable full-market manifest between these tightly coupled stages.

Each stage returns `success`, `partial`, `failed`, `blocked`, `skipped`, or `dry_run`. A quote-stage blocker prevents later quote-dependent factor work but does not erase already persisted raw XDXR events.

Alternative considered: model every stage as a standalone Scheduler job. This would duplicate parameter and checkpoint resolution and make cross-stage resume state harder to reason about.

### Freeze a governed historical universe before network work

Resolve instruments through `get_repair_universe_instruments()` so inactive rows are included, apply existing historical lifecycle clipping, apply optional instrument IDs and limits, then store the resulting instrument/range manifest in the checkpoint. A current master refresh is optional and explicit; local master readiness and valid instrument identity are mandatory.

This avoids using current active-only membership as a historical stock universe and keeps retries stable even if current master data changes during a long run.

### Gate quote writes on trading-calendar coverage

For each target exchange, the calendar stage may refresh the requested range when writes are enabled and must then verify that local calendar rows cover every calendar date from the effective market start through the requested end. BSE dates before its configured market inception are excluded from required coverage. Missing coverage produces a `blocked` stage and quote provider requests do not start for that exchange.

The gate checks coverage rather than update row count because an idempotent calendar refresh can legitimately write zero rows.

### Use parameter-bound JSON checkpoints

Store checkpoints under `data/backfill_checkpoints/` using a stable hash of normalized exchanges, scopes, dates, instrument filters, lifecycle mode, and chunk size. Checkpoints use atomic replacement and record completed chunks/instruments by stage, stage counters, timestamps, and the frozen universe. `resume=true` reuses only an exact matching checkpoint; changed parameters produce a different checkpoint unless an explicit compatible checkpoint ID is supplied.

Dry runs never mark write stages complete. Operators can disable resume to execute again while relying on database upserts.

### Reuse `adjustment_factors_tdx` for raw XDXR history without destructive replacement

Fetch raw category-1 XDXR events through `TdxSource.get_xdxr_events()`, filter them to the governed lifecycle and requested dates, and upsert raw event fields using `(instrument_id, ex_date)`. New rows without a computed factor use neutral factor values and `validation_result=pending_factor_missing_pre_close`. Raw-event upsert preserves previously computed factor and validation fields on existing rows.

When the factor scope is selected, request TDX-derived factors separately and update rows for events with valid prior-close evidence. Events that remain uncomputable stay persisted and visible as pending.

Alternative considered: add a new raw corporate-action table immediately. A separate table is cleaner long term, but the existing audit table already has the required raw fields and unique key; avoiding a migration lowers deployment risk for this first unification.

### Extend existing quote backfill through optional parameters only

Add optional instrument filters and factor-sync controls to `update_daily_data_range()` while retaining current defaults. The orchestrator processes bounded chunks and checkpoints successful chunks. Existing callers see no behavior change.

### Standardize task result and reporting

The top-level result includes `status`, `dry_run`, `checkpoint_id`, normalized parameters, per-stage results, totals, warnings, errors, blockers, and bounded samples. `success` requires every requested write stage to finish without blockers; recoverable instrument failures produce `partial`; readiness failure produces `blocked`; dry-run planning returns `dry_run` and is recognized as a successful Scheduler execution.

### Separate plan-only dry runs from read-only provider scans

Keep the existing default `dry_run=true` behavior as a fast plan-only validation that performs no provider requests. Add an explicit `scan_sources=true` option that is valid only with dry-run mode. Source scans execute the TDX XDXR and optional factor derivation requests, collect real event, empty-response, timeout, and error counters, but never write business tables, update checkpoints, or mark chunks complete. The top-level result uses `scan_only` so operators can distinguish a completed provider scan from a plan-only dry run.

TDX XDXR requests must also defend against pytdx's silent stale-connection behavior. When an XDXR request returns empty, the source probes the same instrument for a daily bar. An empty probe triggers one connection refresh and one XDXR retry; a healthy bar probe confirms that the empty XDXR response is a legitimate provider-empty result. This avoids treating a dead TCP connection as evidence that a stock has no corporate actions.

## Risks / Trade-offs

- [TDX availability or rate limits make full-market XDXR history slow] -> Use bounded chunks, per-instrument timeouts, checkpoint after each chunk, and explicit source-empty/error counters.
- [pytdx can return an empty list on a stale TCP connection] -> Probe instrument bars after an empty XDXR response and retry once on a refreshed connection before classifying the instrument as provider-empty.
- [The existing TDX audit table mixes raw and derived semantics] -> Use explicit pending validation states and preserve computed fields during raw upsert; document a future normalized corporate-action table as follow-up work.
- [A current master refresh can change the target universe] -> Refresh only before freezing the manifest and bind the frozen universe to the checkpoint.
- [Calendar sources can contain historically invalid rows] -> Apply exchange inception bounds and require contiguous range coverage instead of trusting row existence alone.
- [Chunked quote calls can repeat production factor sync] -> Let the orchestrator control factor synchronization and keep existing range-backfill defaults for legacy callers.
- [Checkpoint files can become stale] -> Bind them to normalized parameters and expose timestamps/status; never infer compatibility from filename alone.
- [Full-history runs are operationally expensive] -> Default to dry-run, support instrument filters and limits, and require an explicit write invocation.

## Migration Plan

1. Add the OpenSpec contracts and focused unit tests.
2. Add non-destructive raw XDXR persistence and pending-factor behavior.
3. Add checkpoint and calendar-readiness helpers.
4. Add the manual Scheduler task and configuration with `dry_run=true`.
5. Run unit and regression tests without executing live full-market downloads.
6. Perform an operator dry run, then a small instrument-limited write smoke test before any full-history run.

Rollback consists of disabling the new Scheduler config entry. Existing jobs and tables remain compatible; rows written to `adjustment_factors_tdx` are idempotent audit rows and do not affect production adjustment factors.

## Open Questions

- A separate normalized corporate-action table remains desirable if XDXR events become a primary production data product rather than an audit/dividend source.
- Full-market chunk size and TDX request pacing should be tuned from limited write runs before production backfill.
