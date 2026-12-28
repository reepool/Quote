## Context

`financial_disclosure_incremental_sync` builds maintenance candidates from new CNInfo announcements, existing pending states, and local-core gaps across the configured rolling report-period window. The task already has lifecycle concepts such as `pre_listing_period` and `post_delisting_or_no_disclosure`, but the recent production run showed many 2024/2025 local-core gaps for instruments listed in late 2025 or 2026 being routed to CNInfo data20 and Sina/THS repair with `lifecycle_classification=null`.

The correct financial interpretation is that a company cannot have listed-company disclosure obligations before its listing date. Those periods must be recorded as accepted lifecycle gaps, not treated as source failures.

## Goals / Non-Goals

**Goals:**

- Ensure every local-gap candidate is constructed from an instrument record that includes lifecycle fields required by `_classify_report_period_lifecycle`.
- Prevent `pre_listing_period` and existing accepted lifecycle classifications from entering CNInfo/Sina/THS repair routing.
- Preserve current status storage semantics in `financial_disclosure_event_state`.
- Add regression coverage that fails if a pre-listing report period increments CNInfo or fallback attempts.
- Document the operational interpretation of accepted lifecycle gaps versus real source failures.

**Non-Goals:**

- Do not change financial database schema.
- Do not change CNInfo data20 parser or source profile semantics.
- Do not manually rewrite historical production state rows in this change.
- Do not alter the configured report-period rolling window.

## Decisions

1. Use the active instrument loader as the lifecycle source of truth.

   The maintenance service already receives instruments through `_load_active_instruments()`. The fix should ensure this loader returns `listed_date` and `delisted_date` from the instrument master path used by other research tasks. This avoids duplicating lifecycle lookups in every candidate branch.

2. Keep lifecycle filtering in candidate/application flow, not in the repair router.

   The repair router should only decide source order for valid repair targets. Lifecycle-ineligible periods are not repair targets, so they should be accepted before `_run_targeted_import()` is called. This keeps CNInfo/Sina/THS source metrics meaningful.

3. Store lifecycle-accepted rows as existing accepted disclosure states.

   Reuse `accepted_disclosure_gap` with classification `pre_listing_period` and metadata `lifecycle_classification=pre_listing_period`. This preserves current reporting and storage contracts while correcting source routing.

4. Treat existing stale pending rows with newly available lifecycle evidence as accepted gaps.

   If a prior run recorded a pre-listing local gap as `pending_recheck`, a later run with complete instrument lifecycle data should convert it to the accepted lifecycle classification instead of extending the pending window.

## Risks / Trade-offs

- [Risk] Some instruments may still lack `listed_date` in the master table. → Mitigation: only classify pre-listing when `listed_date` is present; missing lifecycle data keeps the existing strict behavior.
- [Risk] Existing wrong pending rows remain until a maintenance run revisits them. → Mitigation: future incremental/reconciliation runs convert revisited rows; no manual DB rewrite is included.
- [Risk] Report counters shift from pending/source attempts to accepted gaps. → Mitigation: docs and tests clarify that this is expected and improves source-failure signal quality.
