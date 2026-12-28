## Why

CNInfo currently has 381 current SSE/SZSE corporate-action observations with economic terms but no effective date, while the existing discovery, LLM analysis, review, and factor-rebuild capabilities are separate operator steps. A governed full-market workflow is needed to close these gaps without treating inapplicable optional dates or unsupported BSE records as errors.

## What Changes

- Define event-type-specific date applicability so effective dates required for factor and dividend calculations are distinguished from optional or inapplicable dates.
- Add a durable per-event governance state that records evidence coverage, resolution stage, terminal reason, retryability, and next action without modifying raw CNInfo observations.
- Add a bounded manual orchestration task that selects unresolved SSE/SZSE events deterministically, discovers missing announcement evidence, invokes the existing LLM resolver for candidate documents, auto-promotes fully validated results, and refreshes governance states.
- Preserve explicit terminal outcomes for confirmed non-effective, superseded, evidence-unavailable, conflict, and manual-review cases instead of leaving every event as an undifferentiated missing date.
- Reuse the same governance workflow for future incremental CNInfo events through a default-disabled scheduled entry point.
- Expose read-only governance-state and coverage reporting for operations and factor completeness checks.
- Replace single min/max date windows with trading-calendar-aware, role-clustered search windows led by record and share-arrival dates.
- Send every announcement title returned by each bounded event window to the common LLM gateway for structured relevant/possible/unrelated classification instead of using keyword lists as a hard gate.
- Persist LLM title decisions in the existing effective-date evidence layer so rejected titles remain auditable and relevant titles flow into the existing document and semantic-resolution stages.

## Capabilities

### New Capabilities

- `cninfo-corporate-action-resolution-governance`: Full-market applicability, evidence discovery, semantic resolution, terminal-state, retry, and incremental governance for unresolved CNInfo corporate-action dates.

### Modified Capabilities

None.

## Impact

Affected areas include CNInfo corporate-action data-source helpers, additive database models and operations, `DataManager` orchestration, scheduler task configuration/reporting, read-only corporate-action APIs, and focused unit tests. The workflow reuses the common announcement acquisition and LLM gateway modules. It does not change raw CNInfo rows, TDX rows, production factor reads, or BSE CNInfo source policy.
