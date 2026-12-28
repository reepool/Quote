## Why

CNInfo corporate-action resolution currently mixes legacy lexical candidates with LLM-classified evidence, keeps stale non-resolved candidates across rescans, and treats many scope-mismatched or archive-unavailable events as perpetual factor blockers. This produces large manual-review queues without improving historical ex-date coverage.

## What Changes

- Add a development reset operation that preserves governed `resolved` evidence while deleting all other CNInfo announcement candidates, rejected evidence, LLM analyses, reviews, derived terms, document artifacts, and resolution states selected for rebuild.
- Rebuild all non-resolved SSE/SZSE events through LLM title classification before document analysis; legacy lexical candidates may no longer enter semantic resolution directly.
- Promote explicit `non_effective` and `scope_mismatch` applicability outcomes into governed terminal states that do not block A-share factor construction.
- Separate implementation-grade announcement candidates from contextual documents such as board plans, periodic reports, listing announcements, and prospectuses.
- Treat a complete CNInfo scan with no implementation-grade evidence before `2002-01-01` as terminal `official_archive_unavailable`; equivalent events on or after that date remain reviewable/retryable.
- Persist announcement scan state per corporate-action event and search window instead of overwriting all historical windows for one instrument.
- Keep CNInfo and TDX datasets independent; this workflow does not copy TDX events into CNInfo evidence.

## Capabilities

### New Capabilities
- `cninfo-corporate-action-evidence-governance`: Govern reset, discovery evidence lifecycle, event applicability, historical archive boundaries, candidate tiers, and event-window audit lineage for CNInfo corporate actions.

### Modified Capabilities

## Impact

- Affects the CNInfo corporate-action governance tasks, announcement discovery, title classification routing, evidence persistence, resolution-state projection, scheduler reports, API-visible state/evidence data, and related unit tests.
- Adds a destructive manual maintenance scope, but it is limited to non-resolved derived CNInfo governance data and requires explicit write mode.
- Does not alter `corporate_action_observations`, TDX XDXR tables, or resolved official evidence.
