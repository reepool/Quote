## Why

Requiring a person to approve every CNInfo corporate-action result makes full-market historical resolution operationally infeasible even when official text, independent LLM verification, and deterministic evidence gates all agree. High-confidence candidates should enter the governed resolved layer automatically while uncertain or conflicting cases remain in the review queue.

## What Changes

- Add a bounded auto-promotion policy for current-version CNInfo analyses that pass every evidence and semantic gate.
- Reuse the existing resolution-review transaction so automatic decisions retain review lineage, archived evidence, deterministic revalidation, and resolved-term writes.
- Exclude OCR, incomplete context, non-implemented stages, conflicts, stale parser/schema versions, prior human decisions, and low-confidence results from automatic promotion.
- Support promotion of newly analyzed and resumed validated candidates without another LLM request.
- Report eligible, promoted, skipped, and failed auto-promotion outcomes separately from manual review workload.
- Keep raw observations and production adjustment factors isolated from automatic promotion.

## Capabilities

### New Capabilities
- `cninfo-corporate-action-auto-promotion`: Governed straight-through promotion of high-confidence CNInfo corporate-action candidates into resolved date and economic-term overlays.

### Modified Capabilities

## Impact

- Affects CNInfo corporate-action validation policy, DataManager orchestration, scheduler parameters and reports, and focused unit/API tests.
- Uses existing analysis, review, resolved-term, document, and effective-date evidence tables; no new database table is required.
- Does not change raw CNInfo observations, canonical adjustment-factor routing, or production factor calculations.
