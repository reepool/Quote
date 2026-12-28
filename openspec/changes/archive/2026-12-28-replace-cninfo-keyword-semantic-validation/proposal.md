## Why

The CNInfo corporate-action resolver already asks the LLM to extract typed facts, but the deterministic validator currently re-interprets announcement language with expanding keyword patterns before accepting those facts. This duplicates semantic work, rejects valid wording such as `派现金`, and will become an unmaintainable enumeration as official announcement language changes.

## What Changes

- Introduce an evidence-bound semantic fact contract in which the LLM returns the exact subject, relation, value, and unit spans supporting each economic primitive.
- Replace keyword-based fact-type and beneficiary-scope approval in the new schema path with deterministic span existence, numeric parsing, unit compatibility, identity, and formula checks.
- Preserve fail-closed behavior by rejecting missing, altered, overlapping, contradictory, or numerically inconsistent evidence spans.
- Add an independent semantic verification result to each primitive so semantic uncertainty is represented explicitly instead of hidden in keyword matching.
- Keep legacy v1/v2 analyses readable and reviewable; new resolution runs use a new schema/parser version without rewriting prior rows.
- Keep raw CNInfo observations, reviewed overlays, factor routing, and production factor tables unchanged.

## Capabilities

### New Capabilities
- `cninfo-corporate-action-semantic-evidence`: Defines LLM-authored semantic evidence spans and deterministic validation boundaries for CNInfo corporate-action facts.

### Modified Capabilities

## Impact

- Affects `data_sources/cninfo_corporate_action_llm.py`, its prompt/schema versions, normalization and validation helpers, related review compatibility, tests, and operator documentation.
- Does not require a database migration because versioned result JSON and lineage fields already exist.
- Increases structured LLM output slightly but removes the need to maintain announcement-language keyword lists in the automatic validation path.
