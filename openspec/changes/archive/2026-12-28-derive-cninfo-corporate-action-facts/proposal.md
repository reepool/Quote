## Why

The CNInfo corporate-action LLM workflow can identify the correct official event facts, but the current single `effective_date` contract and direct-quote-only economic gate reject valid cases where one calendar date has multiple official roles or where a per-share term is deterministically recoverable from official totals and ratios. This leaves correct share-reform and other complex events in deep review even when the official evidence is complete and arithmetically reproducible.

## What Changes

- Add structured date facts so one official date can retain multiple semantic roles, each bound to exact announcement evidence, while a deterministic selector chooses the factor-relevant canonical role.
- Add structured primitive economic facts and a bounded derivation catalog for direct normalization and reproducible per-share/per-ten-share calculations.
- Require every derived term to record formula ID, normalized inputs, units, beneficiary/base scope, output, tolerance, and source evidence lineage.
- Validate LLM-proposed dates and derivations independently; model arithmetic or unsupported formulas never pass solely because the JSON is valid.
- Preserve candidate-only isolation: validated derived facts remain analysis lineage until the existing explicit review path approves resolved date and economic overlays.
- Extend analysis queries and review payload lineage without changing raw CNInfo observations or production factor source selection.

## Capabilities

### New Capabilities

- `cninfo-corporate-action-fact-derivation`: Evidence-bound multi-role date extraction, deterministic canonical-date selection, primitive economic facts, approved derivation formulas, reproducible calculation lineage, and fail-closed review integration.

### Modified Capabilities

None.

## Impact

- Affects `data_sources/cninfo_corporate_action_llm.py`, company-action review normalization, analysis persistence/API payloads, tests, and the CNInfo factor overlay lineage.
- The LLM response schema and prompt/parser versions advance additively; old analysis rows remain readable and auditable.
- No new external dependency is required. Calculations use deterministic decimal arithmetic and a small internal formula catalog.
- Raw `corporate_action_observations`, TDX XDXR data, existing reviewed terms, and production factor routing remain unchanged.
