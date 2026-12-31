# corporate-actions-domain-state-flow Specification

## Purpose
TBD - created by archiving change extract-corporate-actions-domain-and-state-flow. Update Purpose after archive.
## Requirements
### Requirement: Corporate actions and adjustment factors SHALL execute through an explicit five-stage domain state flow
A dedicated `corporate_actions/` domain package MUST own the authoritative five-stage lifecycle: `Observation → Resolution(LLM/Rule) → Review → Canonical Selection/Promotion → Factor Rebuild/Read`. Every stage transition MUST pass through an explicit state-machine validator (`state_machine.py`), disallowing illegal jumps or hidden cross-stage side effects, and domain services MUST depend only on injected repositories, providers, `InstrumentKey`, `CalendarPort`, and `utils/llm/` (zero imports of global `data_manager`).

#### Scenario: Legal stage transitions progress deterministically and illegal jumps fail explicitly
- **WHEN** a corporate-action candidate moves through `Observation -> Resolution -> Review -> Canonical Promotion -> Factor Rebuild` in a temporary SQLite database under `data/QuoteBak`
- **THEN** each transition is validated by `state_machine.py`, records deterministic audit state, and rejects unreviewed/unpromoted candidates from mutating canonical adjustment factors

#### Scenario: `DataManager` sheds ~48.9% corporate-action implementation into thin forwarding shells
- **WHEN** all five stages are served by `corporate_actions/` services
- **THEN** the ~18,896 lines of corporate-action and adjustment-factor logic in `data_manager.py` are deleted and replaced only by documented ≤15-line forwarding wrappers, permanently lowering the `data_manager.py` CI line ratchet

### Requirement: CNInfo corporate-action providers SHALL be separated from orchestration and `cninfo_corporate_action_llm.py` SHALL be decomposed
`data_sources/cninfo_*.py` modules MUST be restricted to upstream protocol fetching, announcement/document parsing, and provider-side structured extraction, without owning canonical database writes or multi-stage orchestration. `data_sources/cninfo_corporate_action_llm.py` (3,699 lines) MUST be decomposed into cohesive modules under the 1,500-line ceiling (separating prompt/schema definitions, `utils/llm/` dual-pool gateway adapter, response parsing/validation, and resolution orchestration) while preserving existing dual-pool routing, budget caps, and manual authorization boundaries.

#### Scenario: Decomposed CNInfo LLM resolution preserves dual-pool routing and schema validation
- **WHEN** corporate-action LLM resolution runs against offline mock dual-pool gateway fixtures
- **THEN** prompt rendering, dual-pool dispatch via `utils/llm/`, structured output validation, and error/retry classification produce identical resolution records to the pre-refactoring monolith with every split module under 1,500 lines

### Requirement: Adjustment factor, XD/XR triage, official reference-price, and shareholder-return semantics SHALL remain 100% numerically equivalent
Refactoring the corporate-actions domain MUST maintain strict equivalence against both golden baselines:
1. `a-share-announcement-xdxr-triage` announcement-only XD/XR triage and asymmetric review override semantics;
2. Official reference-price adjustment factors and shareholder-return backtest calculation modes (`13e0d6bb`, `13e1d833`), alongside HKEX adjustment factor governance (`hkex-adjustment-factors`) and TDX/CNInfo/Canonical table schemas.

#### Scenario: Golden A-share and HKEX adjustment-factor parity holds across all calculation modes
- **WHEN** pre-refactoring and post-refactoring factor rebuild and read paths evaluate identical historical A-share and HKEX corporate-action fixtures (covering cash dividend, bonus shares, rights issue, official reference-price mode, and shareholder-return mode)
- **THEN** canonical factor rows, adjusted OHLC series, conflict diagnostics, and `change_watermark` updates match 100% with zero numeric drift

