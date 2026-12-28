## Why

A-share stock master governance still treats BaoStock as the preferred lifecycle source even though it is not the official issuer of listing, suspension, and delisting facts. Recent daily updates also show frequent fallback warnings, which means the current setup can continue with non-authoritative lifecycle evidence while presenting the business update as successful.

The A-share stock master source authority should move to the three exchanges' official channels for SSE, SZSE, and BSE, with BaoStock and AkShare retained as first and second fallback sources.

## What Changes

- Add exchange-official A-share stock master sources for `SSE`, `SZSE`, and `BSE`.
- Change `a_share_stock` governance source authority to official-first:
  - exchange official source as lifecycle authority,
  - BaoStock as first fallback and cross-check source,
  - AkShare as second fallback and candidate discovery source.
- Preserve the existing shared master-governance framework and mode vocabulary: `force_refresh`, `freshness_gated`, `audit_only`, and `skip_for_backfill`.
- Add source-authority diagnostics so reports distinguish official success, official-with-fallback-fields, BaoStock fallback, AkShare fallback, and degraded states.
- Keep official delisting/lifecycle writes evidence-gated: absence from a current list alone is not a confirmed delisting.
- Keep stock and index governance separate; this change does not modify CNIndex/CSIndex index lifecycle governance.
- Update configuration, docs, operator reports, and tests to reflect the new source priority.
- No breaking API changes are intended.

## Capabilities

### New Capabilities
- `a-share-official-stock-master-sources`: Official SSE/SZSE/BSE stock master source adapters, source authority semantics, evidence capture, fallback roles, and exchange-specific lifecycle constraints.

### Modified Capabilities
- `instrument-master-governance`: Changes A-share stock governance source authority from BaoStock-preferred to exchange-official-preferred while preserving shared policy dispatch and historical isolation.
- `instrument-master-sync`: Changes A-share stock sync semantics, source priority, fallback warnings, delisting evidence rules, and report counters for stock master data.
- `data-source-routing`: Changes A-share instrument-list routing to allow `exchange_official -> baostock -> akshare` for stock master lists.

## Impact

- Affected code:
  - `data_manager.py`
  - `instrument_master_governance.py`
  - `data_sources/source_factory.py`
  - new or extended official exchange stock source adapters under `data_sources/`
  - `database/operations.py`
  - `utils/report/engine.py`
  - scheduler and Telegram reporting paths
- Affected configuration:
  - `config/03_data.json`
  - config templates
  - source-specific timeout, retry, rate-limit, and fallback settings
- Affected storage:
  - `instruments`
  - `instrument_master_metadata`
  - `instrument_master_discrepancies` or equivalent evidence/diagnostic storage
- Affected documentation:
  - `docs/development/a_share_official_stock_master_requirements.md`
  - `docs/development/instrument_master_sync.md`
  - `docs/configuration/config_file.md`
  - scheduler and Telegram operator docs
- Affected validation:
  - Unit tests for official source parsing and normalization.
  - Governance tests for official-first, fallback, continuation, and fail-closed behavior.
  - Report tests for source authority and stock/index section separation.
  - Bounded live smoke in `audit_only` before enabling write behavior.
