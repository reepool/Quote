## Why

A-share index rows currently enter daily updates as ordinary active instruments, but index lifecycle is not governed like stocks. This causes stale or terminated indexes such as the AlphaFocus factor series to be retried every day, slowing daily updates and making operator reports mix source latency with real lifecycle events.

Official index publishers expose enough evidence to do better: CNIndex and CSIndex provide index lists, detail endpoints, announcements, and daily market data. The system should use those official sources for index master data and quote routing, while keeping BaoStock and AkShare as fallbacks or diagnostics instead of lifecycle authority.

## What Changes

- Add a dedicated A-share index master governance capability for `SSE` and `SZSE` indexes.
- Use official publisher evidence as the highest-authority source:
  - CNIndex for Shenzhen/Guozheng/CNI index lists, details, announcements, and official daily data.
  - CSIndex for CSI/SSE/cross-market index basic information and lifecycle evidence.
- Parse or classify official index lifecycle announcements, including termination of calculation/publication.
- Distinguish stock delisting from index lifecycle states such as `calculation_terminated`, `stale_no_quote`, `active_quote`, and `inactive`.
- Record official evidence, effective dates, last quote dates, confidence, and source URLs for index lifecycle decisions.
- Promote official index daily data to the preferred quote source where supported; keep BaoStock and AkShare as fallback quote sources and cross-source diagnostics.
- Update daily quote selection so terminated or stale-no-quote indexes are skipped logically before source requests are made.
- Keep historical index quotes; do not forward-fill terminated indexes or delete historical data.
- Add operator report diagnostics for skipped index lifecycle states, official-source degradation, fallback use, and announcement-derived decisions.
- No breaking API changes are intended.

## Capabilities

### New Capabilities
- `index-master-governance`: Covers official A-share index master sources, lifecycle evidence, announcement-derived termination handling, active/stale/terminated state decisions, and quote-universe filtering.
- `official-index-quote-source`: Covers official CNIndex/CSIndex daily index quote routing, fallback behavior, source provenance, and diagnostics.

### Modified Capabilities
- `instrument-master-governance`: Adds index governance as a market-policy branch alongside A-share stock and HKEX policies.
- `data-source-routing`: Adds official index quote sources ahead of BaoStock/AkShare for supported index families and preserves fallback semantics for active indexes.
- `instrument-master-sync`: Clarifies that existing A-share stock sync remains stock-only and does not own index lifecycle authority.

## Impact

- Affected code:
  - `data_manager.py`
  - `data_sources/source_factory.py`
  - `data_sources/base_source.py`
  - new or extended official index data sources under `data_sources/`
  - `database/models.py`
  - `database/operations.py`
  - `utils/report/engine.py`
  - scheduler/Telegram task reporting paths
- Affected configuration:
  - `config/03_data.json`
  - `config/config-template.json.example`
  - `docs/configuration/config_file.md`
- Affected storage:
  - `instruments`
  - optional metadata/evidence tables for index lifecycle and official source snapshots
  - `daily_quotes`
- Affected validation:
  - Unit tests for CNIndex/CSIndex parsing, announcement lifecycle classification, quote routing, stale/terminated skip decisions, and report rendering.
  - Fixture-backed validation for AlphaFocus termination: direct codes `980055/980056/980057` and inferred total-return companions `480055/480056/480057`.
  - Focused integration validation that normal daily update no longer retries lifecycle-terminated indexes while still using fallback sources for active indexes.
