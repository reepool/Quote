## Why

Recent SWS Research sync failures showed that project-owned HTTPS calls do not share a consistent TLS policy, CA bundle handling, or operator diagnostics. Several self-managed providers still construct `requests`, `urllib`, or `aiohttp` calls directly, including one SWS index-analysis path that disables certificate verification, so source-specific certificate-chain issues can become silent security or availability regressions.

## What Changes

- Add a shared HTTP/TLS transport helper for self-managed provider requests.
- Move extra-CA bundle construction and project-relative certificate path resolution into the shared helper.
- Standardize `requests` sessions/calls and `urllib` byte downloads used by production providers.
- Preserve provider-specific timeout, retry, headers, pacing, and source parsing logic.
- Disallow `verify=False` in production provider code unless an explicit, audited test-only exception is used.
- Keep AkShare, yfinance, BaoStock, PyTDX, and other third-party library internals out of scope; only project-owned direct HTTP/HTTPS calls are migrated.
- Update requirements and engineering docs with the migration inventory, source boundaries, and TLS diagnostics policy.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `research-data-engine`: Adds requirements for centralized HTTP/TLS handling in project-owned research and data-source providers.

## Impact

- Affected code:
  - `utils/http_transport.py` or equivalent shared transport helper
  - `research/providers/tls_support.py`
  - `research/providers/swsresearch_shenwan_classification.py`
  - `research/providers/swsresearch_index_analysis.py`
  - `research/providers/akshare_swsresearch_index_analysis.py`
  - `research/providers/akshare_shenwan_industry.py`
  - `research/providers/cninfo_announcements.py`
  - `research/providers/cninfo_shareholders.py`
  - `research/providers/official_financial_filings.py`
  - `research/providers/eastmoney_industry_supplement.py`
  - `research/providers/sina_industry_supplement.py`
  - `research/broker_risk_control.py`
  - `data_sources/hkex_instrument_master.py`
  - `config/10_research.json`
- Affected docs:
  - `docs/development/research_data_engine_execution.md`
  - `docs/development/professional_dcf_requirements.md`
- Affected validation:
  - Unit tests for CA bundle construction, project-relative paths, `requests` verify propagation, `urllib` SSL context use, and production-code `verify=False` guards.
  - Focused provider tests proving SWS and other self-managed providers preserve behavior while using the shared transport.
- No API or storage format changes are intended.
