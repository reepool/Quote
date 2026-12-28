## Why

The broker DCF model now fails closed when `net_capital` is absent, while local financial facts already cover the other required broker inputs. Securities companies disclose net capital and related regulatory indicators in annual risk-control indicator reports, so the financial statement ingestion layer needs a first-class path for both historical backfill and incremental updates of those reports.

## What Changes

- Add a broker risk-control report ingestion capability under the existing financial statements module, not as a standalone data domain.
- Discover and download securities-company annual risk-control indicator reports from CNInfo or exchange disclosure metadata.
- Parse PDF disclosures into canonical financial numeric facts, with `net_capital` as the P0 required field.
- Parse related P1 regulatory indicators when present: core/subordinated net capital, regulatory net assets, total and component risk capital reserves, balance-sheet and off-balance-sheet asset total, risk coverage ratio, capital leverage ratio, liquidity coverage ratio, net stable funding ratio, leverage ratios, proprietary exposure ratios, and margin-financing-to-net-capital ratio.
- Parse P2 decomposition fields only when explicitly disclosed and unambiguous, including LCR/NSFR components, concentration ratios, and regulatory operation-risk revenue rows.
- Support both historical backfill across configurable annual report periods and daily/incremental updates driven by new disclosure announcements.
- Feed parsed `net_capital` facts into the existing DCF input bundle so `broker_excess_capital.v1` can run without manual overrides when local data is available.
- Keep broker segment revenue extraction out of this report parser. Brokerage, investment banking, asset management, and proprietary revenue remain optional annual-report or segment-note parsing work because risk-control reports disclose regulatory capital and exposure indicators; any disclosed operation-risk revenue rows are regulatory inputs and must not be mapped to business-line revenue.

## Capabilities

### New Capabilities
- `broker-risk-control-financial-facts`: Covers discovery, archival, parsing, storage, historical backfill, and incremental update of securities-company risk-control indicator report facts.

### Modified Capabilities
- `research-data-engine`: Adds financial-statement integration requirements for broker risk-control facts as canonical long-form numeric facts with hot/history tier semantics.
- `official-financial-source-profiles`: Adds the CNInfo/exchange PDF disclosure source profile requirements for broker risk-control reports.
- `professional-dcf-engine`: Adds the requirement that broker DCF inputs can consume local canonical `net_capital` facts from risk-control reports without remote fetches inside valuation code.

## Impact

- Affected code:
  - `research/financial_statements_sync.py`
  - `research/providers/cninfo_announcements.py`
  - `research/providers/official_financial_filings.py`
  - `research/storage.py`
  - `research/financial_fact_aliases.py`
  - `data_manager.py`
  - `research/professional_dcf.py`
  - `config/10_research.json`
- Affected storage:
  - `financial_source_files`
  - `financial_numeric_facts_hot`
  - `financial_numeric_facts_history`
- Affected validation:
  - Unit tests for PDF text/table parsing, canonical fact emission, DCF input bundle integration, and history/incremental update semantics.
  - Bounded live or fixture-backed validation for representative SSE and SZSE listed securities companies.
- No breaking API changes are intended.
