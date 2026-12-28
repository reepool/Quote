## Context

`broker_excess_capital.v1` is implemented and fail-closed on missing broker core inputs. Local storage already provides `net_income_parent`, `equity_parent`, and `shares_outstanding`, but `net_capital` is not present as a canonical financial numeric fact. Securities companies disclose `net_capital` and related regulatory ratios in annual risk-control indicator reports, usually as PDF announcements on CNInfo or exchange disclosure pages.

The project already has the right infrastructure for this: CNInfo announcement scanning, official filing manifests, financial filing archive paths, long-form `financial_numeric_facts_*` storage, hot/history tier maintenance, and DCF local input bundles. The new work should extend that infrastructure rather than create a separate broker data module.

## Goals / Non-Goals

**Goals:**
- Add a broker risk-control report source profile under `financial_statements`.
- Support both historical annual-period backfill and daily incremental update of new risk-control announcements.
- Parse `net_capital` and related regulatory indicators into canonical long-form numeric facts with source lineage, units, report period, availability date, and parser diagnostics.
- Make local `net_capital` available to `broker_excess_capital.v1` through the same DCF input bundle path as other financial facts.
- Keep the parser conservative: ambiguous tables or units should produce diagnostics and missing facts rather than fabricated values.

**Non-Goals:**
- Do not parse brokerage, investment banking, asset management, or proprietary revenue from risk-control reports. Those fields belong to annual-report segment/notes parsing and remain optional diagnostics in a future change.
- Do not add a standalone broker database or separate scheduler domain.
- Do not perform remote fetches inside DCF calculation code.
- Do not replace existing CNInfo data20 or SSE structured financial-statement profiles.

## Decisions

### Use a financial-statement source profile

The implementation will add `broker_risk_control_report` as an official financial source profile. It will use CNInfo or exchange disclosure metadata to discover PDF announcements, then write `financial_source_files` manifests and `FinancialNumericFactSnapshot` rows.

Alternative considered: create a separate broker regulatory data module. Rejected because `net_capital` is a financial input to valuation and should participate in the same lineage, availability-date, hot/history tier, and readiness semantics as other financial facts.

### Use one parser for both backfill and incremental updates

Historical backfill and daily update will share `broker_risk_control_pdf.v1`. Backfill differs only in candidate selection scope: it scans configured securities-company instruments and annual report periods. Incremental update scans recent announcements and only parses matching risk-control report titles.

Alternative considered: a fast incremental parser and a separate historical parser. Rejected because two parsers would create inconsistent canonical facts and diagnostics.

### Store regulatory indicators as long-form numeric facts

Parsed facts will be written into `financial_numeric_facts_hot` or `financial_numeric_facts_history` according to report period tier placement. P0 canonical fields include:

- `net_capital`

P1 canonical fields include:

- `broker_core_net_capital`
- `broker_subordinated_net_capital`
- `broker_net_assets_regulatory`
- `broker_risk_capital_reserve_total`
- `broker_market_risk_capital_reserve`
- `broker_credit_risk_capital_reserve`
- `broker_operational_risk_capital_reserve`
- `broker_specific_risk_capital_reserve`
- `broker_risk_coverage_ratio`
- `broker_capital_leverage_ratio`
- `broker_liquidity_coverage_ratio`
- `broker_net_stable_funding_ratio`
- `broker_net_capital_to_net_assets`
- `broker_net_capital_to_liabilities`
- `broker_net_assets_to_liabilities`
- `broker_proprietary_equity_to_net_capital`
- `broker_proprietary_non_equity_to_net_capital`
- `broker_margin_financing_to_net_capital`

P2 optional facts include detailed LCR/NSFR components, balance-sheet and off-balance-sheet asset totals, concentration top-five ratios, and regulatory operation-risk revenue rows when the report explicitly discloses them. These rows must use regulatory names such as `broker_operational_risk_brokerage_net_revenue` and must not be mapped to business-line revenue facts.

All rows must preserve the source-native label in `fact_name`; canonical names are for cross-source querying and DCF input assembly.

### Treat units and regulatory scope as first-class lineage

Risk-control reports can disclose values in yuan, 10k yuan, or 100m yuan, and many reports disclose parent-company regulatory scope rather than consolidated accounting scope. The parser must record unit conversion, source unit text, report scope, and period-end. If the unit or target row cannot be determined confidently, the fact is not emitted and diagnostics explain the blocker.

### Keep business-line revenue outside this parser

Risk-control indicator reports disclose regulatory capital and exposure metrics. Some risk-capital-preparation templates include operation-risk revenue rows for brokerage, underwriting/advisory, asset management, proprietary trading, financing, and other businesses. Those rows are regulatory inputs to operation risk capital, not a substitute for annual-report business-line revenue.

The parser may store such rows only as P2 regulatory facts when explicitly disclosed and unambiguous. It must not map them to `brokerage_revenue`, `investment_banking_revenue`, `asset_management_revenue`, or `proprietary_revenue`. Current `profit_sheet.invest_income` and fee/commission facts can remain coarse optional DCF diagnostics, while segment revenue parsing should be a later annual-report PDF capability.

## Risks / Trade-offs

- PDF text extraction varies by issuer and year -> Use fixture coverage for representative PDF layouts, row-label normalization, and parser diagnostics for low-confidence matches.
- Unit conversion errors can materially distort valuation -> Require explicit detected unit, source value text, and canonical unit before emitting money facts.
- Regulatory net capital can be parent-company scope while DCF equity can be consolidated accounting scope -> Record `report_scope` and emit a DCF warning when scope mismatches are detected or unknown.
- Historical disclosure titles are not perfectly uniform -> Match a bounded set of title patterns and keep unmatched candidates in diagnostics instead of broad parsing all annual reports.
- Incremental scan may see an announcement before the PDF is downloadable -> Preserve pending/retry diagnostics and avoid marking the period as complete until parsed facts are written.

## Migration Plan

1. Add source-profile configuration for broker risk-control reports under `financial_statements`.
2. Implement parser and canonical mapping with fixture tests.
3. Add historical backfill flow for configured annual periods and securities-company instruments.
4. Add incremental update flow using recent announcement scans.
5. Merge canonical risk-control facts into DCF input bundles.
6. Run bounded validation against a small SSE/SZSE broker sample before expanding coverage.

Rollback is straightforward: disable the source profile. Existing financial statement facts and broker DCF code remain unchanged, and parsed rows remain auditable by source profile if cleanup is required.

## Open Questions

- Which exact annual historical baseline should be used for production backfill: latest 3 annual periods, from 2024Q4, or all available years back to a configured floor?
- Should `broker_net_assets_regulatory` be exposed as an optional diagnostic only, or also used for scope reconciliation against accounting equity in DCF readiness?
