## 1. Configuration And Source Registration

- [x] 1.1 Add index governance configuration for enabled exchanges, official sources, freshness thresholds, stale-no-quote thresholds, inference policy, and report sample limits.
- [x] 1.2 Add official index quote source aliases to routing configuration without removing existing BaoStock/AkShare fallback routes.
- [x] 1.3 Update config templates and configuration documentation for official index master and quote source settings.

## 2. Official Index Source Adapters

- [x] 2.1 Implement CNIndex list/detail adapter for official index master fields and source provenance.
- [x] 2.2 Implement CNIndex announcement discovery and PDF/text classification for index lifecycle events.
- [x] 2.3 Implement CNIndex daily quote adapter for supported daily OHLCV fields.
- [x] 2.4 Implement CSIndex basic-info adapter for CSI/SSE/cross-market index master fields.
- [x] 2.5 Add CSIndex announcement or lifecycle-source integration point with explicit unsupported/degraded diagnostics when live endpoint coverage is incomplete.
- [x] 2.6 Add fixture files or recorded samples for CNIndex list, CNIndex AlphaFocus termination PDF text, CNIndex quote response, and CSIndex basic-info response.

## 3. Lifecycle Evidence And Storage

- [x] 3.1 Add storage support for index lifecycle evidence, including source, URL, title, announcement date, effective date, matched codes, confidence, parser version, and diagnostics.
- [x] 3.2 Add index lifecycle decision model with states `active_quote`, `stale_no_quote`, `calculation_terminated`, `inactive`, and `review_required`.
- [x] 3.3 Implement direct-code announcement matching for termination or publication-stop events.
- [x] 3.4 Implement conservative series-inferred lifecycle matching for paired price/total-return indexes with supporting official quote cessation evidence.
- [x] 3.5 Ensure lifecycle writes update current update eligibility while preserving historical `daily_quotes`.

## 4. Governance Integration

- [x] 4.1 Add an A-share index governance policy and dispatch it from shared instrument master governance for current daily quote updates.
- [x] 4.2 Keep A-share stock master sync stock-only and prevent it from overwriting official index lifecycle states.
- [x] 4.3 Merge stock and index governance results into the existing structured daily report without losing per-policy warnings.
- [x] 4.4 Add lifecycle-aware current index universe filtering before quote source requests.
- [x] 4.5 Add recheck/reactivation behavior for indexes previously marked `stale_no_quote` when official quote data resumes.

## 5. Official Quote Routing

- [x] 5.1 Extend daily data source routing so official index quote sources can be primary for supported active index families.
- [x] 5.2 Preserve fallback behavior for lifecycle-active indexes when official quote sources are unsupported, degraded, or invalid.
- [x] 5.3 Return structured skip diagnostics for lifecycle-excluded indexes instead of source-empty warnings.
- [x] 5.4 Preserve quote source provenance in diagnostics and storage-compatible metadata.

## 6. Reporting And Operations

- [x] 6.1 Add daily report fields for index governance status, lifecycle skip counts, skipped samples, official source degradation, fallback usage, and evidence URLs.
- [x] 6.2 Update Telegram daily report rendering so index governance issues are concise and do not exceed message length limits.
- [x] 6.3 Add operator-facing diagnostics for AlphaFocus direct and series-inferred termination decisions.

## 7. Validation And Tests

- [x] 7.1 Add unit tests for CNIndex list/detail/quote parsing and CSIndex basic-info parsing.
- [x] 7.2 Add unit tests for announcement direct matching and series-inferred lifecycle classification.
- [x] 7.3 Add tests proving terminated and stale-no-quote indexes are skipped before primary/fallback quote source calls.
- [x] 7.4 Add routing tests proving active indexes still use official-first routing and fallback sources.
- [x] 7.5 Add report rendering tests for index governance summaries and message length safety.
- [x] 7.6 Add fixture-backed validation for `980055/980056/980057` direct termination and `480055/480056/480057` series-inferred termination.
- [x] 7.7 Run focused test suites for data sources, governance, routing, daily report rendering, and OpenSpec validation.

## 8. Documentation

- [x] 8.1 Update development documentation for A-share index master governance, official source authority, lifecycle states, and daily-update behavior.
- [x] 8.2 Update historical download documentation to explain index lifecycle filtering and official quote source preference.
- [x] 8.3 Update configuration documentation with official index source and routing examples.
