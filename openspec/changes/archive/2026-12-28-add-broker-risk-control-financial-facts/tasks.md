## 1. Configuration And Source Profile

- [x] 1.1 Add `broker_risk_control_report` source-profile configuration under `financial_statements`, including enabled flag, title patterns, exchanges, archive policy, parser version, request policy, and backfill period controls.
- [x] 1.2 Add canonical fact catalog entries for `net_capital` and broker regulatory indicators with statement family, semantic, canonical unit, aliases, and parser version metadata.
- [x] 1.3 Add securities-company scope selection so broker risk-control ingestion targets broker instruments and skips non-securities companies unless validation explicitly overrides the filter.

## 2. Discovery And Artifact Classification

- [x] 2.1 Extend CNInfo or exchange disclosure scanning to discover annual risk-control indicator report announcements by title pattern and instrument.
- [x] 2.2 Classify matching PDF artifacts as `broker_risk_control_pdf` with parser candidate `broker_risk_control_pdf.v1`.
- [x] 2.3 Persist source manifests for discovered broker risk-control reports with source profile, source URL, report period, report type, content hash, archive path, and diagnostics.

## 3. PDF Parser

- [x] 3.1 Implement `broker_risk_control_pdf.v1` using existing PDF dependencies and conservative text/table row extraction.
- [x] 3.2 Parse and normalize `net_capital` into CNY with explicit source unit text and conversion diagnostics.
- [x] 3.3 Parse P1 regulatory indicators when unambiguous: core net capital, subordinated net capital, regulatory net assets, total and component risk capital reserves, balance-sheet and off-balance-sheet asset total, risk coverage ratio, capital leverage ratio, liquidity coverage ratio, net stable funding ratio, net capital to net assets, net capital to liabilities, net assets to liabilities, proprietary exposure ratios, and margin-financing-to-net-capital ratio.
- [x] 3.4 Record parser diagnostics for missing rows, ambiguous labels, unknown units, unparseable pages, and report scope uncertainty.
- [x] 3.5 Parse P2 detail fields only when explicitly disclosed and unambiguous, including LCR/NSFR components, concentration ratios, and regulatory operation-risk revenue rows.
- [x] 3.6 Ensure the parser never maps risk-control report exposure rows or regulatory operation-risk revenue rows to broker business-line revenue facts.

## 4. Historical Backfill

- [x] 4.1 Add a broker risk-control historical backfill service path that scans configured annual periods and broker instruments.
- [x] 4.2 Reuse the shared parser and financial numeric fact write path for historical reports.
- [x] 4.3 Deduplicate unchanged reports by content hash and parser version.
- [x] 4.4 Report backfill counters for target instruments, target periods, reports discovered, reports parsed, facts written, unchanged reports, missing reports, and parse failures.

## 5. Incremental Update

- [x] 5.1 Add an incremental update path that scans recent announcements for broker risk-control report titles.
- [x] 5.2 Reuse the same parser, source manifest, archive, and numeric fact storage path as historical backfill.
- [x] 5.3 Persist watermark or pending retry state so repeated daily runs avoid duplicate processing and retry temporarily unavailable PDFs.
- [x] 5.4 Report incremental counters for announcements scanned, matching announcements, reports parsed, facts written, retryable pending reports, filtered announcements, and parse failures.

## 6. DCF Input Integration

- [x] 6.1 Merge canonical broker risk-control facts into financial statement bundles or DCF `latest_facts` so `broker_excess_capital.v1` can read local `net_capital`.
- [x] 6.2 Preserve DCF lineage for `net_capital`, including report period, source profile, source file id, unit, data available date, parser version, and report scope.
- [x] 6.3 Add DCF diagnostics for regulatory scope mismatch or unknown scope between net capital and accounting equity.
- [x] 6.4 Verify valuation code does not fetch risk-control reports remotely during DCF calculation.

## 7. Validation, Tests, And Documentation

- [x] 7.1 Add parser fixture tests for at least two representative broker risk-control PDF layouts, including unit conversion and ambiguous-row diagnostics.
- [x] 7.2 Add storage tests proving parsed facts write through financial numeric fact APIs and are queryable by canonical name across hot/history tiers.
- [x] 7.3 Add backfill and incremental sync tests for counters, deduplication, pending retry, and non-matching announcement filtering.
- [x] 7.4 Add DCF tests proving local `net_capital` unblocks broker DCF and missing local `net_capital` still fails closed in production mode.
- [x] 7.5 Run focused unit tests for broker risk-control parsing, financial numeric fact storage, and broker DCF integration.
- [x] 7.6 Update development and DCF documentation to distinguish risk-control regulatory indicators from broker business-line revenue, and to describe historical backfill plus incremental update operation.
- [x] 7.7 Run `openspec validate --changes` and record any non-blocking telemetry noise separately from validation results.
