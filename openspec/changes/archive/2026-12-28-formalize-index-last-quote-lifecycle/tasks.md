## 1. Evidence Contract

- [x] 1.1 Audit all current `index_lifecycle_evidence` writers and readers for `last_quote_date`, `effective_date`, `source`, `confidence`, and diagnostics usage.
- [x] 1.2 Define deterministic evidence precedence for direct official, series-inferred official, effective-date-only, and local stale-no-quote rows.
- [x] 1.3 Update the lifecycle evidence reader so one instrument resolves to the most authoritative usable terminal boundary, not merely the latest updated row.
- [x] 1.4 Add unit coverage for evidence precedence, missing `last_quote_date`, and conflicting lifecycle evidence rows.

## 2. A-share Index Governance

- [x] 2.1 Ensure direct official A-share index termination evidence persists `last_quote_date` when the source provides or implies it.
- [x] 2.2 Ensure series-inferred A-share index termination evidence persists inferred `last_quote_date` with non-direct confidence and diagnostics.
- [x] 2.3 Report indexes whose terminal quote boundary cannot be established instead of silently treating local quote absence as authoritative termination.
- [x] 2.4 Add governance report tests for direct, inferred, stale-no-quote, and missing-boundary cases.

## 3. Historical Gap Repair

- [x] 3.1 Change repair-window resolution to prefer governed `last_quote_date` before `effective_date`, `delisted_date`, or local quote freshness fallback.
- [x] 3.2 Skip A-share indexes whose requested repair window starts after governed `last_quote_date` before source requests are attempted.
- [x] 3.3 Clip overlapping A-share index repair windows to governed `last_quote_date` and prevent post-terminal dates from being counted as gaps.
- [x] 3.4 Demote the 7-day delisted-index heuristic to an explicit degraded fallback used only when no usable terminal lifecycle evidence exists.
- [x] 3.5 Add repair-universe and single-gap tests proving metadata-backed skips, overlap clipping, and fallback reason separation.

## 4. Reporting and Operations

- [x] 4.1 Add separate lifecycle filtering reason counts for metadata-backed terminal quote boundaries, effective-date-only boundaries, and degraded fallback handling.
- [x] 4.2 Include representative instrument samples and evidence source/confidence in repair diagnostics where available.
- [x] 4.3 Surface degraded governance status when fallback lifecycle handling exceeds the configured threshold.
- [x] 4.4 Update scheduler/Telegram report tests for the new lifecycle reason distribution.

## 5. Documentation and Validation

- [x] 5.1 Update development/operator docs to describe A-share index terminal quote lifecycle governance and the explicit refresh-before-repair workflow.
- [x] 5.2 Run targeted unit tests for index master governance, repair-universe governance, scheduler repair reporting, and daily update reporting.
- [x] 5.3 Run OpenSpec validation/status checks for `formalize-index-last-quote-lifecycle`.
- [x] 5.4 Record live-run validation expectations for weekly `find_gap_and_repair`: zero repairable gaps after terminal quote dates and visible fallback counts when metadata is absent.
