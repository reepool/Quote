## Why

The promoted canonical adjustment-factor series contains correct persisted decisions and factor rows, but its scalar quality summary still reflects pre-hardening semantics, reporting zero coverage and low-confidence paths as conflicts. BSE also lacks an official corporate-action ingestion path even though the exchange now exposes a usable recent-announcement feed and implementation PDFs with deterministic dividend and ex-date terms.

## What Changes

- Add an idempotent canonical-summary refresh operation that recomputes scalar status and compact report fields from normalized decisions and instrument statuses without changing factor rows or source economics.
- Make decision migration refresh summaries for already-normalized series so existing promoted versions can be repaired in place.
- Extend the official BSE announcement provider to consume the exchange's current recent-market feed, stop on bounded date/cursor conditions, and locally filter instrument and keyword scopes.
- Add deterministic parsing of standard BSE equity-distribution implementation PDFs into source-isolated corporate-action observations.
- Integrate bounded BSE official recent-event refresh into the existing A-share corporate-action daily task while retaining TDX/Sina as independent historical paths.
- Report BSE official coverage as recent-window evidence only; do not claim full-history completeness or backfill CNInfo rows from BSE/TDX.
- Preserve non-trading-day safety: a maintenance run may verify discovery and deferral behavior, but production watermarks advance only for successfully persisted completed trading sessions.

## Capabilities

### New Capabilities

- `canonical-summary-maintenance`: Deterministic in-place repair and refresh of canonical series quality summaries from normalized persisted state.
- `bse-official-corporate-actions`: Bounded recent BSE official announcement discovery, implementation-document parsing, source-isolated event persistence, and explicit limited-history coverage.

### Modified Capabilities

- `scheduler`: The A-share corporate-action daily task adds a bounded BSE official recent-event stage and preserves trading-session watermark rules.

## Impact

- Affects canonical operations helpers, database operations, DataManager storage maintenance, BSE official announcement provider/configuration, corporate-action parsing/orchestration, scheduler reporting, tests, and operations documentation.
- Adds no new dependency and does not rewrite CNInfo, TDX, Sina/AkShare, canonical factor rows, or historical BSE observations.
- The BSE official path performs a bounded market-level recent scan because the exchange's current company-filter endpoint returns false empty results; historical BSE factor continuity remains supplied by the existing independent TDX/Sina paths.
