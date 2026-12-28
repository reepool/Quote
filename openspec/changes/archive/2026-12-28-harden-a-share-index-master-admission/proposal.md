## Why

A-share daily update reports currently surface recurring index master-governance warnings that are not all operational failures: CSIndex full-list usage is intentionally admission-gated, CNIndex ambiguous duplicate groups are protective namespace handling, and inferred terminated-index samples are successful lifecycle filtering. The current behavior makes normal daily runs look degraded and leaves room for index identities to collide with stock instrument IDs or non-quote metadata identities.

This change hardens A-share index master admission so official index sources improve the local universe without expanding it with low-value or non-quote identities, while making reports distinguish true failures from expected governance outcomes.

## What Changes

- Treat CSIndex full-list data as an official reference and enrichment source for existing or quote-evidenced SSE/CSI index identities, not as an unconditional active-universe expansion source.
- Enforce index instrument namespace rules:
  - stock `instrument_id` ownership is protected;
  - `.SH` / `.SZ` index identities require official exchange quote-code evidence or local quote evidence;
  - CNIndex metadata identities without valid SZSE quote codes use `.CNI` metadata-only identities;
  - CSIndex metadata/reference identities without active quote admission remain metadata-only/reference-only.
- Convert handled CNIndex ambiguous duplicate groups into deterministic admission outcomes or governance summaries; only unclassified/new ambiguous groups remain warnings.
- Keep `calculation_terminated` and `series_inferred` lifecycle results out of warning text when the affected instruments are excluded from the tradable daily universe.
- Update operator documentation and report wording so recurring normal governance outcomes no longer mark the daily report as degraded.
- No breaking API or database schema changes are intended.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `instrument-master-governance`: harden A-share index governance admission, namespace isolation, CSIndex reference-only semantics, lifecycle-skip reporting, and warning classification.

## Impact

- `data_manager.py`: A-share index master governance, CSIndex/CNIndex admission, lifecycle summary and warning classification.
- `data_sources/official_index_source.py`: source metadata and snapshot semantics may need small additions for quote-admission evidence.
- `database/operations.py` or equivalent instrument upsert paths: protect stock rows from index upserts when an `instrument_id` collision exists.
- `utils/report/*` and `config/09_report.json`: daily report and Telegram rendering of index governance summaries.
- `config/03_data.json` and documentation: explicit policy for CSIndex reference/admission-gated behavior and index namespace rules.
- Tests/fixtures for CNIndex duplicate groups, metadata-only identities, stock/index collisions, CSIndex reference-only admission, and report-warning downgrade.
