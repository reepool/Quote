# Implementation Tasks

## 1. Source Discovery And Configuration

- [x] 1.1 Confirm scriptable official SSE/SZSE/BSE stock master endpoints or downloadable artifacts and document field semantics.
- [x] 1.2 Add official source configuration for timeout, retry, rate limit, parser version, and fallback continuation.
- [x] 1.3 Add or update `instrument_list.a_stock` route configuration to express `exchange_official -> baostock -> akshare`.
- [x] 1.4 Preserve existing shared governance modes and avoid adding A-share-specific mode names.

## 2. Official Source Adapters

- [x] 2.1 Implement SSE official stock master adapter behind the existing source interface.
- [x] 2.2 Implement SZSE official stock master adapter behind the existing source interface.
- [x] 2.3 Implement BSE official stock master adapter behind the existing source interface.
- [x] 2.4 Normalize symbols, exchanges, instrument IDs, instrument type, names, listed dates, status fields, and source provenance.
- [x] 2.5 Add fixture tests for normal pages/files, empty responses, malformed responses, pagination or batch boundaries, and field-name drift.

## 3. Routing And Governance Integration

- [x] 3.1 Wire `exchange_official` routing into the existing source factory or instrument-list routing layer.
- [x] 3.2 Ensure routing tries BaoStock before AkShare when official data is unavailable or unusable.
- [x] 3.3 Extend `a_share_stock` governance result metadata with source authority and fallback diagnostics.
- [x] 3.4 Keep `skip_for_backfill`, `audit_only`, `freshness_gated`, and `force_refresh` behavior compatible with current orchestration.

## 4. Lifecycle Evidence And Writes

- [x] 4.1 Persist official source evidence, snapshot hashes, parser versions, row counts, and source URLs or artifact IDs.
- [x] 4.2 Implement evidence-gated delisting so current-list absence alone cannot write `delisted`.
- [x] 4.3 Prevent BaoStock/AkShare fallback rows from reactivating officially delisted stocks.
- [x] 4.4 Record discrepancies for official-vs-fallback conflicts and local-active-vs-official-missing candidates.
- [x] 4.5 Verify stock writes cannot overwrite index instrument rows when symbols overlap.

## 5. Reports And Operations

- [x] 5.1 Add report fields for source authority, selected source, fallback source, fallback reason, row counts, and degraded states.
- [x] 5.2 Keep securities master sync exchange details separate from index master governance details in daily-update reports.
- [x] 5.3 Update Telegram/operator report rendering for warning and degraded states.
- [x] 5.4 Add fail-open and fail-closed behavior to operator diagnostics.

## 6. Tests And Validation

- [x] 6.1 Add unit tests for SSE/SZSE/BSE official source parsing and normalization.
- [x] 6.2 Add unit tests for routing priority and fallback ordering.
- [x] 6.3 Add governance tests for official-first, fallback-only, all-sources-failed, historical skip, and fail-closed modes.
- [x] 6.4 Add lifecycle tests for delisting evidence, current-list absence, fallback conflict, and no index pollution.
- [x] 6.5 Add report tests for stock/index section separation and source authority display.
- [x] 6.6 Run bounded live smoke in `audit_only` before enabling any production write configuration.

## 7. Documentation

- [x] 7.1 Update `docs/development/instrument_master_sync.md`.
- [x] 7.2 Update `docs/configuration/config_file.md`.
- [x] 7.3 Update `docs/features/scheduler_system.md`.
- [x] 7.4 Update `docs/telegram_task_manager.md`.
- [x] 7.5 Update OpenSpec capability docs during implementation and archive after validation. (Verified & archived 2026-12-28 via `openspec archive` syncing main specs.)

## 8. Rollout

- [x] 8.1 Run official-vs-BaoStock-vs-AkShare audit on current A-share instruments without writing lifecycle changes.
- [x] 8.2 Review discrepancies by exchange and classify false positives, official gaps, fallback gaps, and local stale records.
- [x] 8.3 Enable non-destructive official current-list field refresh.
- [x] 8.4 Enable lifecycle writes only after terminal official evidence handling passes tests and audit review. (Verified 2026-12-28 in `data/quotes.db`: `a_share_terminal_verification` running daily in production mode with `audit_only=false`, `coverage_complete=true` across SSE/SZSE/BSE from 2026-12-20 through 2026-12-28, and `fallback_current_list_only_not_admitted_without_official_evidence` actively gating fallback rows.)
- [x] 8.5 Switch production default to official-first only after daily-update reports are stable. (Verified 2026-12-28 in `config/03_data.json`: `routing.instrument_list.a_stock = ["exchange_official", "baostock", "akshare"]` and `data_sources_config.exchange_official.enabled = true`.)
