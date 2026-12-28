## 1. Source-factory breakers and tests

- [x] 1.1 Add process-local HTTP 403/429 transport-error counting and circuit breaking keyed by exchange, instrument type, source, and expected trading day.
- [x] 1.2 Add skip-count half-open probing for both stale and transport-error breakers, with `probe_every=0` preserving skip-until-end behavior.
- [x] 1.3 Record skipped/probed sources on `last_daily_data_diagnostic`, clear both breakers on coverage success, and do not sleep in the daily source loop.
- [x] 1.4 Add SourceFactory tests for 403 breaker skip, 403/stale half-open recovery, failed probe keeps breaker open, and empty/stale not counting as 403.

## 2. Integrity samples and operator report

- [x] 2.1 Record bounded `integrity_stats.samples` for `empty_unresolved` instruments, including skipped official sources when present.
- [x] 2.2 Render a compact Telegram integrity summary with unresolved count and sample ids, without dumping nested samples into the exchange table.
- [x] 2.3 Enable index `transport_error_circuit_breaker_threshold` and probe intervals in production/template routing config, and document the keys.

## 3. Verification

- [x] 3.1 Run targeted SourceFactory routing, DataManager empty-unresolved, and daily-update report tests.
- [x] 3.2 Review the diff against the task-start git baseline and commit only this change's files.
