## 1. Incremental Candidate Discovery

- [x] 1.1 Add pure candidate-merging and deterministic safety-sweep helpers with reason and priority tracking
- [x] 1.2 Add shared-announcement cursor scanning for active SSE/SZSE instrument activity
- [x] 1.3 Add recent/upcoming event and latest indeterminate endpoint retry candidate loading
- [x] 1.4 Add candidate caps, deferred counts, diagnostics, and explicit-instrument bypass behavior

## 2. Source Change Propagation

- [x] 2.1 Extend CNInfo structured refresh results with observed, inserted, changed, reactivated, retired, and affected instrument IDs
- [x] 2.2 Extend TDX rolling refresh results with instruments containing current-window events
- [x] 2.3 Preserve idempotent source writes and existing manual full-history return compatibility

## 3. Daily Orchestration

- [x] 3.1 Replace full-universe CNInfo daily refresh with candidate-only refresh
- [x] 3.2 Merge current-run affected instruments and skip factor work when the set is empty
- [x] 3.3 Rebuild and reconcile full paths only for affected instruments
- [x] 3.4 Separate operational status from historical data-readiness status
- [x] 3.5 Exclude unsupported BSE CNInfo coverage from endpoint-completeness failures

## 4. Scheduler And Reporting

- [x] 4.1 Add bounded announcement, retry, look-ahead, candidate-cap, and safety-sweep scheduler parameters
- [x] 4.2 Pass new parameters through the scheduler task without changing the task name or production isolation
- [x] 4.3 Fix the Telegram report to read nested source and targeted factor results and show no-change skips correctly

## 5. Verification

- [x] 5.1 Add unit tests for candidate priority, deterministic rotation, cap behavior, and explicit targets
- [x] 5.2 Add unit tests for CNInfo/TDX affected-instrument propagation
- [x] 5.3 Add daily orchestration tests for targeted rebuild, no-change skip, status separation, and BSE handling
- [x] 5.4 Add scheduler configuration and nested report tests
- [x] 5.5 Run focused tests, broader corporate-action regressions, and strict OpenSpec validation
- [x] 5.6 Review the final diff for production-factor isolation and unrelated-work preservation
