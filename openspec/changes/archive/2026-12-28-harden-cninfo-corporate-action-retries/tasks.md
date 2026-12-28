## 1. Provider Reliability

- [x] 1.1 Add bounded sequential retry and backoff around CNInfo loader execution
- [x] 1.2 Add non-sensitive response diagnostics for exhausted transient failures
- [x] 1.3 Preserve confirmed-empty and deterministic partial-field semantics

## 2. Verification

- [x] 2.1 Add tests for missing-records recovery, JSON recovery, exhaustion, and confirmed empty
- [x] 2.2 Verify TDX and other source data are never written into CNInfo observations
- [x] 2.3 Run focused regression tests and document the checkpoint-compatible resume command
