## 1. CNInfo Source Semantics

- [x] 1.1 Recognize confirmed empty CNInfo raw responses despite the AkShare empty-frame exception
- [x] 1.2 Normalize per-share economic values to stable bounded precision
- [x] 1.3 Add tests for confirmed empty, malformed empty, mixed valid/malformed, and precision behavior

## 2. CNInfo-Derived Factor Path

- [x] 2.1 Implement same-date corporate-action aggregation and effective trading-session alignment
- [x] 2.2 Implement event factor and unit-baseline cumulative path derivation with explicit pending reasons
- [x] 2.3 Persist CNInfo-derived and TDX-derived paths as independent adjustment-factor observation profiles
- [x] 2.4 Add unit tests for cash, bonus, rights, combined events, non-trading dates, failed events, and missing quotes

## 3. Multi-Source Reconciliation

- [x] 3.1 Add CNInfo/TDX exact, shifted, conflict, and source-only event reconciliation
- [x] 3.2 Compare CNInfo-derived paths against TDX event products, Sina HFQ, and BaoStock legacy paths
- [x] 3.3 Build a CNInfo-primary staging canonical candidate with qualified TDX fallback and no automatic promotion
- [x] 3.4 Report endpoint coverage separately from overall event completeness
- [x] 3.5 Separate independent-path persistence readiness from source-selection and promotion gates
- [x] 3.6 Add a source-neutral full-market benchmark with coverage and cumulative-error distributions

## 4. Scheduler And APIs

- [x] 4.1 Add a manual CNInfo-derived factor rebuild and validation task
- [x] 4.2 Add a single-instance scheduled incremental CNInfo/TDX maintenance task with bounded rolling scope
- [x] 4.3 Add read-only source-profile factor path and reconciliation APIs
- [x] 4.4 Add scheduler, report, and API tests
- [x] 4.5 Default manual and scheduled rebuilds to benchmark-only operation with canonical construction opt-in

## 5. Verification And Operations

- [x] 5.1 Run targeted 600000.SH, 000001.SZ, 920833.BJ, and 000003.SZ validation
- [x] 5.2 Verify production factor tables and reads remain unchanged
- [x] 5.3 Document historical backfill, daily maintenance, factor rebuild, and promotion boundaries
- [x] 5.4 Run focused and regression tests plus final code review
- [x] 5.5 Verify source selection remains deferred and document the full-market execution order
