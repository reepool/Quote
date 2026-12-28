## 1. Prior-Close Repair

- [x] 1.1 Add a database operation that resolves suspended same-date pre-close and latest prior trading close for XDXR event dates
- [x] 1.2 Extend the TDX factor engine and source adapter with compatible local pre-close overrides and event-date TDX fallback mapping
- [x] 1.3 Integrate local evidence into the historical XDXR factor stage while preserving audit-table isolation

## 2. Read-Only API

- [x] 2.1 Add a filtered, counted, stably paginated `adjustment_factors_tdx` query operation
- [x] 2.2 Add typed XDXR audit item/page response models and the `/corporate-actions/xdxr` route

## 3. Verification

- [x] 3.1 Add regression tests for suspended events, normal ex-date semantics, TDX fallback gaps, API filters, pagination, and empty results
- [x] 3.2 Run focused and existing XDXR/Scheduler tests and verify no production-factor write path is invoked
- [x] 3.3 Run OpenSpec strict validation and perform a targeted `000001.SZ` repair verification
