## 1. Eligibility Policy

- [x] 1.1 Implement a pure, versioned automatic-promotion eligibility classifier with deterministic evidence selection.
- [x] 1.2 Add tests for eligible native-text candidates and exclusions for OCR, conflicts, stale versions, low confidence, incomplete context, and non-final stages.

## 2. Promotion Orchestration

- [x] 2.1 Add the `auto_promote_validated` runtime/config parameter and bounded promotion metrics.
- [x] 2.2 Promote newly persisted eligible analyses through the existing review transaction using a system reviewer identity.
- [x] 2.3 Evaluate matching resumed analyses for promotion without another LLM request.
- [x] 2.4 Block automatic promotion when any prior event-level review exists and fail closed on revalidation errors.

## 3. Operations And Reporting

- [x] 3.1 Update scheduler logs and Telegram reports with eligible, promoted, skipped, failed, and remaining review counts.
- [x] 3.2 Preserve dry-run, raw-observation, resolved-layer, and production-factor isolation semantics.

## 4. Verification

- [x] 4.1 Add DataManager and scheduler regression tests for new, resumed, dry-run, prior-review, and promotion-failure paths.
- [x] 4.2 Run focused CNInfo LLM, scheduler, API, and persistence tests and validate OpenSpec artifacts.
- [x] 4.3 Make automatic no-prior-review enforcement atomic with the governed review bundle.
- [x] 4.4 Exclude reviewed events from bounded incremental selection without changing historical offset defaults.
