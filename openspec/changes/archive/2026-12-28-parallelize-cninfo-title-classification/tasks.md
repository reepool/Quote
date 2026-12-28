## 1. Concurrent Classification

- [x] 1.1 Add deterministic bounded async execution for title-classification chunks.
- [x] 1.2 Preserve exact chunk/event/announcement identity validation and isolated failures.
- [x] 1.3 Retry failed multi-event chunks as bounded per-event requests without rerunning successful chunks.

## 2. Configuration And Operations

- [x] 2.1 Add a dedicated fifty-concurrency title-classification LLM profile.
- [x] 2.2 Wire concurrency through DataManager, scheduler configuration, logging, and reports.
- [x] 2.3 Use provider-safe exponential backoff and jitter for title-classification retries.
- [x] 2.4 Normalize holder-group applicability and explicit no-action observations without changing raw CNInfo rows.

## 3. Verification

- [x] 3.1 Test overlap, out-of-order completion, isolated failure, parameter delegation, and reporting.
- [x] 3.2 Add regression tests for failed multi-event fallback and applicability normalization.
- [x] 3.3 Run focused regression, strict OpenSpec validation, and a fifty-concurrency live dry run.
  - 2026-07-24: completed the 71-event discovery dry-run with `title_max_concurrency=50`;
    later 20/30/50 write batches retained deterministic event coverage and isolated retry reporting.
