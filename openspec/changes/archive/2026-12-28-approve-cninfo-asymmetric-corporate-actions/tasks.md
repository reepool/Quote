## 1. Eligibility and persistence helpers

- [x] 1.1 Add pure CNInfo-only helpers that detect explicit asymmetric beneficiary and special-event markers from persisted analysis/evidence text.
- [x] 1.2 Add an idempotent passthrough review-bundle writer that copies current CNInfo observation economics, records policy lineage, and leaves raw observations unchanged.

## 2. Governance workflow

- [x] 2.1 Add the `asymmetric_review` governance scope and local-only batch stage with dry-run metrics and bounded samples.
- [x] 2.2 Respect reviewed events, missing dates/evidence, cancellation/correction/conflict markers, and keep ordinary discovery/resolution routing unchanged.

## 3. Verification and operations

- [x] 3.1 Add unit tests for eligibility boundaries, preserved CNInfo terms, idempotency, and no-download/no-LLM execution.
- [x] 3.2 Run focused tests and OpenSpec validation, then run a dry-run against the current CNInfo backlog to report eligible and blocked counts.
- [x] 3.3 Bind date selection to implementation-grade announcements, preserve all same-announcement quotes, and add negative regression coverage.
- [x] 3.4 Make asymmetric pagination mutation-safe, expose stage results in operator reports, and rerun focused tests plus the current-database dry-run.
