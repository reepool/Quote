## 1. Versioned Contracts

- [x] 1.1 Preserve the current v2 response schema and validator under an explicit legacy fact-schema version.
- [x] 1.2 Add the v3 extraction schema for date and economic semantic evidence spans.
- [x] 1.3 Add the independent semantic-verification response schema and versioned lineage fields.

## 2. Deterministic Evidence Validation

- [x] 2.1 Implement exact semantic-span, date text, numeric text, unit, basis, identity, and bounded-association validation helpers.
- [x] 2.2 Implement v3 date and primitive validators that consume semantic decisions without action, date-role, or scope keyword approval.
- [x] 2.3 Reuse the existing deterministic formula catalog only with verified v3 primitives.

## 3. Two-Pass LLM Resolution

- [x] 3.1 Update the extraction prompt and payload to request v3 semantic evidence.
- [x] 3.2 Add the bounded independent semantic-verification request through the common LLM gateway.
- [x] 3.3 Persist verifier lineage and aggregate latency, attempts, usage, and warnings across both passes.
- [x] 3.4 Fail closed to manual review with safe lineage when verification is incomplete or unavailable.

## 4. Compatibility and Tests

- [x] 4.1 Keep v1/v2 analysis schema dispatch and review behavior covered by tests.
- [x] 4.2 Add v3 tests for unseen valid wording, wrong fact type, wrong scope, altered date/value/unit spans, and verifier failure.
- [x] 4.3 Add a `600108.SH`-equivalent regression proving deterministic cash derivation without a cash-action keyword list.
- [x] 4.4 Run focused unit tests, broader corporate-action tests, diff checks, and final code review.

## 5. Operations

- [x] 5.1 Update operator documentation with two-pass behavior, expected latency, persisted lineage, and rerun procedure.
