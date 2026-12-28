## 1. Versioned Fact Schema

- [x] 1.1 Add v2 evidence IDs, multi-role date facts, and economic primitive facts while retaining canonical output fields
- [x] 1.2 Add schema-version dispatch so existing v1 analyses remain reviewable

## 2. Deterministic Date Governance

- [x] 2.1 Validate each date fact against an exact official quote containing both the date and semantic role
- [x] 2.2 Select canonical effective-date roles from validated facts and preserve same-day alternative roles

## 3. Deterministic Economic Derivation

- [x] 3.1 Normalize primitive values, units, beneficiary scopes, and evidence references with Decimal arithmetic
- [x] 3.2 Implement approved direct-ratio, base-share, and total-to-ratio derivation formulas with lineage
- [x] 3.3 Gate canonical economic terms on direct evidence or reproducible derivations and reject scope/formula conflicts

## 4. Review and Persistence Compatibility

- [x] 4.1 Persist v2 fact and derivation lineage in existing analysis JSON without changing raw observations or factor routing
- [x] 4.2 Re-run explicit review validation using the stored analysis schema version

## 5. Verification and Documentation

- [x] 5.1 Add focused tests for same-day date roles, unsupported roles, direct terms, chained derivation, scope mismatch, conflicts, and v1 review compatibility
- [x] 5.2 Update CNInfo LLM resolution documentation with the v2 fact and derivation contract
- [x] 5.3 Run focused parser, storage, review, scheduler, and API tests and inspect the final diff
