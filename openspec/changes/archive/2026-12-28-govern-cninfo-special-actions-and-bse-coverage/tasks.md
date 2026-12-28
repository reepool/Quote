## 1. CNInfo Observation Semantics

- [x] 1.1 Fix independent temporal-anchor evaluation for Pandas `NaT` values
- [x] 1.2 Preserve meaningful special actions as partial observations and classify empty placeholders
- [x] 1.3 Add focused normalization and endpoint coverage tests

## 2. Provider-Specific Daily Coverage

- [x] 2.1 Define CNInfo supported exchanges and split CNInfo/TDX daily universes
- [x] 2.2 Expose BSE CNInfo exclusion reason without disabling TDX BSE maintenance
- [x] 2.3 Add scheduler and maintenance routing tests

## 3. Effective-Date Evidence

- [x] 3.1 Add additive effective-date evidence storage and idempotent database operations
- [x] 3.2 Implement bounded special-action announcement candidate discovery
- [x] 3.3 Keep candidate-only evidence out of CNInfo factor derivation and allow resolved evidence
- [x] 3.4 Add read-only API access for effective-date evidence

## 4. Verification and Operations

- [x] 4.1 Run database, provider, scheduler, API, and factor-governance regressions
- [x] 4.2 Document deployment, full-history rerun, BSE exclusion, and discovery commands
- [x] 4.3 Review source isolation, migration safety, and production-factor non-impact
