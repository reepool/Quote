## 1. Data Model And Configuration

- [x] 1.1 Add source-observation and canonical-series database models plus additive migration/bootstrap support
- [x] 1.2 Add adjustment-factor governance configuration with legacy-default reads, canonical version, fallback policy, and quality thresholds

## 2. Normalization And Storage

- [x] 2.1 Implement pure source-path normalization, unit-baseline cumulative construction, consistency metrics, and bounded anomaly samples
- [x] 2.2 Implement observation upsert/query operations with source profile, normalization version, quality status, and ingestion lineage
- [x] 2.3 Implement canonical-series replace/query operations and version-level coverage/quality summaries

## 3. Production Write Containment

- [x] 3.1 Add a shared A-share factor persistence path that writes source observations before legacy-compatible rows
- [x] 3.2 Rebase legacy-compatible cumulative values from event ratios so provider basis changes cannot create new source-transition jumps
- [x] 3.3 Route daily, weekly, gap-repair, and historical factor writes through the shared persistence path without changing non-A-share behavior

## 4. Rebuild And Validation Workflow

- [x] 4.1 Implement dry-run-first, sequential, checkpointed AkShare full-history observation backfill with targeted instrument support
- [x] 4.2 Implement canonical series rebuild from source-complete observations and quality-gate evaluation against legacy and TDX evidence
- [x] 4.3 Add manual scheduler task configuration, task method, bounded Telegram report, and operator parameters

## 5. Read And Inspection Surfaces

- [x] 5.1 Add configuration-controlled legacy/canonical factor reads with explicit fallback metadata and cache isolation
- [x] 5.2 Add read-only API endpoints/models for source observations, canonical rows, and quality summaries
- [x] 5.3 Disclose factor dataset, canonical version, and fallback status in adjusted quote response metadata

## 6. Verification And Documentation

- [x] 6.1 Add focused unit tests for source isolation, rebasing, normalization, canonical gates, resumability, routing, API, and scheduler reporting
- [x] 6.2 Document the diagnosed production risk, phased migration, dry-run/write commands, quality thresholds, promotion, and rollback
- [x] 6.3 Run focused regression tests, syntax/diff checks, and strict OpenSpec validation
