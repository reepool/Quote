## Context

Historical quote gap repair already has lifecycle filtering for inactive, delisted, metadata-only, and stale-no-quote instruments. The current A-share index path also has a conservative 7-day fallback that treats a delisted index whose latest local quote is shortly before `delisted_date` as terminal after the latest quote date. That reduced noisy weekly gap reports, but it leaves an important lifecycle decision in repair-time heuristics instead of governed master metadata.

The repository already has the right storage surface for formalizing this: `index_lifecycle_evidence` includes `last_quote_date`, `effective_date`, evidence source, confidence, and diagnostics. A-share index governance can already write direct CNIndex lifecycle evidence, series-inferred termination evidence, and local stale-no-quote evidence. This change makes the terminal quote boundary a first-class contract and makes gap repair consume that contract before it falls back to local quote freshness.

## Goals / Non-Goals

**Goals:**

- Treat A-share index `last_quote_date` as governed lifecycle evidence for terminal no-trade periods.
- Make A-share index governance derive, persist, and report terminal quote boundaries with source and confidence.
- Make historical gap repair use persisted index lifecycle evidence before source requests, delisted-date clipping, or local stale/no-quote fallback.
- Keep fallback behavior visible and degraded when no governed terminal quote boundary exists.
- Add regression tests that distinguish metadata-backed lifecycle skips from heuristic skips.

**Non-Goals:**

- Do not delete, rewrite, or compact historical quote rows.
- Do not introduce a new lifecycle evidence table while `index_lifecycle_evidence` can represent the required contract.
- Do not broaden this change to HKEX, stock delisting, or non-A-share index lifecycle policies.
- Do not require historical backfill to perform an implicit current master refresh unless the operator explicitly requests governance refresh.
- Do not make local quote absence alone authoritative for confirmed index termination.

## Decisions

1. Reuse `index_lifecycle_evidence.last_quote_date` as the formal terminal quote boundary.

   This keeps lifecycle provenance in the existing evidence table alongside `source`, `confidence`, `event_type`, and diagnostics. A separate table would duplicate the same identity, audit, and upsert concerns without adding meaningful separation.

2. Read lifecycle evidence by precedence, not only by latest update timestamp.

   Gap repair should prefer evidence with an explicit `last_quote_date` from direct official lifecycle evidence or series-inferred official evidence. Local quote freshness evidence remains lower confidence. When multiple rows exist for the same index, the reader should choose the most authoritative usable boundary and retain diagnostics for reporting.

3. Use `last_quote_date` before `effective_date` for repair-window clipping.

   `effective_date` is the lifecycle event date; it is not always the last date with a tradable or published quote. For gap repair, the terminal quote boundary is the date after which missing quote rows are expected. If only `effective_date` exists, it can still bound the lifecycle window, but reports should make clear that the stronger terminal quote field was unavailable.

4. Retire the 7-day delisted-index rule as normal behavior.

   The existing rule can remain only as an explicit degraded fallback for records without governed terminal quote evidence. Its use must be counted and sampled so operators can identify indexes that still need lifecycle metadata rather than mistaking the fallback for normal governance.

5. Keep historical and current governance semantics separated.

   Weekly historical repair may consume existing lifecycle evidence without refreshing current master data by default. Operators can still request explicit A-share index governance refresh to populate or update evidence before repair.

## Risks / Trade-offs

- Official index sources may not provide a clean last quote date for every terminated series -> infer from local quotes only when tied to official lifecycle evidence, and tag confidence/source so it is not confused with direct official data.
- Local stale-no-quote evidence may hide a recoverable upstream gap if treated as authoritative -> keep it below official evidence, make it configurable, and report it as degraded/fallback lifecycle handling.
- Multiple evidence rows can disagree -> define deterministic precedence and keep samples/diagnostics in reports for audit.
- Removing the heuristic too early could reintroduce noisy weekly reports for indexes missing metadata -> keep a temporary degraded fallback path until backfill coverage is validated.
- Historical repair can use stale lifecycle evidence if governance has not run recently -> expose evidence source/update diagnostics and allow explicit governance refresh before repair.

## Migration Plan

1. Normalize evidence read/write paths so terminal quote boundaries and confidence precedence are deterministic.
2. Run A-share index governance refresh to populate direct and inferred `last_quote_date` evidence for known terminated indexes.
3. Update gap repair to consume metadata-backed terminal boundaries first and report any heuristic fallback as degraded.
4. Validate weekly `find_gap_and_repair` reports: delisted-index no-trade periods should appear as lifecycle skips, and fallback counts should trend toward zero.
5. Roll back by disabling the new metadata-backed filter only if tests or live reports show active indexes being skipped incorrectly; do not delete evidence rows during rollback.

## Open Questions

- Which confidence labels should be treated as authoritative enough to suppress the 7-day fallback entirely: direct official only, or direct plus series-inferred official evidence?
- Should governance expose a separate remediation report for indexes that still require heuristic fallback after refresh?
