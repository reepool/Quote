## Context

CNInfo dividend rows for share reform and restructuring commonly contain an
announcement date, record date, distribution type, and economic terms while the
ordinary dividend `ex_date` is null. The current anchor helper combines
`ex_date` and `announcement_date` with Python `or`; Pandas `NaT` is truthy, so a
valid announcement date is skipped and the entire endpoint becomes
indeterminate. A live sample of 12 affected SSE/SZSE instruments found meaningful
economic terms in every rejected row.

The scheduled maintenance accepts one exchange list and passes it to CNInfo,
TDX, and factor benchmarking. Removing BSE from that list would incorrectly stop
TDX BSE maintenance. Existing CNInfo BSE observations must remain auditable but
CNInfo BSE requests should not continue on the scheduled path.

Special actions need a derived effective date rather than a fabricated raw
`ex_date`. CNInfo announcement metadata can discover bounded official documents,
but metadata alone does not prove the date stated inside a PDF.

## Goals / Non-Goals

**Goals:**

- Preserve meaningful CNInfo rows when any supported temporal field is present.
- Distinguish empty placeholders from meaningful partial events.
- Stop scheduled CNInfo BSE requests while retaining TDX BSE maintenance.
- Keep raw CNInfo dates unchanged and store derived effective-date evidence in a
  separate source-neutral table.
- Provide a bounded official-announcement discovery task for unresolved SSE/SZSE
  special actions.
- Keep unresolved events out of factor derivation until an effective date is
  supported by explicit evidence.

**Non-Goals:**

- Do not fill CNInfo BSE gaps from TDX or delete existing BSE observations.
- Do not infer an effective date solely from the next trading day, a price jump,
  TDX, or an announcement title.
- Do not automatically parse arbitrary PDF prose in this change; discovered
  documents remain candidates until a structured or reviewed date is supplied.
- Do not promote a canonical factor source or change production factor reads.

## Decisions

1. Evaluate temporal fields independently. `ex_date`, `announcement_date`,
   `record_date`, `share_arrival_date`, and a year-bearing fiscal period are
   checked without truthiness chaining. Announcement and record dates are valid
   evidence anchors but do not become `ex_date`.
2. A row is a placeholder only when it has no positive economic value, no
   meaningful distribution description/type, and no supported temporal field.
   Placeholders are counted and retained in diagnostics but do not create an
   event or make an otherwise valid endpoint indeterminate.
3. Define `CNINFO_SUPPORTED_EXCHANGES = {SSE, SZSE}`. Scheduled maintenance
   derives separate CNInfo and TDX universes. BSE remains in the TDX and benchmark
   paths, while the report exposes `cninfo_excluded_exchanges=[BSE]` and reason
   `source_not_supported`.
4. Persist effective-date evidence separately from source observations. Evidence
   identifies the source event, candidate/resolved date, basis, official
   announcement metadata, confidence, status, and raw audit payload.
5. Announcement discovery uses the row's announcement/record date to create a
   bounded window, normally 10 days before through 30 days after. Previous and
   next corporate-action dates are secondary bounds only when structured anchors
   are absent.
6. Discovery selects official titles using event-specific terms for share reform,
   restructuring capitalization, consideration delivery, listing, resumption,
   and implementation. Metadata discovery creates `candidate` evidence; only an
   explicit parsed/reviewed date creates `resolved` evidence.
7. Factor derivation can use resolved evidence as the source date while retaining
   the original CNInfo `ex_date` as null. TDX and quote behavior remain validation
   evidence rather than raw CNInfo enrichment.

## Risks / Trade-offs

- [More rows become partial instead of indeterminate] -> Preserve fail-closed
  factor gates; partial rows still cannot generate factors without resolved dates.
- [Announcement scans increase CNInfo traffic] -> Manual-only, bounded per-event
  windows, sequential requests, checkpointable targets, and conservative limits.
- [A candidate announcement may be unrelated] -> Store title/reason as candidate;
  do not assign an effective date from metadata alone.
- [Daily source split could accidentally omit BSE TDX] -> Test provider-specific
  exchange and instrument universes independently.
- [Schema migration on a large quotes database] -> Add one independent table and
  indexes with `CREATE TABLE/INDEX IF NOT EXISTS`; no rewrite of existing tables.

## Migration Plan

1. Deploy additive schema and provider changes, then restart the application.
2. Re-run the existing full-history CNInfo checkpoint so SSE/SZSE special rows are
   persisted as partial evidence and the 170 false indeterminate states clear.
3. Run the special-action discovery task in dry-run on a small sample, then write
   candidate evidence for the unresolved SSE/SZSE set.
4. Keep BSE CNInfo history unchanged; subsequent scheduled runs report BSE as
   excluded from CNInfo while continuing TDX BSE maintenance.
5. Rollback disables the discovery task and source split; the additive evidence
   table may remain unused without affecting existing reads.

## Open Questions

- Full PDF text extraction and automatic date parsing require a later change after
  candidate announcement coverage and document formats are measured.
