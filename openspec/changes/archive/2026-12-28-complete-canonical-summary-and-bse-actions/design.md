## Context

The stable canonical series was promoted before the normalized summary helper became the single source of truth. Its persisted decisions and instrument statuses are complete, but scalar `coverage_ratio`, `conflict_count`, and `overall_completeness` still reflect an older report. Existing decision migration compacts reports but does not recompute those fields.

For BSE, the exchange's current company-filter endpoint returns successful empty payloads for companies known to have official distributions. The current market initialization endpoint is live and exposes recent official announcements with PDF attachments. A bounded probe of 37 recent pages found 11 implementation announcements, and a sample PDF deterministically exposed the distribution terms, record date, ex-date, cash arrival date, and share arrival date. The endpoint is suitable for recent incremental evidence but not for asserting full historical coverage.

## Goals / Non-Goals

**Goals:**

- Recompute canonical quality summaries from normalized persisted decisions and instrument statuses without changing factor rows.
- Provide a dry-run-first explicit summary refresh and make existing decision migration repair stale summaries.
- Consume the BSE official recent-market announcement feed once per daily run, not once per instrument.
- Persist standard BSE implementation terms under a distinct official source and bounded requested interval.
- Preserve source isolation and disclose recent-window-only coverage.
- Validate non-trading-day orchestration without advancing a completed-session watermark incorrectly.

**Non-Goals:**

- Do not rebuild or alter canonical factor economics during summary repair.
- Do not claim BSE official full-history completeness.
- Do not replace BSE TDX XDXR or Sina/AkShare factor paths.
- Do not write BSE or TDX evidence into CNInfo rows.
- Do not use LLM output to fabricate fields that deterministic PDF parsing cannot establish.

## Decisions

### Refresh summaries transactionally from normalized rows

Add `refresh_summaries` to canonical storage maintenance. The database operation loads all normalized decisions and instrument statuses for each requested series, calls the shared `summarize_canonical_decisions`, merges the result into the existing bounded report, and updates scalar series columns in one transaction. Dry-run returns before/after metrics and factor-row counts; apply verifies factor-row counts are unchanged.

Decision migration also invokes the same refresh after decision identity and payload validation. This keeps old promoted versions consistent without requiring a factor rebuild or re-promotion.

Alternative considered: rerun full three-source selection. Rejected because persisted decisions and factor rows are already valid and a full run would add network/runtime risk without changing the stale metadata cause.

### Use the BSE recent market feed with local bounded filtering

Configure the BSE provider for `initDisclosureList.do` in a recent-market mode. The provider accepts market scope, scans pages newest-first, normalizes nested disclosure rows, filters locally by requested date, keyword, and optional symbol, and stops after passing the requested start date or a configured page cap.

The daily workflow performs one BSE market scan and then partitions records by instrument. It never scans the same market pages once per BSE stock.

Alternative considered: continue using `companyAnnouncement.do`. Rejected because repeated live probes returned false empty responses for known implementation announcements.

### Parse only standard implementation documents deterministically

Add a BSE corporate-action parser for titles containing `权益分派实施公告`. It downloads the official PDF through the common announcement attachment retriever, reuses the existing PDF text extraction, and accepts only explicit patterns for per-ten-share cash/bonus/capitalization terms and labeled dates.

Successful observations use `source=bse`, `source_profile=bse_dividend_implementation`, per-share normalized values, official attachment lineage, and deterministic source event keys. Parse failures remain visible diagnostics and do not create complete economic observations.

Alternative considered: route every BSE document through LLM. Rejected because standard implementation PDFs are highly regular and deterministic extraction is cheaper, reproducible, and easier to audit.

### Keep official BSE events as evidence, not a new production factor source

BSE official observations are persisted and reported but do not enter the current SSE/SZSE canonical series and do not overwrite the maintained Sina/AkShare factor table. TDX remains the independent BSE XDXR reference. A future full-history official source can justify a separate BSE canonical design.

### Separate non-trading-day verification from trading-session completion

Offline and non-trading-day validation covers provider normalization, PDF parsing, idempotent persistence, summary refresh, and daily deferral/no-op behavior. Operational watermarks advance only when the ordinary quote/factor predecessor reports a successfully persisted completed trading session. A final live new-session merge therefore remains a scheduled production observation on the next trading day.

## Risks / Trade-offs

- [BSE recent feed changes response shape] -> Fail closed, preserve the prior cursor, and keep TDX/Sina daily paths running independently.
- [The recent feed truncates history] -> Record exact requested/observed bounds and never label the source full-history complete.
- [PDF wording varies] -> Persist parse diagnostics and skip promotion of incomplete observations rather than guessing.
- [A full-market BSE scan increases requests] -> Stop as soon as pages are older than the overlap window, cap pages, pace requests, and scan once per run.
- [Summary refresh could accidentally alter factors] -> Compare canonical row counts before and after and update only series status/report columns.

## Migration Plan

1. Deploy provider/parser, summary refresh, daily integration, tests, and configuration while the BSE stage remains bounded.
2. Run canonical `refresh_summaries` in dry-run, verify coverage becomes 1.0 and conflicts become zero, then confirm apply.
3. Run a BSE recent-window dry-run/live probe and one targeted write; verify source isolation and official PDF lineage.
4. Run the combined daily task on a non-trading day to verify safe no-op/deferred behavior.
5. Observe the next completed trading-day quote predecessor and CNInfo/BSE daily run for actual watermark and targeted canonical continuation.

Rollback disables the BSE official stage and leaves its additive observations for audit. Canonical summary rollback restores only the prior status/report snapshot; canonical factor rows never change.

## Open Questions

- A reliable official BSE full-history query remains unavailable; historical official backfill is deferred until the exchange exposes a stable bounded archive endpoint or bulk file.
