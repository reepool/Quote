## Context

The daily quote update treats A-share indexes as active instruments when `data_config.instrument_types` includes `index`, but current master-data governance only refreshes `stock` instruments for `SSE`, `SZSE`, and `BSE`. Index rows created by historical BaoStock or AkShare imports can therefore remain `active` long after the publisher has stopped calculation or public dissemination. When those rows lag behind the target date, normal daily update repeatedly calls BaoStock and AkShare, sometimes spending tens of seconds on symbols that should have been skipped by lifecycle policy.

Indexes are not the same lifecycle object as listed stocks. An index can be terminated, suspended from publication, moved between dissemination channels, or remain listed in an index catalog while its related total-return or price-return companion stops publishing. The system must preserve historical index data for research while preventing terminated or stale-no-quote indexes from polluting daily update performance and reports.

Official publisher sources are available for the first implementation scope:

- CNIndex provides an official index list workbook, detail endpoint, announcement pages/PDFs, and official daily index market data for Shenzhen/Guozheng/CNI indexes.
- CSIndex provides official basic information endpoints for CSI/SSE/cross-market indexes, and its site should be treated as the lifecycle authority for those index families.
- BaoStock and AkShare remain useful as fallback quote sources and diagnostics, but they do not own final index lifecycle decisions.

The AlphaFocus case is the reference production bug: CNIndex announced on 2026-04-14 that `980055`, `980056`, and `980057` stop calculation/publication effective 2026-05-14. The paired total-return versions `480055`, `480056`, and `480057` are not directly named in that sentence but share the same official series and stopped returning daily data after 2026-05-13. Governance must support both direct announcement matches and conservative series-level inference with explicit confidence.

## Goals / Non-Goals

**Goals:**
- Add an official-source-backed index master governance policy for A-share indexes.
- Classify index lifecycle state before quote requests are made.
- Prefer official index daily data for supported families and keep BaoStock/AkShare as fallback or diagnostics.
- Preserve historical index quotes and avoid forward-filling terminated indexes.
- Make lifecycle skips, official-source degradation, fallback usage, and evidence URLs visible in daily reports.
- Keep the implementation conservative: missing official evidence should produce stale or review diagnostics, not fabricated termination dates.

**Non-Goals:**
- Do not build full global index governance beyond `SSE` and `SZSE` A-share index families in this change.
- Do not remove BaoStock or AkShare index support.
- Do not rewrite the stock master sync path.
- Do not infer historical point-in-time index membership or constituents.
- Do not forward-fill index quotes after the last official quote date.
- Do not use ordinary quote gaps alone as confirmed termination evidence.

## Decisions

### Add a dedicated index policy under shared governance

Index governance will be a sibling policy to A-share stock and HKEX governance. `ensure_instrument_master_fresh()` will remain the shared pre-run entry point, but it will dispatch index scope to a dedicated index policy instead of expanding `sync_instrument_master(... instrument_types=['stock'])`.

Alternative considered: pass `instrument_types=['stock', 'index']` into the existing A-share stock sync. Rejected because stock sync uses BaoStock listing/outDate semantics and BSE delisting confirmation logic that do not map cleanly to publisher-driven index calculation/publication lifecycle.

### Treat official announcements as highest lifecycle authority

The lifecycle engine will ingest publisher announcement metadata and PDFs, classify termination/suspension/publication-change events, and link evidence to affected index codes. Direct code matches receive the highest confidence. Series-level inference, such as `980055` implying `480055` when the paired total-return index shares the same CNIndex series and official quote cessation confirms it, is allowed only with explicit `series_inferred` confidence and diagnostics.

Alternative considered: rely only on current index list disappearance. Rejected because CNIndex can keep a terminated or related index in a catalog while daily quote publication stops, and absence from a list may also be a source coverage issue.

### Separate lifecycle state from tradability flags

The system will avoid overloading stock states such as `delisted` for indexes. Index lifecycle states should be explicit:

- `active_quote`: official lifecycle is active and daily quote is expected.
- `stale_no_quote`: official lifecycle is not confirmed terminated, but official/fallback quote data has stopped beyond a configured trading-day threshold.
- `calculation_terminated`: official evidence confirms calculation/publication termination.
- `inactive`: official source classifies the index outside the active update scope.
- `review_required`: evidence is contradictory or only weakly inferred.

`is_active` and `trading_status` remain operational filters for current update selection. Confirmed terminated indexes should be excluded from current updates, but historical rows remain queryable.

Alternative considered: write `status=delisted` for terminated indexes. Rejected because it conflates exchange-listed securities with publisher-calculated benchmarks and makes reports misleading.

### Promote official index quote sources without removing fallbacks

Daily index route order should become official-first where coverage exists, for example CNIndex before BaoStock/AkShare for CNIndex families. The official quote source will normalize daily OHLCV fields and provenance into existing quote records. Fallbacks are still used when the index is lifecycle-active and the official source is temporarily unavailable or unsupported.

Alternative considered: keep official sources for lifecycle only and leave quotes on BaoStock/AkShare. Rejected because official daily data solves the same freshness and source-quality problem for many indexes and provides stronger diagnostics when an index stops publishing.

### Store source evidence separately from quote rows

Lifecycle decisions need source URL, announcement title/date, effective date, matched codes, confidence, parser version, and raw snapshot metadata. This should live in metadata/evidence storage rather than overloading `daily_quotes` or a few nullable columns on `instruments`. `instruments` stores the current operational state; evidence tables or JSON metadata preserve why the state was chosen.

Alternative considered: only update `instruments.status` and `delisted_date`. Rejected because inferred relationships and PDF evidence need auditability, and future corrections must be explainable.

### Gate official master rows through configurable admission rules

Official index lists are evidence, but not every official row is safe to map into the current `instruments.instrument_id` namespace. CNIndex can publish different indexes under the same six-digit `指数代码` in separate namespaces, especially bond indexes where `.CNI` differs. The first release SHALL use configurable master-admission rules before writing `instruments`: if the configured canonical key is duplicated and the configured conflict-signature fields differ, the group is skipped and reported instead of being merged.

Alternative considered: hard-code the known duplicate bond codes or keep the last row. Rejected because hard-coded code lists are brittle and keeping an arbitrary row can merge distinct indexes, contaminating lifecycle decisions and quote history.

### Do not let stale quote data alone terminate an index

If official quote data and fallback quote sources are empty for an otherwise official-listed index, the lifecycle policy may mark it `stale_no_quote` and skip normal daily requests after the configured threshold. It must not mark `calculation_terminated` without announcement or publisher lifecycle evidence. This addresses performance without silently fabricating lifecycle events.

## Risks / Trade-offs

- Official web endpoints are front-end APIs and may change -> Keep source adapters isolated, add fixtures, cache official snapshots, and keep BaoStock/AkShare fallbacks.
- PDF announcements may be image-heavy or title-only -> Store announcement metadata and parser diagnostics; do not require every PDF to parse perfectly before reporting candidates.
- Series inference can overreach -> Require explicit paired-code relationship, matching series metadata, quote cessation evidence, and a lower confidence label.
- Official quote data can be delayed or have different field semantics -> Record source and field mapping; do not overwrite existing historical quotes differently without upsert lineage.
- Skipping `stale_no_quote` indexes can hide later resumed publication -> Run governance refresh before current daily updates and allow a review/recheck path to reactivate indexes with renewed official quote evidence.
- Adding official sources may increase network calls -> Cache index lists/announcements by date and separate master-governance refresh from per-instrument quote fetching.

## Migration Plan

1. Add configuration for index governance sources, freshness thresholds, stale-no-quote thresholds, and official quote route aliases.
2. Add CNIndex and CSIndex source adapters with fixture-backed list/detail/announcement/quote parsing.
3. Add lifecycle evidence storage and index state decision logic.
4. Wire index governance into daily pre-run governance for current A-share daily updates.
5. Update daily quote routing so official sources are preferred for lifecycle-active indexes with supported official quote coverage.
6. Add report rendering for index governance and quote-source diagnostics.
7. Run fixture validation using the AlphaFocus termination announcement and local stale indexes.
8. Run bounded live smoke tests for a small set of active CNIndex and CSIndex indexes before enabling broad production routing.

Rollback is configuration-first: disable index governance or official index quote sources to return to BaoStock/AkShare index routes. Stored lifecycle evidence remains audit data. Historical quotes are not deleted by this change.

## Open Questions

- Should `stale_no_quote` indexes be stored with `is_active=0` immediately, or kept `is_active=1,trading_status=0` with a new lifecycle metadata field until the schema is expanded?
- Should BSE indexes remain AkShare-only and out of scope for the first governance version?
- Which CSIndex announcement/search endpoint should be used as the primary machine-readable lifecycle source after live endpoint validation?
- Should official quote data overwrite same-day BaoStock/AkShare quote rows or only fill missing dates in the first release?
