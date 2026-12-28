## Context

BSPI is a weekly Bohai-Rim six-port 5500 kcal equivalent composite in `CNY/ton`. Quote already stores it as `CMD.CN.COAL.PORT_PRICE.BSPI.CCTDA.WEEKLY` through `CctdaBspiPortPriceProvider`, `association_public_price` governance, and scope `cn_coal_bspi`. The observation contract is settled: report-period end is `observation_date`; publication date is stored separately; only factual fields persist; CCTDA `/api` is forbidden; CCTD daily spot is a different blocked series.

CCTDA is a reprint catalog, not the compiler. After 2026-09-02 the association listing stopped carrying new weeks while 秦皇岛煤炭网 continued to publish week 35 (728, period 2026-09-02–09-08) and week 36 (728, period 2026-09-09–09-15, published 2026-09-16). The domestic spot job then warned `source_observation_stale` against the reprint, which is the wrong research signal.

The compiler site is HTTP-only (`https://www.cqcoal.com` refused). Public weekly-review and article pages are JavaScript shells. The pages themselves load:

- listing: `POST http://www.cqcoal.com/mars-web/indexmark/listPage`
- article: `POST http://www.cqcoal.com/mars-web/indexmark/infoById`

Those calls currently succeed without login and return the same “本报告期 + 报收于” wording already parsed from CCTDA reprints. The homepage snapshot `indexmark/infonew` also returns the latest composite, but its date is a display date, not the report-period end. There is no `robots.txt`. Site copyright requires attribution when reprinting; Quote’s existing reuse policy already stores only facts plus source URL.

This change stays inside the special-commodity layer. The write owner remains `SpecialCommodityPriceSyncService` / `special_commodity_observation_backfill`. It is not a framework change and MUST NOT grow `data_manager.py`, `research/storage.py`, `scheduler/tasks.py`, or `api/routes.py` with domain logic.

## Goals / Non-Goals

**Goals:**

- Make the compiler weekly-review catalog the research-primary BSPI source.
- Keep CCTDA reprints as an independently stored comparison series.
- Reuse the existing master → provider → date → persist pipeline, job id, lookback, and observation contract.
- Stop reprint lag from impersonating research-primary staleness.
- Remap scope-based research reads and catalog candidates to CQCOAL without deleting CCTDA history.

**Non-Goals:**

- No source-chain merge into one canonical series.
- No new BSPI scheduler job or Telegram command.
- No CCTD daily-spot unblock, Sina/China5e reprint provider, or membership login.
- No sequential article-id scan, article-body archive, or homepage-snapshot observations.
- No generalization of `ConfiguredSourceChainProvider` (it is FRED/EIA only).
- No provenance platform, schema registry, or new commodity tables.
- No HTTPS-only cutover while the compiler origin refuses TLS.
- No backfill of CQCOAL rows onto the CCTDA series, and no deletion of CCTDA rows.
- No remapping of other CCTDA identities (`cn_coal_bohai_port_inventory`, TTCI, CBCFI, or non-BSPI CCTDA series).
- No Tuesday release plan or invented weekly schedule for BSPI; CQCOAL follows the same source-observed calendar contract already used by CCTDA, including current `available_at` semantics. If `establish-temporal-data-availability-governance` lands first, inherit that CCTDA calendar contract rather than adding a compiler-specific availability model.

## Decisions

### Keep source-suffixed identities; remap the research scope

Follow the existing special-commodity pattern (`venue` + `commodity_id` includes source + `CMD.{commodity_id}.{FREQ}`):

| Role | Venue | commodity_id | series_id | scope_id |
|---|---|---|---|---|
| Research primary | `CQCOAL` | `CN.COAL.PORT_PRICE.BSPI.CQCOAL` | `CMD.CN.COAL.PORT_PRICE.BSPI.CQCOAL.WEEKLY` | `cn_coal_bspi` |
| Comparison | `CCTDA` | `CN.COAL.PORT_PRICE.BSPI.CCTDA` | `CMD.CN.COAL.PORT_PRICE.BSPI.CCTDA.WEEKLY` | `cn_coal_bspi_cctda` |

`cn_coal_bspi` is the name operators and the daily job already use for “the BSPI research series”. Remapping it is an intentional breaking change for scope-based callers. Explicit CCTDA ids stay stable.

Alternative considered: introduce a source-neutral `CN.COAL.PORT_PRICE.BSPI` and hide the compiler behind `ConfiguredSourceChainProvider`. Rejected because current identities are source-suffixed, the FRED/EIA chain is a different domain, and silent fallback would mix reprint rows into a compiler-named series.

Alternative considered: leave `cn_coal_bspi` on CCTDA and add `cn_coal_bspi_cqcoal`. Rejected because every current consumer of the research scope would keep the stale reprint.

### New provider, same pipeline

Add `cqcoal_bspi_weekly_port_price` with `provider_adapter=cqcoal_bspi_weekly_port_price` and register it next to the CCTDA adapter. Governance is a provenance-labeled variant of the existing public-price master/date gate (`compiler_public_price`), not a new pipeline. Required master fields stay the same: `data_kind=market_price`, source name/URL/lifecycle, period and price semantics, `reuse_policy=internal_research_factual_observations_only`. Quality flag MUST say compiler public web, not association.

Alternative considered: reuse `association_public_price` unchanged. Rejected because the quality flag would label 秦皇岛煤炭网 as an association source.

Alternative considered: expand `ConfiguredSourceChainProvider.PROVIDERS`. Rejected; that adapter selects one value per date for oil benchmarks and is the wrong contract for a named comparison series.

### Discover through the public weekly-review catalog, parse shared facts

Provider behavior:

1. Page the listing endpoint the public `weeklycheck.jsp` page already calls.
2. Keep rows whose title identifies `环渤海动力煤价格指数周评`.
3. Treat listing `info_dteStr` as publication date for lookback and stored `publication_date`. Do not require the CCTDA article-body `20XX-XX-XX HH:MM:SS` pattern; CQCOAL `info_cont` typically has period and value only.
4. Fetch `infoById` only for discovered ids.
5. Share only the period-and-unique-value fact helper with CCTDA. Each provider supplies publication date from its own catalog record.
6. Observation date = period end. Ignore `infonew` display dates and `period` codes such as `20263800`. Apply the same configured `max_period_lag_days` rule as CCTDA.
7. Source URL = `http://www.cqcoal.com/exp/checkdet.jsp?id={id}`. Catalog evidence URL = `http://www.cqcoal.com/exp/weeklycheck.jsp`.
8. Default `base_url=http://www.cqcoal.com`. No credentials in repo.
9. Listing and article calls are POST. Reuse `request_post` with the same bounded retry policy as `_request_with_retry`; do not add a new HTTP stack. The existing helper is GET-only.

Shared period/value extraction is allowed because two current callers share that wording and the CCTDA copy can be deleted. Publication date, transport, and discovery stay provider-specific. CCTDA fixture tests MUST keep passing after the extract. CQCOAL catalog titles are `第N周` and usually have no price, so title-value recovery is optional and must not be required.

This listing is the public page contract, not a robots-disallowed structured API. Still forbid sequential id scans and body persistence.

### Comparison lives in the same job with isolated freshness

`special_commodity_domestic_spot_price_sync` already aggregates every configured scope into one governance run. Putting CCTDA in that run without isolation would recreate the original bug: reprint lag or a CCTDA listing/parse blocker would still mark the whole domestic spot job 部分完成 or blocked after the compiler primary succeeded.

`research_role=primary|comparison` MUST live on the **source profile**, because freshness and pipeline aggregation read `source_cfg`, not commodity `dcf_role`. Comparison freshness emits `comparison_source_observation_stale`. Comparison listing failures, parse failures, and `*_no_parseable_observations` stay on the CCTDA `per_source` record as diagnostics. None of those comparison outcomes, by themselves, may set aggregated task status or `date_governance` to warning/blocked when the CQCOAL primary is not blocked and not primary-stale.

Primary CQCOAL freshness keeps `source_observation_stale` and can still warn the job. Primary CQCOAL listing/parse failure still blocks. A scheduled run of remapped `cn_coal_bspi` with zero stored CQCOAL observations is `research_primary_series_empty`, not a legal empty success.

Overlap comparison checks each newly fetched CQCOAL or CCTDA observation against the **other series’ already stored** value for the same report-period end. Mismatches emit `bspi_compiler_reprint_value_conflict` as a comparison diagnostic, do not write across series, and do not by themselves downgrade the aggregated job.

Alternative considered: drop CCTDA from the daily job and compare only on demand. Rejected because comparison would stop updating. Isolation is smaller than a second job.

### Consumer remap is scope plus catalog, not `dcf_role`

Live research-primary reads are `scope_id=cn_coal_bspi` and the stored CQCOAL series. Live DCF special-commodity context reads **approved company exposure mappings** (`revenue_series_id` / `cost_series_ids`), not commodity `dcf_role`. No Python consumer currently reads `dcf_role`.

- Remap `cn_coal_bspi` and update tests that resolve that scope to the CCTDA series.
- Prefer `CN.COAL.PORT_PRICE.BSPI.CQCOAL` in `business_profile_product_catalog.json`; keep CCTDA as a lower-priority `candidate_only` target. This does not authorize DCF use.
- Move `dcf_role=thermal_coal_port_price_cycle_anchor` onto the CQCOAL commodity only as metadata hygiene so future readers are not pointed at the reprint.

No DCF valuation-engine rewrite.

### Rollout stays on the existing backfill command

`source_available_from` is not claimed from the 791 listing rows. The public-price master gate still requires the field before fetch, so configuration MAY carry a provisional listing-window lower bound only to pass that gate. Short dry-run proves recent parseability; full-history dry-run overwrites the field with the first continuously parseable report-period end; then write and idempotent rewrite. The provisional bound does not authorize production write. Production daily job may include the remapped scope only after the new series has a verified lifecycle start and at least the overlapping recent weeks that CCTDA is missing.

Until that gate passes, the CQCOAL series MUST stay `active=true` so explicit `series_ids` dry-run/write can resolve it. Keep `cn_coal_bspi` on CCTDA, keep CCTDA’s source profile unmarked as comparison (or still primary), and leave the daily scheduler `scope_ids` unchanged. Do not move `dcf_role` or the company-profile preferred target until the same cutover. Cutover is atomic in the final rollout task: remap `cn_coal_bspi`, add `cn_coal_bspi_cctda` to the daily job, set CCTDA `research_role=comparison`, then move catalog/`dcf_role` metadata. Marking CCTDA as comparison earlier would silence the current reprint-staleness warning while it is still the research-primary scope. Do not use `active=false` as the gate: `CommodityUniverseSelector` drops inactive series even for explicit `series_ids`.

Empty CQCOAL listing windows MUST emit the same legal-empty `date_gap_fill` contract CCTDA already uses (`expected_periods=0`, `unresolved_dates=0`) so a quiet compiler week is not `no_source_observed_dates`. Comparison diagnostics stay in the existing `warnings` / `blockers` / `per_source` payload so the current Telegram report can still render them; isolation only changes whether those items flip aggregated status and `date_governance`.

## Risks / Trade-offs

- [Compiler listing is an undocumented page endpoint] → Treat it as the public weekly-review contract, pin parser version, fail closed on schema change, and keep CCTDA comparison. Do not add a third reprint provider in this change.
- [HTTPS is down; HTTP-only origin] → Configure HTTP explicitly. If TLS later works, add it as a governed origin change rather than guessing redirects.
- [Article endpoint may later require login] → Block or mark metric-absent; never copy CCTDA onto CQCOAL; never store credentials in git.
- [Scope remap surprises explicit-unaware callers] → Document the break; keep CCTDA ids stable; update known tests and the cycle-anchor catalog in the same change.
- [791 listing rows are not 791 governed observations] → Lifecycle start comes from parseable continuous weeks only.
- [Aggregate job warning/blocker logic is easy to get wrong] → Unit-test that comparison freshness, listing failure, and parse failure do not flip the aggregated job when the primary succeeded; do not invent a general freshness framework.
- [Shared parser could overfit compiler HTML] → Keep the existing CCTDA fixtures and add CQCOAL fixtures; reject multiple plausible values.

## Migration Plan

1. Add CQCOAL venue/source/commodity/series/provider and `cn_coal_bspi_cctda` without remapping `cn_coal_bspi`.
2. Prove provider parse and governance with fixtures, then short dry-run, then full-history dry-run.
3. Set `source_available_from`, production-write CQCOAL, confirm idempotency, and confirm CCTDA rows unchanged.
4. Remap `cn_coal_bspi`, add the comparison scope to the daily job, set CCTDA `research_role=comparison`, update the catalog candidate, move `dcf_role` metadata, and keep comparison diagnostics isolated.
5. Rollback is configuration-level: point `cn_coal_bspi` back to CCTDA and remove `cn_coal_bspi_cctda` from the daily job if needed. Do not delete CQCOAL rows already written. Do not `--amend` or rewrite CCTDA history.

## Open Questions

None that block implementation. `source_available_from` is an evidence output of the full-history dry-run, not a product decision.
