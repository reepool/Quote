## 1. Configuration Identities

- [x] 1.1 Add venue `CQCOAL`, source profile `cqcoal_bspi_weekly_port_price`, commodity `CN.COAL.PORT_PRICE.BSPI.CQCOAL`, and series `CMD.CN.COAL.PORT_PRICE.BSPI.CQCOAL.WEEKLY` in `config/11_futures.json` using the existing special-commodity field contract, including `max_period_lag_days`, `freshness_warning_days=14`, listing pagination sufficient for full-history dry-run, and a provisional `source_available_from` that is only a listing-window lower bound for the public-price master-field gate.
- [x] 1.2 Add comparison scope `cn_coal_bspi_cctda` for the existing CCTDA commodity without remapping `cn_coal_bspi` yet. Do not change `cn_coal_bohai_port_inventory`, TTCI, CBCFI, or other non-BSPI CCTDA identities.
- [x] 1.3 Set `research_role=primary` on the CQCOAL source profile only. Keep the CQCOAL series `active=true`, keep `cn_coal_bspi` and the CCTDA source profile as the current research primary, and leave the daily scheduler `scope_ids` unchanged until 6.4.

## 2. Shared Parser And CQCOAL Provider

- [x] 2.1 Extract the CCTDA period-and-unique-value fact parser into a shared helper, keep publication-date parsing in each provider, and keep existing CCTDA fixture tests passing.
- [x] 2.2 Implement `CqcoalBspiPortPriceProvider` against the public weekly-review listing and discovered article records only; HTTP origin, POST with the existing retry bounds, `info_dteStr` as publication date, CCTDA-compatible legal-empty `date_gap_fill` when the listing window has no weekly review, no id scan, no homepage snapshot, no article-body persistence.
- [x] 2.3 Register the provider and a `compiler_public_price` governance adapter that reuses the public-price master/date gate with compiler provenance labels.
- [x] 2.4 Add fixture unit tests for listing discovery, week-35/week-36 parse from catalog publication date, metric-not-reported when title has no price, homepage-snapshot rejection, max-period-lag drop, and no write onto the CCTDA series.

## 3. Comparison Diagnostic Isolation

- [x] 3.1 Emit `comparison_source_observation_stale` for `research_role=comparison` source profiles and keep `source_observation_stale` for the CQCOAL primary.
- [x] 3.2 Exclude comparison freshness, listing failure, parse failure, and no-parseable outcomes from aggregated task status and `date_governance` when the CQCOAL primary is not blocked and not primary-stale.
- [x] 3.3 Compare each newly fetched observation with the other series’ stored value on the same report-period end; record `bspi_compiler_reprint_value_conflict` without merging, overwriting, or downgrading the aggregated job.
- [x] 3.4 Report `research_primary_series_empty` when a scheduled remapped `cn_coal_bspi` run has no stored CQCOAL observation.
- [x] 3.5 Add unit tests for fresh-primary/stale-reprint, comparison listing failure with successful primary, stale-primary, legal empty compiler window, empty primary, and stored-value conflict diagnostics.

## 4. Consumer Remap

- [x] 4.1 Do not remap production `cn_coal_bspi` yet. Use fixtures or `cn_coal_bspi_cctda` for CCTDA comparison tests, and explicit CQCOAL `series_id` for compiler tests.
- [x] 4.2 After or with 6.4, move `dcf_role=thermal_coal_port_price_cycle_anchor` to the CQCOAL commodity as metadata hygiene and remove it from the CCTDA commodity.
- [x] 4.3 After or with 6.4, prefer `CN.COAL.PORT_PRICE.BSPI.CQCOAL` in `config/business_profile_product_catalog.json`; keep CCTDA as a lower-priority `candidate_only` target.
- [x] 4.4 Add dictionary coverage for the CQCOAL commodity while keeping the CCTDA commodity. Leave live-config tests that resolve `cn_coal_bspi` to CCTDA unchanged until 6.4; move CCTDA-only cases that can already use `cn_coal_bspi_cctda`.

## 5. Current Documentation

- [x] 5.1 After or with 6.4, update both current special-commodity requirement docs, including the enhancement source table that still names CCTDA as the BSPI 主源 and the historical `scope_id=cn_coal_bspi` backfill examples, so `cn_coal_bspi` is the compiler primary, CCTDA is comparison-only, and reprint backfill uses `cn_coal_bspi_cctda` or the explicit CCTDA series id.
- [x] 5.2 After or with 6.4, update the scheduler task description/note to name CQCOAL as the research-primary BSPI source and CCTDA as reprint comparison.

## 6. Rollout Gates

- [x] 6.1 Run a short-window dry-run of `special_commodity_observation_backfill` for the CQCOAL series id and confirm parseable recent weeks, including any week CCTDA has not reprinted.
- [x] 6.2 Run a full-history dry-run, record first/latest period ends and coverage, set listing pagination if the start date was truncated, and overwrite the provisional `source_available_from` with the first continuously parseable report-period end.
- [x] 6.3 Production-write the CQCOAL series, then repeat write to prove semantic idempotency and unchanged CCTDA history.
- [x] 6.4 After 6.3 succeeds, atomically remap production `cn_coal_bspi` to CQCOAL, add `cn_coal_bspi_cctda` to the daily job `scope_ids`, set CCTDA `research_role=comparison`, complete 4.2/4.3/5.1/5.2, update remaining live-config tests, and confirm a representative domestic spot run does not warn or block solely because the CCTDA reprint lags or its listing fails. Other domestic scopes such as 100ppi and NBS must still be able to warn or block the same job. Comparison diagnostics must still appear in the existing operator report payload.
