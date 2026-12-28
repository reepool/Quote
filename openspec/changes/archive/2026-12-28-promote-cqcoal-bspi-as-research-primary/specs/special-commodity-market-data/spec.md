## ADDED Requirements

### Requirement: BSPI research primary is the compiler series
The research-primary Bohai-Rim steam-coal weekly index SHALL be the independently stored CQCOAL compiler series. CCTDA reprint observations SHALL remain on their existing series and SHALL NOT act as the research-primary identity.

#### Scenario: Research scope resolves the compiler series
- **WHEN** a special-commodity run or consumer resolves `scope_id=cn_coal_bspi` without an explicit `series_ids` override
- **THEN** the selector SHALL return only `CMD.CN.COAL.PORT_PRICE.BSPI.CQCOAL.WEEKLY`
- **AND** it SHALL NOT return `CMD.CN.COAL.PORT_PRICE.BSPI.CCTDA.WEEKLY`

#### Scenario: Explicit CCTDA series remains queryable
- **WHEN** a run or consumer requests `series_ids=["CMD.CN.COAL.PORT_PRICE.BSPI.CCTDA.WEEKLY"]` or `commodity_ids=["CN.COAL.PORT_PRICE.BSPI.CCTDA"]`
- **THEN** the system SHALL operate on the CCTDA reprint series
- **AND** it SHALL NOT rewrite those identifiers onto the CQCOAL series

#### Scenario: Comparison scope is distinct
- **WHEN** a run requests `scope_id=cn_coal_bspi_cctda`
- **THEN** the selector SHALL return only the existing CCTDA BSPI weekly series
- **AND** that series’ source profile SHALL identify `research_role=comparison`

### Requirement: CQCOAL BSPI provider collects compiler weekly facts
The CQCOAL provider SHALL discover weekly reviews from the public 秦皇岛煤炭网 weekly-review catalog used by the site’s historical weekly-review page, fetch only discovered article records, and persist factual BSPI fields through the existing governance-first observation pipeline.

#### Scenario: Weekly review is parseable
- **WHEN** a discovered weekly-review record has an explicit report period, a unique plausible BSPI value in CNY/ton, and a catalog publication date
- **THEN** the provider SHALL emit one observation whose `observation_date` is the report-period end
- **AND** it SHALL store `period_start`, `period_end`, `publication_date` from the catalog/article record date field, `value`, `currency=CNY`, `unit=CNY/ton`, `data_kind=market_price`, `source_profile=cqcoal_bspi_weekly_port_price`, and the public article URL
- **AND** it SHALL NOT persist article body text
- **AND** it SHALL NOT require a CCTDA-style body timestamp such as `20XX-XX-XX HH:MM:SS`

#### Scenario: Title value is optional for compiler catalog titles
- **WHEN** a CQCOAL weekly-review body provides the explicit report period but no unique index value
- **THEN** a catalog title that also lacks a unique price SHALL remain a source-coverage gap
- **AND** the provider MAY recover a title value only when that title contains exactly one plausible BSPI value

#### Scenario: Discovery stays on the public catalog
- **WHEN** the provider enumerates source records
- **THEN** it SHALL use the public weekly-review listing contract of the compiler site and fetch article records only for listing ids discovered in that catalog
- **AND** it SHALL NOT sequentially scan article ids
- **AND** it SHALL NOT use the homepage latest-price snapshot as `observation_date` or as a substitute for the weekly-review period
- **AND** the configured transport SHALL use the site’s reachable HTTP origin unless a later governed HTTPS origin is configured
- **AND** it SHALL apply the configured `max_period_lag_days` rule to drop a period that is far older than its publication date

#### Scenario: Daily lookback keeps a late-published older period
- **WHEN** a scheduled publication-date lookback discovers a newly published weekly review whose report period ended before that window
- **THEN** the observation SHALL remain eligible for persistence after period and date governance
- **AND** the system SHALL NOT invent skipped Tuesdays or expected weeks without a discovered source record

#### Scenario: Compiler master governance keeps public-price fields
- **WHEN** the CQCOAL series is governed
- **THEN** master governance SHALL reuse the existing public-price required fields and date-observed calendar
- **AND** its quality flag SHALL identify compiler public web rather than association public web

#### Scenario: Compiler page becomes login-walled or empty
- **WHEN** the CQCOAL listing or article request fails after configured retries
- **THEN** the CQCOAL series SHALL be blocked
- **AND** it SHALL NOT write CCTDA reprint rows onto the CQCOAL series
- **AND** it SHALL NOT fabricate a value from the homepage snapshot

#### Scenario: Discovered compiler article lacks a unique value
- **WHEN** a discovered article record is returned but has no parseable period and unique value
- **THEN** the provider SHALL count it as a metric-not-reported coverage gap rather than invent an observation

### Requirement: CCTDA BSPI remains comparison-only
The existing CCTDA BSPI provider, series, history, and `association_public_price` governance SHALL continue as a reprint comparison. Comparison collection SHALL reuse the same observation executor and SHALL NOT merge, average, or silently replace compiler observations.

#### Scenario: Same job collects both series
- **WHEN** `special_commodity_domestic_spot_price_sync` runs its configured domestic price scopes
- **THEN** it SHALL include remapped `cn_coal_bspi` and comparison `cn_coal_bspi_cctda`
- **AND** it SHALL keep the existing job id, schedule, lookback, and common governance executor
- **AND** it SHALL NOT create a second BSPI sync path

#### Scenario: Overlapping periods disagree
- **WHEN** a run fetches a CQCOAL or CCTDA observation whose report-period end already has a stored value on the other series and the values differ
- **THEN** the run SHALL record `bspi_compiler_reprint_value_conflict`
- **AND** each series SHALL keep its own stored value
- **AND** the conflict SHALL NOT overwrite, average, or delete either row
- **AND** the conflict SHALL NOT by itself set the aggregated task status to warning or blocked

#### Scenario: Cross-series writes are forbidden
- **WHEN** either provider emits an observation
- **THEN** a CQCOAL row SHALL use only the CQCOAL series id and source profile
- **AND** a CCTDA row SHALL use only the CCTDA series id and source profile

### Requirement: Comparison diagnostics do not impersonate primary failure
Primary BSPI freshness SHALL be judged from the CQCOAL source profile. CCTDA reprint lag, listing failure, and parse failure SHALL remain visible as comparison diagnostics and SHALL NOT, by themselves, downgrade the aggregated domestic spot task when the compiler primary source succeeded. Other non-comparison sources in the same job SHALL still be able to set warning or blocked.

#### Scenario: Compiler primary is fresh and reprint lags
- **WHEN** the local latest CQCOAL observation age is within `freshness_warning_days` and the local latest CCTDA observation age exceeds that threshold
- **THEN** the run SHALL record `comparison_source_observation_stale` for the CCTDA series
- **AND** that comparison warning SHALL NOT by itself set the aggregated task status or `date_governance` to warning
- **AND** the diagnostic SHALL remain in the run `warnings` or `per_source` payload that the existing operator report already renders
- **AND** the report SHALL still disclose the reprint lag

#### Scenario: Comparison source fails while primary succeeds
- **WHEN** the CCTDA listing or article parse fails, or CCTDA candidates yield no parseable observations, and the CQCOAL primary source is not blocked and not primary-stale
- **THEN** the run SHALL record the CCTDA failure on the comparison `per_source` record
- **AND** that comparison outcome SHALL NOT by itself set the aggregated task status or `date_governance` to warning or blocked
- **AND** other non-comparison sources in the same job SHALL still determine warning or blocked status
- **AND** the diagnostic SHALL remain in the run `warnings`, `blockers`, or `per_source` payload that the existing operator report already renders
- **AND** the report SHALL still disclose the comparison failure

#### Scenario: Compiler primary is stale
- **WHEN** the local latest CQCOAL observation age exceeds `freshness_warning_days`
- **THEN** the run SHALL emit `source_observation_stale` for the CQCOAL series
- **AND** the aggregated domestic spot task SHALL enter warning because the research-primary series is stale

#### Scenario: Empty compiler window stays legal
- **WHEN** the CQCOAL provider reports no newly published weekly review inside the configured publication-date lookback, `expected_periods=0`, and `unresolved_dates=0`, and the stored primary series is still fresh
- **THEN** the window SHALL remain a legal empty window
- **AND** the system SHALL NOT invent a Tuesday or copy the CCTDA reprint into the primary series

#### Scenario: Scheduled primary series is empty
- **WHEN** a scheduled `special_commodity_domestic_spot_price_sync` run includes remapped `cn_coal_bspi` and the CQCOAL series has no stored observation
- **THEN** the run SHALL report `research_primary_series_empty`
- **AND** it SHALL NOT classify that state as a legal empty success

#### Scenario: Research role is read from the source profile
- **WHEN** freshness and aggregate status are evaluated
- **THEN** `research_role` SHALL be read from the source profile configuration
- **AND** commodity `dcf_role` SHALL NOT be used to decide primary versus comparison severity

### Requirement: Research consumers follow the compiler primary
Scope-based BSPI reads SHALL use the CQCOAL series. Company-profile special-commodity candidates for weekly BSPI SHALL prefer the CQCOAL commodity identity. CCTDA SHALL remain an explicit comparison or lower-priority reprint target.

#### Scenario: Cycle-anchor metadata moves to CQCOAL
- **WHEN** commodity master data is synchronized after this change
- **THEN** `CN.COAL.PORT_PRICE.BSPI.CQCOAL` SHALL carry `dcf_role=thermal_coal_port_price_cycle_anchor`
- **AND** `CN.COAL.PORT_PRICE.BSPI.CCTDA` SHALL NOT keep that cycle-anchor role
- **AND** that metadata change SHALL NOT by itself alter DCF inputs, because live DCF special-commodity context reads approved company exposure series ids

#### Scenario: Company-profile catalog prefers the compiler
- **WHEN** the thermal-coal revenue special-commodity targets are read
- **THEN** `CN.COAL.PORT_PRICE.BSPI.CQCOAL` SHALL be the preferred BSPI special-commodity target
- **AND** any remaining CCTDA target SHALL be a lower-priority comparison candidate
- **AND** both targets SHALL remain `candidate_only` until a later exposure-authorization change

### Requirement: CQCOAL BSPI production write follows existing rollout gates
The new compiler series SHALL pass the same short dry-run, full-history dry-run, production write, and idempotent rewrite gates used by other formal special-commodity series before it is treated as a completed research-primary rollout.

#### Scenario: Full-history dry-run establishes lifecycle start
- **WHEN** a full-history dry-run through `special_commodity_observation_backfill` for the CQCOAL series completes
- **THEN** the report SHALL state first and latest report-period ends, parseable observation count, metric-not-reported count, parse failures, unresolved dates, and numeric range
- **AND** `source_available_from` SHALL be set to the first continuously parseable report-period end proven by that run, replacing any earlier provisional listing-window bound
- **AND** configured listing pagination SHALL be sufficient to reach that start date
- **AND** a provisional `source_available_from` used only to satisfy the existing public-price master-field gate SHALL NOT authorize production write
- **AND** production write SHALL remain unauthorized until that evidence exists

#### Scenario: Production write is idempotent
- **WHEN** a production write is followed by a repeat write for the same CQCOAL range
- **THEN** the repeat run SHALL report no inserted or changed semantic observations
- **AND** CCTDA historical rows SHALL remain untouched
