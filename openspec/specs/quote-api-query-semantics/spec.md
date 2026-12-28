# quote-api-query-semantics

## Purpose
This capability defines quote query identity, adjustment and volume semantics, units, missing-value quality, filters, latest EOD timing and change-watermark reads.
## Requirements
### Requirement: Latest Quotes Return Newest Stored Bar
The Quotes API SHALL return the newest available daily quote row for each requested instrument in `/api/v1/quotes/latest`.

#### Scenario: Descending database rows
- **WHEN** the stored rows for a requested instrument include multiple dates in the latest query window
- **THEN** the API response SHALL contain the row with the maximum `time` value for that instrument
- **AND** it SHALL NOT return an older row because of DataFrame row position

#### Scenario: Standard exchange suffix input
- **WHEN** a caller requests `/api/v1/quotes/latest` with an instrument id using a standard exchange suffix such as `000001.SZSE` or `600000.SSE`
- **THEN** the query SHALL use the normalized database instrument id such as `000001.SZ` or `600000.SH`
- **AND** the response SHALL identify the instrument consistently with the queried database instrument

### Requirement: Daily Symbol Queries Resolve To One Instrument
The Quotes API SHALL resolve a bare `symbol` query for `/api/v1/quotes/daily` to a single instrument before reading quote rows.

#### Scenario: Stock and index share the same symbol
- **WHEN** a caller requests `/api/v1/quotes/daily?symbol=000001` and the instrument catalog contains both `000001.SZ` stock and `000001.SH` index instruments
- **THEN** the API SHALL return quote rows only for the resolved stock instrument `000001.SZ`
- **AND** every row in `data` SHALL have the same `instrument_id` as the response-level instrument id

#### Scenario: Caller requests exact index instrument
- **WHEN** a caller requests `/api/v1/quotes/daily?instrument_id=000001.SH`
- **THEN** the API SHALL return quote rows for `000001.SH`
- **AND** the symbol-resolution preference for stock instruments SHALL NOT override the explicit instrument id

### Requirement: Quote Query Documentation Describes Ambiguity Handling
The user-facing API documentation SHALL describe deterministic quote query behavior for latest quotes and ambiguous bare symbols.

#### Scenario: Documentation distinguishes symbol and instrument id
- **WHEN** a maintainer reads the Quotes API documentation
- **THEN** the documentation SHALL explain that `symbol` resolves to one preferred instrument
- **AND** it SHALL instruct callers to use `instrument_id` when they need an exact stock, index, ETF, or other instrument

### Requirement: Quote Changes Are Queryable Without Changing Daily Quote Defaults
The Quotes API SHALL expose read-only change-watermark queries for quote rows while preserving the existing default behavior of `/api/v1/quotes/daily`.

#### Scenario: Existing daily quote query remains unchanged
- **WHEN** a caller requests `/api/v1/quotes/daily` without change-watermark parameters
- **THEN** the API SHALL return the same data contract as before this change
- **AND** it SHALL NOT require callers to provide a watermark

#### Scenario: Caller lists changed quote keys
- **WHEN** a caller requests quote changes after a prior watermark
- **THEN** the API SHALL return changed quote business keys and change metadata
- **AND** the caller SHALL be able to re-fetch the full rows through existing quote endpoints

### Requirement: Adjustment Factor Changes Are Exposed Separately From Raw Quotes
The Quotes API SHALL distinguish raw daily quote changes from adjustment-factor changes that can invalidate adjusted quote results.

#### Scenario: Raw quote unchanged but factor changed
- **WHEN** a factor sync changes an instrument's adjustment factor and no raw OHLCV row changes
- **THEN** the quote change surface SHALL expose an adjustment-factor change
- **AND** it SHALL NOT mislabel the raw quote row itself as changed

### Requirement: Change Pagination Is Stable
The Quotes API SHALL provide stable pagination for quote and factor change lists.

#### Scenario: Paginated quote changes
- **WHEN** more quote changes exist than the requested page limit
- **THEN** the response SHALL return changes in ascending watermark order
- **AND** it SHALL include a next watermark or `has_more` indicator for continuation

### Requirement: Latest Quote Watermark Is Queryable
The Quotes API SHALL expose the latest quote or adjustment-factor watermark without requiring callers to fetch a change page.

#### Scenario: Caller checks latest quote watermark
- **WHEN** a caller requests the latest quote-domain watermark
- **THEN** the API SHALL return the latest quote change sequence
- **AND** it SHALL include enough domain metadata for the caller to persist the checkpoint safely

### Requirement: Adjusted Quote Price Fields Share One Basis
The daily Quotes API SHALL apply the same actual adjustment multiplier to OHLC, `pre_close`, and `change`, SHALL preserve source reference values as `raw_pre_close` and `raw_change`, and SHALL disclose the actual price basis. Source `pre_close` SHALL retain its ex-date reference-price meaning rather than being replaced with a prior raw close.

#### Scenario: Backward adjusted price has an aligned reference
- **WHEN** a raw bar has close 1453, pre_close 1452, change 1 and the backward multiplier is 7.671096
- **THEN** the returned close, pre_close and change SHALL equal their respective raw values multiplied by that multiplier within the declared rounding precision
- **AND** raw_pre_close and raw_change SHALL remain 1452 and 1
- **AND** the source percentage return SHALL remain unchanged

#### Scenario: Return arithmetic is consistent within declared precision
- **WHEN** the raw reference price is positive and the fixture has close=1453, pre_close=1452 and pct_change=0.0689 percent
- **THEN** abs(close/pre_close-1-pct_change_ratio) after hfq adjustment SHALL be less than 1e-6
- **AND** general inputs SHALL be checked against a rounding budget derived from source-return precision and adjusted-price precision rather than an unconditional exact-equality promise

#### Scenario: Unadjusted or ineligible instrument is queried
- **WHEN** adjustment is none or the existing instrument contract does not apply stock adjustment
- **THEN** price values SHALL remain raw, the actual basis SHALL be none, and the factor SHALL be 1

#### Scenario: The adjustment value is misspelled
- **WHEN** daily quotes receives an adjust value outside qfq, hfq, none and the existing forward/backward aliases after existing normalization
- **THEN** it SHALL return structured 422 with error_code=invalid_query_parameter and field=adjust
- **AND** it SHALL NOT silently fall through to an unadjusted-success response

### Requirement: Quote Volumes Distinguish Actual Trading From Adjustment
Daily and latest Quotes API responses SHALL expose `volume_raw` as actual traded shares, `volume_adj` as the volume corresponding to the declared adjustment, and deprecated `volume` as an alias of `volume_raw`. Amount SHALL remain actual transaction currency amount and SHALL carry the instrument currency unit.

#### Scenario: The same bar is requested with different adjustments
- **WHEN** the caller requests none, qfq and hfq for one bar
- **THEN** volume_raw, volume and amount SHALL be identical across requests
- **AND** volume_adj SHALL follow the actual inverse price multiplier with declared integer rounding
- **AND** quote volume statistics SHALL aggregate actual shares

#### Scenario: Actual volume yields an actual traded average price
- **WHEN** the fixture has raw volume=4284700, amount=6199528448, raw low=1436 and raw high=1457.72
- **THEN** amount/volume_raw SHALL be approximately 1446.90 and lie in that raw price range under none, qfq and hfq

#### Scenario: Caller uses a non-JSON response format
- **WHEN** daily quotes are serialized through a supported CSV or other response branch
- **THEN** the original-versus-adjusted price and volume semantics SHALL match the JSON contract

### Requirement: Forward Adjustment Uses A Disclosed Query Window Anchor
The daily API SHALL retain the qfq default and existing query-window-last-bar anchor within each continuity context, SHALL explain this anchor in OpenAPI and the current API documentation, and SHALL NOT label a legal single-bar factor of 1 as an unsupported adjustment.

#### Scenario: Single date and wide interval differ
- **WHEN** a single historical bar and a wider interval spanning an ex-date are queried with qfq
- **THEN** the single-bar factor SHALL be allowed to equal 1
- **AND** the wider interval SHALL use its last-bar anchor and correctly adjust pre-event prices
- **AND** the documentation SHALL warn that prices from different end dates do not share a guaranteed anchor

#### Scenario: One complete interval is paginated
- **WHEN** a caller changes limit or offset without changing the full requested interval or filters
- **THEN** qfq SHALL be calculated before pagination and the same row SHALL retain the same factor across pages

### Requirement: Existing Factor Evidence And Technical Traceability Are Preserved
Quote projection changes SHALL preserve the existing factor_metadata dataset, series version, activation, coverage and fallback evidence, and SHALL NOT turn an existing factor availability error into a successful adjusted response. Technical calculation provenance SHALL preserve calc_version, parameter_hash and quote_summary unless the underlying algorithm actually changes.

#### Scenario: Canonical factor availability is invalid
- **WHEN** the existing factor bundle reports an availability error that produces HTTP 409
- **THEN** the public projection SHALL preserve that failure and SHALL NOT return raw prices labelled forward or backward
- **AND** explicitly complete no-event coverage and legal query anchors with factor=1 SHALL remain valid outcomes

### Requirement: Quote Percentage Units And Return Definitions Are Explicit
Daily and latest quotes SHALL retain legacy percentage-valued `pct_change` as a deprecated compatibility alias, SHALL expose unit-bearing `pct_change_pct=pct_change` and decimal `pct_change_ratio=pct_change/100`, and SHALL provide machine-readable units and the source-reference return basis. Object envelopes SHALL carry units at their top level, while latest SHALL preserve its list shape and carry units per item.

#### Scenario: A negative percentage is normalized
- **WHEN** a bar's source pct_change is -0.5513 percent
- **THEN** pct_change and pct_change_pct SHALL both remain -0.5513 and pct_change_ratio SHALL equal -0.005513 within serialization precision
- **AND** units SHALL identify percent and ratio separately
- **AND** actual OpenAPI SHALL mark pct_change deprecated and identify its replacements

### Requirement: Unavailable Turnover Is Not A Valid Zero
The TDX and Tencent source adapters SHALL represent unavailable turnover as null. API reads SHALL normalize only known TDX/Tencent placeholder zeros to null, apply the same missingness policy to newly collected null values, disclose per-field missing reasons, and cap a valid numeric response quality score at 0.9 when turnover is known missing. An unavailable quality score SHALL be represented conservatively as zero with a missing-score reason rather than invented as full quality. Missing optional turnover SHALL NOT by itself reclassify a valid OHLCV bar as suspended or incomplete.

#### Scenario: Historical TDX placeholder is read
- **WHEN** a stored pytdx or tencent bar contains the known unavailable-turnover zero placeholder
- **THEN** turnover SHALL be null, missing_fields SHALL include turnover and missing_reason SHALL explain source unavailability
- **AND** response quality_score SHALL be no greater than 0.9 and SHALL NOT exceed its previously stored score
- **AND** the read SHALL NOT rewrite the stored row

#### Scenario: Newly collected unavailable turnover is already null
- **WHEN** a new pytdx bar has turnover=null and otherwise valid OHLCV with quality_score=1
- **THEN** both daily and latest SHALL report the same turnover missing reason and quality_score no greater than 0.9
- **AND** they SHALL NOT regress to full quality merely because the legacy zero normalization was unnecessary

#### Scenario: Another provider supplies a valid zero
- **WHEN** another provider supplies a legitimate zero-turnover observation
- **THEN** the API SHALL preserve zero and SHALL NOT infer missingness solely from that value

### Requirement: Declared Quote Filters Execute Before Paging And Statistics
Daily queries SHALL execute `include_suspended` and `min_quality_score` in addition to existing filters, using the publicly normalized quality score. All filters SHALL be combined by intersection before pagination and response statistics. include_quality SHALL control presentation rather than whether filter inputs are loaded; inability to evaluate a required filter from actual source data SHALL produce a structured data-unavailable error rather than unfiltered success.

#### Scenario: Suspended and low-quality rows exist
- **WHEN** a fixture contains 20 normal bars and 21 suspended low-quality bars
- **THEN** include_suspended=false SHALL exclude the 21 suspended bars
- **AND** include_suspended=true alone SHALL retain all 41
- **AND** include_suspended=true with min_quality_score=0.9 SHALL exclude rows below that threshold

#### Scenario: Explicit filters conflict
- **WHEN** include_suspended=false and tradestatus=0 are supplied together
- **THEN** the result SHALL be their empty intersection and SHALL NOT silently relax either filter

#### Scenario: Quality presentation is disabled while a quality threshold is active
- **WHEN** min_quality_score=0.95 is supplied with include_quality=false and a known missing-turnover bar has normalized score=0.9
- **THEN** the bar SHALL be excluded exactly as with include_quality=true
- **AND** hiding quality fields SHALL NOT bypass filtering, invent full-quality values, or discard the internally required input columns

### Requirement: Latest Daily Quotes Disclose EOD Timing And Identity
Latest quotes SHALL disclose `quote_type=eod`, `is_intraday=false`, the timezone-aware bar-date label `as_of`, response assembly `computed_at`, persisted record timestamps when available, and `staleness_trading_days`. The endpoint description SHALL begin by identifying the response as the latest stored daily close rather than a live quote. Symbol SHALL resolve from authoritative instrument metadata when absent in the bar. Existing batch_id SHALL remain available; batch_id_kind SHALL identify a proven progress_session or source_batch, be unknown when origin is unproven, and be null when batch_id is absent. A progress identity SHALL NOT be described as a quote timestamp or unique ingestion run.

#### Scenario: A prior close is returned during a trading session
- **WHEN** the last stored bar is the prior completed session and the current session has not completed
- **THEN** the response SHALL identify that bar's date, EOD status and non-intraday nature
- **AND** completed-session staleness SHALL be zero, increasing to one if the current session completes without a new bar

#### Scenario: Calendar coverage is unavailable
- **WHEN** authoritative trading-session coverage or cutoff evidence is missing
- **THEN** staleness_trading_days SHALL be null with an explanatory reason rather than a guessed calendar-day count

#### Scenario: A provider supplied its own batch identity
- **WHEN** a bar retains a provider-supplied batch_id rather than a DataManager progress identity
- **THEN** its original batch_id SHALL remain unchanged and SHALL NOT be relabelled progress_session merely because another stock used that mechanism
- **AND** origin without sufficient evidence SHALL be marked unknown

#### Scenario: Instrument currency and units are explicit
- **WHEN** a daily or latest quote is returned
- **THEN** currency SHALL be the actual instrument currency, with units identifying amount in that currency, prices in currency/share, volumes in share, turnover and percentage returns in percent, factor and ratio return in ratio, and quality in score_0_1
- **AND** deprecated legacy fields SHALL retain correct unit entries alongside new fields

#### Scenario: Suspended-only selection is explicit
- **WHEN** the caller requests tradestatus=0 and include_suspended=true
- **THEN** suspended rows satisfying other filters SHALL be returned
- **AND** documentation SHALL state that the include_suspended=false default otherwise excludes them

### Requirement: Daily Quote 200 Response Schema Is Published
The `/api/v1/quotes/daily` endpoint SHALL publish a non-empty JSON schema for its `200` response in the generated OpenAPI document, describing every field returned in each quote row.

#### Scenario: OpenAPI exposes daily quote row fields
- **WHEN** a caller reads `/openapi.json`
- **THEN** the `200` response schema for `/api/v1/quotes/daily` SHALL NOT be an empty object `{}`
- **AND** it SHALL enumerate the row fields (`time`, `instrument_id`, `open`, `high`, `low`, `close`, `volume`, `amount`, `turnover`, `pre_close`, `change`, `pct_change`, `tradestatus`, `factor`, `adjustment_type`, `source`, `batch_id`) with their types

#### Scenario: Published schema matches actual JSON response
- **WHEN** a caller requests `/api/v1/quotes/daily` with `return_format=json`
- **THEN** every key present in a returned quote row SHALL be declared in the published `200` schema

### Requirement: Daily Quote Field Semantics Are Documented
The Quotes API documentation SHALL define the semantics of the adjustment factor, suspended rows, `pre_close`, units, timezone, and `adjust` values so callers do not have to probe them.

#### Scenario: Adjustment factor formula is stated
- **WHEN** a maintainer reads the daily quote documentation
- **THEN** it SHALL state that backward-adjusted price equals `raw_price × cumulative_factor(t)` and forward-adjusted price equals `raw_price × cumulative_factor(t) / cumulative_factor(latest)`
- **AND** it SHALL define the meaning of `adjust=none`, `adjust=hfq`, and `adjust=qfq`

#### Scenario: Suspended row and pre_close semantics are stated
- **WHEN** a maintainer reads the daily quote documentation
- **THEN** it SHALL define `tradestatus` values (1 = normal, 0 = suspended) and how suspended days are represented
- **AND** it SHALL state whether `pre_close` on an ex-right day is the ex-adjusted reference price, and report the proportion of rows with missing `pre_close`

#### Scenario: Units and timezone are stated
- **WHEN** a maintainer reads the daily quote documentation
- **THEN** it SHALL state the unit of `volume` and `amount`, the currency, and that time fields use the Asia/Shanghai timezone

### Requirement: Daily Quotes Support Deterministic Pagination
The `/api/v1/quotes/daily` endpoint SHALL apply `limit` and `offset` deterministically without changing behavior when `limit` is omitted.

#### Scenario: Limit and offset bound the result
- **WHEN** a caller requests `/api/v1/quotes/daily` with `limit=100&offset=200`
- **THEN** the API SHALL return at most 100 rows starting after the first 200 rows in a stable `(instrument_id, time)` order

#### Scenario: Omitted limit preserves existing behavior
- **WHEN** a caller requests `/api/v1/quotes/daily` without a `limit`
- **THEN** the API SHALL return the full filtered result exactly as before this change

#### Scenario: Date range bounds are documented
- **WHEN** a maintainer reads the documentation
- **THEN** it SHALL state that `start_date` and `end_date` are inclusive on both ends and describe CSV content-type, encoding, and decimal precision

### Requirement: Daily Quotes Can Optionally Include Delisted Instruments
The `/api/v1/quotes/daily` endpoint SHALL accept an optional `include_delisted` parameter that defaults to `false` and preserves current behavior when omitted.

#### Scenario: Delisted history retrievable when opted in
- **WHEN** a caller requests `/api/v1/quotes/daily?instrument_id=<delisted_id>&include_delisted=true` for a delisted instrument that has stored history
- **THEN** the API SHALL return the instrument's pre-delisting daily rows and SHALL NOT exclude it because its status is delisted

#### Scenario: Default behavior unchanged
- **WHEN** a caller requests `/api/v1/quotes/daily` without `include_delisted`
- **THEN** the result SHALL be identical to the behavior before this change

#### Scenario: Instruments listing exposes delisted filters
- **WHEN** a caller requests `/api/v1/instruments` with `delisted_after` and/or `delisted_before`
- **THEN** the API SHALL filter instruments by their `delisted_date` accordingly

### Requirement: Batch Id And Update Timestamp Semantics Are Documented
The Quotes API documentation SHALL define what `batch_id` and `updated_at` on quote rows mean for consumers building local snapshots.

#### Scenario: batch_id scope is stated
- **WHEN** a maintainer reads the documentation
- **THEN** it SHALL state that `batch_id` identifies the write batch that produced a row and clarify its consistency scope within and across requests
