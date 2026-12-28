## ADDED Requirements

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
