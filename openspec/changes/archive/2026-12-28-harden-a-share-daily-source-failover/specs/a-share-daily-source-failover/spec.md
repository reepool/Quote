# a-share-daily-source-failover Specification

## Purpose

Defines source-level HTTP 403/429 circuit breaking, half-open probing of skipped official daily sources, and bounded integrity failure samples for A-share daily quote updates.

## ADDED Requirements

### Requirement: Official index sources trip a transport-error circuit breaker on HTTP 403/429

The daily source factory SHALL open a process-local circuit breaker for an index source after consecutive HTTP 403 or 429 failures for the same exchange, instrument type, source, and expected trading day. While the breaker is open, later instruments SHALL skip that source and continue the configured fallback chain without sleeping.

#### Scenario: Consecutive CSIndex 403 responses open the breaker

- **WHEN** SSE index daily requests receive HTTP 403 or 429 from `csindex` at least `transport_error_circuit_breaker_threshold` times without a later coverage success from that source
- **THEN** the factory SHALL skip `csindex` for subsequent SSE index requests in the same process and expected trading day
- **AND** those requests SHALL continue to BaoStock/AkShare without waiting for a cooldown sleep

#### Scenario: Coverage success clears the transport-error breaker

- **WHEN** a previously failing index source later returns rows that cover the expected trading day
- **THEN** the factory SHALL clear that source's transport-error count and close its breaker

#### Scenario: Empty or stale results are not transport-error evidence

- **WHEN** an index source returns empty rows or T-1 coverage without HTTP 403/429
- **THEN** the factory SHALL NOT increment the transport-error breaker
- **AND** stale coverage SHALL continue to use the existing stale-source breaker

### Requirement: Open breakers probe the skipped source on a skip-count interval

The daily source factory SHALL allow a half-open probe of a skipped source after every configured number of skipped instruments. A successful probe that covers the expected trading day SHALL close the breaker. `probe_every=0` SHALL keep the current skip-until-process-end behavior.

#### Scenario: Stale CNIndex breaker later recovers via probe

- **WHEN** the SZSE index stale breaker is open for `cnindex` and `stale_source_circuit_breaker_probe_every` skipped instruments have elapsed
- **THEN** the next instrument SHALL try `cnindex` once
- **AND** if that response covers the expected trading day, subsequent SZSE index requests SHALL use `cnindex` again as primary

#### Scenario: Probe still stale keeps the breaker open

- **WHEN** a half-open probe of `cnindex` still returns only an earlier trading day
- **THEN** the breaker SHALL remain open
- **AND** fallback sources SHALL still be attempted for that instrument

#### Scenario: Transport-error probe still 403 keeps the breaker open

- **WHEN** a half-open probe of `csindex` still raises HTTP 403
- **THEN** the breaker SHALL remain open
- **AND** the instrument SHALL continue to fallback sources without sleeping

### Requirement: Unresolved daily failures record bounded integrity samples

The A-share daily update SHALL record bounded `integrity_stats.samples` for `empty_unresolved` instruments, including instrument identity and any skipped official sources.

#### Scenario: Four unresolved indexes produce samples

- **WHEN** a daily update classifies tradable instruments as `empty_unresolved`
- **THEN** `integrity_stats.samples` SHALL contain representative entries with `instrument_id`, `exchange`, and `category=empty_unresolved`
- **AND** the sample list SHALL be bounded by the configured sample limit

#### Scenario: Telegram report shows unresolved codes

- **WHEN** `empty_unresolved` is greater than zero
- **THEN** the daily update Telegram report SHALL include the unresolved count and representative sample instrument ids
