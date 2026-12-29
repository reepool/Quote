# equity-trading-calendar-status Specification

## Purpose
TBD - created by archiving change define-equity-trading-calendar-status. Update Purpose after archive.
## Requirements
### Requirement: Equity exchange dates resolve to three calendar states

For SSE, SZSE, BSE and HKEX equity stock and index daily quotes, Quote SHALL resolve calendar status by exchange and exchange-local trading date as `open`, `closed` or `unknown`. Half-day sessions SHALL be `open`; status SHALL be independent of instrument suspension, source response and settlement arrangements. The status SHALL retain an explainable reason and available evidence provenance. Unverified weekdays or weekends SHALL NOT be promoted to confirmed status.

#### Scenario: Two exchanges differ on the same date
- **WHEN** trusted evidence confirms SSE open and HKEX closed on the same local date
- **THEN** Quote SHALL resolve `open` for SSE and `closed` for HKEX independently.

#### Scenario: Half-day equity session has no afternoon trading or settlement
- **WHEN** verified exchange evidence says the securities market trades for half a day
- **THEN** Quote SHALL resolve `open` and retain the known half-day session type regardless of settlement status.
- **AND** the calendar change SHALL NOT alter the scheduler's existing end-of-day collection timing.

#### Scenario: Calendar evidence is missing, unavailable or conflicting
- **WHEN** the date has no reliable evidence, a required lookup fails without reliable fallback, or equally applicable evidence conflicts without a verified precedence decision
- **THEN** Quote SHALL resolve `unknown` with a distinguishing reason, not `closed` or `open`.

#### Scenario: Stored calendar row lacks qualifying evidence
- **WHEN** a legacy row or a fallback answer has no provable exchange/date coverage, or relies only on general weekdays or public holidays
- **THEN** its presence or Boolean value alone SHALL NOT qualify the date as `open` or `closed`; absent other qualifying evidence the result SHALL be `unknown`.

### Requirement: Calendar refresh records verified date evidence without inventing coverage

Quote SHALL upsert supported explicit date evidence using the existing calendar owner, preserving source and known session type. Absence from an open-day-only source SHALL represent closure only inside a verified complete interval whose source contract defines the complement as non-trading. Partial, failed or stale refreshes SHALL NOT erase verified existing evidence or silently replace unresolved conflicts. A refresh that changes a date SHALL be visible to the next affected status and coverage decision.

#### Scenario: Explicit closure or half-day is published
- **WHEN** the authoritative securities calendar confirms a holiday or a half-day session
- **THEN** Quote SHALL store the explicit closed or open-with-half-day record with provenance.

#### Scenario: The open-day list is complete for a declared range
- **WHEN** a source contract defines a complete, validated open-day list for a specific exchange and interval, and omitted dates are documented as closed
- **THEN** Quote SHALL persist the verified date states for that interval without extrapolating to uncovered dates.

#### Scenario: Source returns sparse or truncated rows
- **WHEN** a refresh returns an empty or incomplete list or the source cannot prove completeness
- **THEN** Quote SHALL retain verified existing date evidence and SHALL NOT fabricate closed days from omission, including historical weekend gaps.

#### Scenario: A date previously unknown receives verified evidence
- **WHEN** a date cached as unknown obtains valid open or closed evidence through refresh
- **THEN** the next decision SHALL use the refreshed state for that exchange and date.

#### Scenario: Preferred calendar source only covers part of the required dates
- **WHEN** the preferred source confirms some required dates and other required dates remain unresolved
- **THEN** the refresh SHALL keep the confirmed dates and consider eligible fallback evidence for the unresolved dates within existing provider limits; a nonempty response alone SHALL NOT mark the requested scope covered.

#### Scenario: An unresolved conflict survives another run
- **WHEN** two applicable sources conflict without a verified precedence decision and ingestion is later retried, including after a process restart
- **THEN** the date SHALL remain `unknown` until the conflict is resolved; a previously stored Boolean value alone SHALL NOT re-admit it.

#### Scenario: Exchange evidence corrects a previously confirmed date
- **WHEN** a verified exchange correction changes an existing open date to closed, or changes the verified session type
- **THEN** the next affected decision SHALL reflect the correction, and later lower-quality or undated fallback evidence SHALL NOT revert it.

### Requirement: Equity quote ingestion admits only confirmed open dates

Quote SHALL gate newly fetched daily bars by the three-state calendar in scheduled collection, manual/history-range acquisition, gap repair and source fallback, at or before the existing acquisition write boundary. Only well-formed dates within the requested scope and resolved `open` are eligible for the existing quality and upsert rules. Quote SHALL NOT insert, update, or emit quote-change records for rejected bars, synthesize a substitute bar or delete already-stored bars solely as a side effect of this validation.

#### Scenario: A provider returns a mixed trading-date range
- **WHEN** a primary or backup returns valid open dates alongside closed, unknown or invalid dates
- **THEN** only confirmed open dates within the request scope SHALL proceed, without blocking the eligible rows because other dates were rejected.

#### Scenario: Rejected rows do not satisfy expected coverage
- **WHEN** the source returns bars but no admitted bar covers a required confirmed open target date
- **THEN** Quote SHALL preserve existing eligible fallback and missing-coverage semantics, not count the response as target coverage.

#### Scenario: Stored rows or another fetch entry point are involved
- **WHEN** a historical download or gap-fill path receives a closed or unknown date that already has a stored row
- **THEN** the incoming row SHALL NOT overwrite the stored row, and the filter SHALL NOT delete it or emit a quote change.

### Requirement: Equity daily job results distinguish closure from calendar blockers

Quote SHALL distinguish confirmed calendar skips, unresolved date states and provider/data issues on confirmed open dates. Required dates SHALL be derived from the task's business target or repair scope before filtering by known open dates; dates included only to widen provider requests SHALL NOT become required. If a required date remains unknown, the affected market SHALL NOT be reported as fully successful or advance applicable existing successful-through coverage across that date. Verified dates can continue independently and existing scoped retry paths SHALL re-evaluate the calendar after verified evidence is available.

#### Scenario: An unknown date is inside the required scope
- **WHEN** a required date is unknown and another date in the same task is confirmed open with a valid bar
- **THEN** the valid bar can proceed, but filtering the worklist to open dates SHALL NOT remove the blocker or imply successful coverage across the unknown date.

#### Scenario: Unknown date occurs only in the expanded fetch window
- **WHEN** the source returns an unknown-date bar only because the transport request includes additional overlap days, and all required dates are satisfied
- **THEN** the extra bar SHALL be rejected, but that extra date alone SHALL NOT block task success or the existing coverage watermark.

#### Scenario: Scheduler calendar precheck is disabled
- **WHEN** an in-scope task disables the optional scheduler calendar precheck and reaches daily ingestion
- **THEN** the same required-date assessment and per-bar calendar write guard SHALL still apply.

#### Scenario: A market target is explicitly closed
- **WHEN** a scheduled target is verified closed
- **THEN** the task SHALL record a normal calendar skip rather than a data failure.

#### Scenario: A market target is unresolved
- **WHEN** an expected target remains `unknown` after eligible calendar lookup and fallback
- **THEN** the task SHALL report a calendar blocker with exchange, date and reason, and SHALL NOT silently treat it as a holiday or successful update.

#### Scenario: Retry follows an authoritative calendar correction
- **WHEN** a previously unknown required date is resolved and retried by an existing scoped task
- **THEN** the task SHALL apply the resolved state and SHALL NOT duplicate existing valid rows under ordinary idempotent writes.
