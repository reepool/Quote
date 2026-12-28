## ADDED Requirements

### Requirement: A-share index governance records terminal quote boundaries
The instrument master governance layer SHALL persist terminal quote boundary evidence for A-share indexes when lifecycle sources or governed inference can identify the final quote date.

#### Scenario: Direct lifecycle evidence includes a final quote date
- **WHEN** A-share index governance receives official lifecycle evidence for a terminated or inactive index with a known final quote date
- **THEN** it SHALL persist `last_quote_date` in `index_lifecycle_evidence`
- **AND** it SHALL preserve lifecycle state, effective date, event type, source, confidence, and evidence diagnostics

#### Scenario: Official lifecycle evidence requires local quote inference
- **WHEN** official lifecycle evidence identifies a terminated index but does not include a final quote date
- **AND** local historical quotes can identify the latest quote on or before the lifecycle effective date
- **THEN** governance SHALL persist that date as `last_quote_date`
- **AND** it SHALL mark the evidence confidence and diagnostics as inferred rather than direct official evidence

#### Scenario: Terminal quote boundary cannot be established
- **WHEN** neither lifecycle evidence nor governed quote inference can establish a terminal quote boundary
- **THEN** governance SHALL NOT silently invent an authoritative `last_quote_date`
- **AND** it SHALL report the missing boundary as degraded lifecycle coverage

### Requirement: Historical repair uses index terminal quote boundaries
Historical gap repair SHALL use persisted A-share index terminal quote boundary evidence before treating post-terminal no-trade days as repairable gaps.

#### Scenario: Repair window starts after the terminal quote date
- **WHEN** historical repair evaluates an A-share index with governed lifecycle evidence containing `last_quote_date`
- **AND** the requested repair window starts after that date
- **THEN** the instrument SHALL be skipped before quote source requests are attempted
- **AND** the skip reason SHALL identify metadata-backed index lifecycle filtering

#### Scenario: Repair window overlaps the terminal quote date
- **WHEN** historical repair evaluates an A-share index with governed lifecycle evidence containing `last_quote_date`
- **AND** the requested repair window overlaps dates after that boundary
- **THEN** the repair window SHALL be clipped to end on `last_quote_date`
- **AND** missing days after `last_quote_date` SHALL NOT be counted as gaps

#### Scenario: Only effective lifecycle date is available
- **WHEN** historical repair evaluates an A-share index with lifecycle evidence that lacks `last_quote_date` but includes an effective lifecycle date
- **THEN** the repair window MAY be bounded by the effective lifecycle date
- **AND** the report SHALL distinguish this weaker boundary from an explicit terminal quote boundary

#### Scenario: Metadata is unavailable and fallback is used
- **WHEN** historical repair has no usable terminal lifecycle evidence for a delisted A-share index
- **AND** it applies a local quote freshness or short delisted-date fallback
- **THEN** the fallback SHALL be reported as degraded lifecycle handling
- **AND** the fallback SHALL NOT be presented as metadata-backed lifecycle evidence

### Requirement: Terminal quote boundary diagnostics are operator-visible
The system SHALL expose terminal quote boundary coverage and fallback usage in governance and gap repair reports.

#### Scenario: Gap repair report includes lifecycle skip reasons
- **WHEN** a gap repair run skips or clips A-share indexes using terminal quote boundary evidence
- **THEN** the lifecycle filtering summary SHALL include reason counts for metadata-backed terminal quote boundaries
- **AND** sample rows SHALL include enough instrument and reason detail for operator audit

#### Scenario: Fallback lifecycle handling remains in use
- **WHEN** a gap repair run uses local stale-no-quote or short delisted-date fallback handling for A-share indexes
- **THEN** the report SHALL include separate fallback reason counts
- **AND** the task status SHALL be able to surface degraded governance when fallback usage exceeds the configured threshold

#### Scenario: Explicit lifecycle override is requested
- **WHEN** an operator explicitly overrides lifecycle filtering for a bounded repair run
- **THEN** the system MAY bypass terminal quote boundary skips
- **AND** the report SHALL state that lifecycle filtering was overridden
