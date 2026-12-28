## ADDED Requirements

### Requirement: Non-resolved development evidence can be reset safely
The system SHALL provide a dry-run-first manual operation that deletes selected non-resolved CNInfo corporate-action derived data while preserving raw observations and every event with governed resolved evidence.

#### Scenario: Reset preview
- **WHEN** an operator runs the reset in dry-run mode for SSE and SZSE
- **THEN** the system SHALL report affected events and row counts by evidence, analysis, review, resolved-term, document, state, announcement-audit, and scan-state dataset without deleting data

#### Scenario: Confirmed reset
- **WHEN** an operator runs write mode with explicit reset confirmation
- **THEN** the system SHALL delete non-resolved derived governance data in the requested scope and SHALL preserve raw observations, TDX tables, and resolved-event lineage

#### Scenario: Bounded reset encounters an unanchored event
- **WHEN** an event has no structured or fiscal-period date and the operator did not explicitly enable unanchored cleanup or select the event key
- **THEN** the system SHALL exclude that event from the reset scope

### Requirement: Legacy lexical candidates cannot enter semantic resolution
The system SHALL require current LLM title classification for every rebuilt non-resolved announcement candidate before document semantic extraction.

#### Scenario: Legacy candidate exists after deployment
- **WHEN** an evidence row has no current title-classification lineage
- **THEN** it SHALL NOT make the event eligible for semantic resolution and the event SHALL return to announcement discovery

### Requirement: Event applicability controls factor blocking
The system SHALL project explicit non-effective and A-share scope-mismatch outcomes into terminal, non-factor-blocking resolution states unless governed resolved evidence already exists.

#### Scenario: Distribution applies only to old or non-A shareholders
- **WHEN** structured evidence or consistent LLM applicability identifies an old-shareholder, legal-person-share, employee-share, B-share, H-share, preferred-share, or overseas-share-only distribution
- **THEN** the event SHALL be terminal `scope_mismatch` and SHALL NOT block the A-share factor path

#### Scenario: Distribution is explicitly not implemented
- **WHEN** structured evidence or consistent LLM applicability identifies a non-effective event
- **THEN** the event SHALL be terminal `non_effective` and SHALL NOT require an effective date

### Requirement: Semantic candidates must be implementation-grade
The system SHALL separate implementation-grade announcement evidence from contextual evidence and SHALL send only implementation-grade candidates to document semantic resolution.

#### Scenario: Implementation document is classified
- **WHEN** a relevant or possibly relevant title is classified as implementation, implementation completion, record-date notice, share-arrival notice, rights issue, share reform, or compensation-share distribution
- **THEN** the evidence SHALL be a semantic-resolution candidate

#### Scenario: Context document is classified
- **WHEN** a title is classified as a plan, board/shareholder resolution, periodic report, listing/prospectus, cancellation, or generic other document
- **THEN** it SHALL remain auditable context/rejected evidence and SHALL NOT enter semantic extraction by default

### Requirement: Pre-2002 official archive absence is terminal
The system SHALL treat a complete CNInfo scan with no implementation-grade candidate before `2002-01-01` as official archive unavailability without substituting another source.

#### Scenario: Historical archive has no evidence
- **WHEN** the best structured event anchor is before `2002-01-01` and all bounded CNInfo searches complete with zero implementation-grade candidates
- **THEN** the event SHALL become terminal `official_archive_unavailable`, SHALL pass CNInfo resolution, and SHALL retain no inferred effective date

#### Scenario: Modern archive has no evidence
- **WHEN** the best structured event anchor is on or after `2002-01-01` and a complete scan finds no implementation-grade candidate
- **THEN** the event SHALL remain `evidence_unavailable` for further investigation

### Requirement: Announcement scans are auditable per event and window
The system SHALL persist independent common announcement scan-state identity for each corporate-action source event and bounded search window.

#### Scenario: One instrument has multiple unresolved events
- **WHEN** multiple events or windows for the same instrument are scanned
- **THEN** their scan states and announcement-audit contexts SHALL not overwrite one another and each SHALL retain event key, window dates, search basis, counts, status, and stop reason

### Requirement: CNInfo and TDX remain source-isolated
The system SHALL not populate CNInfo evidence or resolved CNInfo dates from TDX during reset or archive-unavailable handling.

#### Scenario: Pre-2002 CNInfo evidence is unavailable but TDX has an event
- **WHEN** CNInfo archive search is complete and empty while TDX contains a matching XDXR event
- **THEN** the CNInfo event SHALL remain archive-unavailable without copying the TDX date or terms
