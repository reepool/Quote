## ADDED Requirements

### Requirement: Corporate-action announcement scans are governed
Corporate-action business workflows SHALL persist source-neutral scan diagnostics for announcement queries executed in write mode and SHALL rely on the common storage policy for conservative cursor commits.

#### Scenario: Complete write-mode scan
- **WHEN** a corporate-action write workflow completes an official-announcement query successfully
- **THEN** it SHALL idempotently store the purpose, source, deterministic scope, status, completeness, counts, route attempts, and observed cursor diagnostics in `announcement_scan_state`

#### Scenario: Incomplete or failed scan
- **WHEN** a corporate-action announcement query is partial, failed, indeterminate, or bounded before completion
- **THEN** its diagnostics SHALL be retained without advancing a previously committed provider cursor

#### Scenario: Dry-run scan
- **WHEN** a corporate-action workflow is explicitly executed in dry-run mode
- **THEN** it SHALL NOT write generic announcement scan state or audit rows

### Requirement: Selected corporate-action announcements are audited
Corporate-action workflows SHALL idempotently persist each official announcement selected as business evidence in the source-neutral purpose audit store.

#### Scenario: Special-action candidate is selected
- **WHEN** the special-action discovery selector accepts an announcement for an unresolved corporate-action event
- **THEN** the audit row SHALL retain the purpose, source-qualified announcement identity, linked instrument, selection reasons, normalized metadata, raw provider payload, and ingestion run id

#### Scenario: Announcement is not selected
- **WHEN** an announcement is observed but no corporate-action business rule accepts it
- **THEN** it SHALL be represented in scan diagnostics but SHALL NOT require a purpose audit row

### Requirement: Generic audit does not duplicate corporate-action facts
The generic announcement audit SHALL remain metadata lineage and SHALL NOT replace or duplicate corporate-action domain persistence.

#### Scenario: Candidate document is processed
- **WHEN** an audited corporate-action announcement is downloaded, parsed, analyzed, reviewed, or promoted
- **THEN** PDF artifacts, page text, LLM output, review decisions, and derived economic terms SHALL continue to be stored only through the existing corporate-action domain workflow

### Requirement: Governance failures are observable
Corporate-action workflows SHALL surface generic announcement persistence failures and SHALL NOT report full write success when required audit or scan-state persistence fails.

#### Scenario: Audit persistence fails
- **WHEN** business evidence is saved but required generic audit persistence raises an error
- **THEN** the task result SHALL be partial or failed with a diagnostic identifying the announcement governance write failure
