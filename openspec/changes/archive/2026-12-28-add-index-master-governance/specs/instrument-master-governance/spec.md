## ADDED Requirements

### Requirement: Governance Dispatches A-Share Index Policy
The shared instrument master governance guard SHALL dispatch supported A-share index scope to a dedicated index governance policy.

#### Scenario: Current daily update includes indexes
- **WHEN** a guarded current daily update includes `instrument_type=index` for `SSE` or `SZSE`
- **THEN** the guard SHALL evaluate the configured A-share index governance policy
- **AND** it SHALL include index governance status in the structured governance result

#### Scenario: Index policy is disabled
- **WHEN** a guarded job includes indexes while index governance is disabled
- **THEN** the guard SHALL return an explicit disabled index-policy reason
- **AND** quote update behavior SHALL fall back to the existing configured index routes without lifecycle mutation

### Requirement: Governance Merges Stock And Index Results
The shared governance guard SHALL merge stock and index policy results without hiding per-policy degradation.

#### Scenario: Stock sync succeeds and index governance degrades
- **WHEN** A-share stock governance succeeds but index official source governance is degraded
- **THEN** the merged governance report SHALL retain stock success details
- **AND** it SHALL expose index degradation details separately

#### Scenario: Index governance skips terminated indexes
- **WHEN** index governance excludes indexes from the current update universe
- **THEN** the merged governance report SHALL include excluded counts and samples by lifecycle reason

