## ADDED Requirements

### Requirement: Historical A-share repair uses bounded degraded terminal evidence
Historical repair-universe governance SHALL avoid silently excluding an inactive A-share stock with a missing `delisted_date` when a positive local last-quote date provides a bounded terminal evidence date.

#### Scenario: Inactive A-share stock has local quote history
- **WHEN** an SSE, SZSE, or BSE stock is inactive or delisted, has no `delisted_date`, and has a local last-quote date
- **THEN** historical backfill SHALL include the stock with its repair end clipped to the local last-quote date
- **AND** the lifecycle reason SHALL be `a_share_stock_delisted_last_quote_fallback`
- **AND** diagnostics SHALL mark the boundary as degraded fallback evidence

#### Scenario: Inactive A-share stock has no terminal evidence
- **WHEN** an inactive A-share stock has neither `delisted_date` nor local last-quote evidence
- **THEN** historical backfill SHALL exclude it with reason `inactive_without_lifecycle_boundary`
- **AND** the exclusion SHALL be visible in completeness diagnostics

#### Scenario: Fallback does not mutate authoritative master fields
- **WHEN** local last-quote evidence is used as a historical repair boundary
- **THEN** the system SHALL NOT write that date into `instruments.delisted_date`
- **AND** operator output SHALL distinguish it from an official lifecycle boundary
