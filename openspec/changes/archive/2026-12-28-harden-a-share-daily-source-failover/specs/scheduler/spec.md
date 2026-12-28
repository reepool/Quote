## MODIFIED Requirements

### Requirement: Daily update reports unresolved coverage samples

The daily quote update report SHALL expose bounded integrity counters and representative samples when required coverage is unresolved.

#### Scenario: Warning run includes unresolved instrument samples

- **WHEN** a daily update finishes with `empty_unresolved` greater than zero
- **THEN** the structured report SHALL include `integrity_stats.samples`
- **AND** the Telegram daily update message SHALL include the unresolved count and sample instrument ids
- **AND** nested sample dictionaries SHALL NOT be dumped into the exchange statistics table
