## ADDED Requirements

### Requirement: Manual A-share factor rebuild task
The scheduler SHALL expose a manual-only A-share adjustment-factor rebuild and validation task with dry-run, write, resume, checkpoint, exchange, instrument, date-range, source, chunk-size, and request-interval parameters.

#### Scenario: Operator performs dry run
- **WHEN** the task is executed without write mode
- **THEN** it SHALL plan the target universe and existing coverage without modifying factor datasets

#### Scenario: Operator performs checkpointed write
- **WHEN** the task is executed in write mode with resume enabled
- **THEN** it SHALL persist source observations and checkpoints after each bounded unit of work

### Requirement: Factor rebuild report exposes promotion evidence
The scheduler report SHALL include observation counts, canonical counts, coverage, source-internal conflicts, event conflicts, cumulative-anchor errors, adjusted-price errors, pending instruments, and promotion eligibility.

#### Scenario: Rebuild completes with unresolved conflicts
- **WHEN** material quality conflicts remain after processing
- **THEN** the task SHALL return `partial`
- **AND** the report SHALL state that the canonical series is not eligible for promotion

