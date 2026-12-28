## ADDED Requirements

### Requirement: Scheduler Uses A Single Production Database Backup Entry Point
The scheduler SHALL use `database_backup` as the only production scheduled database backup entry point.

#### Scenario: Weekly database backup is scheduled
- **WHEN** scheduler configuration enables `database_backup`
- **THEN** the scheduler SHALL register that job as the weekly production database backup task
- **AND** the job SHALL run the unified database backup workflow

#### Scenario: Backup workflow reports failure
- **WHEN** the unified database backup workflow returns an unsuccessful final result
- **THEN** the scheduled `database_backup` task SHALL return an unsuccessful task result
- **AND** task logs SHALL NOT imply the data backup succeeded merely because the scheduler wrapper completed

### Requirement: Weekly Maintenance Must Not Perform Legacy Database Backup
The scheduler SHALL remove production database backup execution from `weekly_data_maintenance`.

#### Scenario: Weekly maintenance runs
- **WHEN** `weekly_data_maintenance` executes
- **THEN** it SHALL NOT call the legacy `data_manager.backup_data()` production backup path
- **AND** it SHALL NOT create production NAS database backup artifacts

#### Scenario: Weekly maintenance report is generated
- **WHEN** `weekly_data_maintenance` sends its report
- **THEN** the report SHALL NOT show database backup as successful unless it actually invoked the unified backup workflow as an explicit dependency result

### Requirement: Legacy Backup Configuration Must Be Migrated Or Deprecated
The scheduler and configuration documentation SHALL stop presenting legacy backup settings as the production weekly backup contract.

#### Scenario: New backup configuration is present
- **WHEN** `database_backup_config` is configured
- **THEN** the scheduler SHALL use it as the authoritative production backup configuration

#### Scenario: Legacy backup configuration remains present
- **WHEN** legacy `backup_config` or `database_config.backup_enabled` fields remain in configuration
- **THEN** the system SHALL either migrate them explicitly or log deprecation diagnostics
- **AND** the scheduler SHALL NOT combine them with the new workflow in a way that creates duplicate production backups
