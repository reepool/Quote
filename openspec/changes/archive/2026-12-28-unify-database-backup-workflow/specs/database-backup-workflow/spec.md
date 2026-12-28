## ADDED Requirements

### Requirement: Backup Sources Must Be Configurable
The database backup workflow SHALL resolve backup sources from a unified configuration that supports explicit database entries and optional glob-based discovery.

#### Scenario: Explicit databases are configured
- **WHEN** the backup task loads explicit database entries
- **THEN** it SHALL use each enabled entry's name, path, filename pattern, and retention override
- **AND** it SHALL NOT require hard-coded database paths in task code

#### Scenario: Data directory discovery is enabled
- **WHEN** the backup configuration includes `include_globs=["data/*.db"]`
- **THEN** the workflow SHALL discover matching database files
- **AND** it SHALL skip paths already present in the explicit database list

#### Scenario: A database is disabled
- **WHEN** a configured database entry has `enabled=false`
- **THEN** the workflow SHALL exclude that database from the backup plan
- **AND** it SHALL NOT count the exclusion as a failure

### Requirement: Missing Database Policy Must Be Explicit
The database backup workflow SHALL handle missing configured database files according to a configured missing-file policy.

#### Scenario: Missing database is skippable
- **WHEN** a configured database path does not exist and `skip_missing=true`
- **THEN** the workflow SHALL mark that database as skipped with a warning
- **AND** it SHALL continue backing up remaining valid databases

#### Scenario: Missing database is required
- **WHEN** a configured database path does not exist and `skip_missing=false`
- **THEN** the workflow SHALL fail the backup run before copying databases
- **AND** it SHALL report the missing path in logs and Telegram summary

### Requirement: Backup Naming And Retention Must Be Per Database
The database backup workflow SHALL apply filename templates and retention limits independently for each database.

#### Scenario: Filename template is rendered
- **WHEN** a database backup starts
- **THEN** the workflow SHALL render the backup filename using at least `{name}`, `{stem}`, and `{timestamp}` template variables

#### Scenario: Default retention is used
- **WHEN** a database has no per-database retention override
- **THEN** the workflow SHALL retain at most the configured default number of backup files
- **AND** the default SHALL be 3

#### Scenario: Retention override is used
- **WHEN** a database entry configures `max_backup_files`
- **THEN** the workflow SHALL use that value for only that database's backup files

### Requirement: Backup Target Must Be Preflighted
The database backup workflow SHALL validate the backup target before writing large database files.

#### Scenario: Target directory is available
- **WHEN** the configured backup directory exists or can be created
- **THEN** the workflow SHALL continue to storage and mount safety checks

#### Scenario: NAS target appears unavailable
- **WHEN** the configured backup directory resolves to an unsafe local fallback or fails the configured mount expectation
- **THEN** the workflow SHALL fail before copying database files
- **AND** it SHALL notify operators that the backup target is unsafe

#### Scenario: Free space is insufficient
- **WHEN** available target space is below the configured requirement for planned backup size
- **THEN** the workflow SHALL fail before copying database files
- **AND** it SHALL report required and available space

### Requirement: SQLite Backups Must Be Online And Throttled
The database backup workflow SHALL use a SQLite-safe backup method with configurable performance controls.

#### Scenario: SQLite database is backed up
- **WHEN** the workflow backs up a SQLite database
- **THEN** it SHALL use SQLite online backup semantics
- **AND** it SHALL support configured page chunks, chunk sleep, and busy timeout

#### Scenario: Default database concurrency is used
- **WHEN** no backup parallelism override is configured
- **THEN** the workflow SHALL back up databases serially

#### Scenario: Writer contention occurs
- **WHEN** a source database is busy beyond the configured timeout
- **THEN** the workflow SHALL mark that database failed
- **AND** it SHALL continue or stop according to `continue_on_database_failure`

### Requirement: Backup Artifacts Must Be Validated
The database backup workflow SHALL validate each completed backup artifact before reporting it successful.

#### Scenario: Backup file is created
- **WHEN** a database copy finishes
- **THEN** the workflow SHALL verify the backup file exists and has non-zero size

#### Scenario: SQLite validation runs
- **WHEN** a backup file is a SQLite database
- **THEN** the workflow SHALL open the backup
- **AND** it SHALL require `PRAGMA quick_check` to return `ok` for backup files within the configured quick-check size threshold
- **AND** it SHALL allow configured large-database open-only validation to avoid long NAS scans during the weekly backup window

#### Scenario: Validation fails
- **WHEN** backup validation fails
- **THEN** the workflow SHALL report that database as failed
- **AND** it SHALL NOT count the database as a successful backup

### Requirement: Backup Notifications Must Be Per Database And Summarized
The database backup workflow SHALL send operator notifications for individual database outcomes and for the overall run.

#### Scenario: Database backup succeeds
- **WHEN** one database backup completes successfully
- **THEN** the workflow SHALL send a Telegram notification containing database name, source path, backup path, size, duration, and validation status

#### Scenario: Database backup fails
- **WHEN** one database backup fails
- **THEN** the workflow SHALL send a Telegram notification containing database name, source path, error summary, and whether later databases will continue

#### Scenario: Backup run completes
- **WHEN** all planned databases have succeeded, failed, or been skipped
- **THEN** the workflow SHALL send a summary notification containing success count, failure count, skipped count, cleanup count, total duration, and final status

### Requirement: Backup Results Must Be Auditable
The database backup workflow SHALL produce structured results and logs that explain the backup plan, per-database outcome, cleanup, and final status.

#### Scenario: Backup plan is built
- **WHEN** the workflow finishes preflight
- **THEN** it SHALL log planned database names, source paths, target directory, total size estimate, and retention policy

#### Scenario: Database backup progresses
- **WHEN** a large database backup is running
- **THEN** the workflow SHALL log progress at bounded intervals without flooding logs

#### Scenario: Cleanup runs
- **WHEN** retention cleanup runs for a database
- **THEN** the workflow SHALL log deleted files and retained file count

#### Scenario: Required database fails
- **WHEN** one or more required databases fail
- **THEN** the workflow's final structured result SHALL be unsuccessful
