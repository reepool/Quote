## ADDED Requirements

### Requirement: Source-precision-aware event reconciliation
The system SHALL preserve exact matches and classify a same-date CNInfo/TDX event as a `rounded_match` only when every supported normalized economic-field difference is within its field-specific TDX precision allowance and the event-factor relative error is within the configured gate.

#### Scenario: Exact event remains exact
- **WHEN** all normalized economic-field differences are within the existing exact tolerance
- **THEN** the event is reported under `exact_matches` and is not counted as a rounded match

#### Scenario: Benign TDX precision difference
- **WHEN** CNInfo and TDX have the same source date, field differences fit their respective TDX precision allowances, and factor relative error passes
- **THEN** the event is reported under `rounded_matches` with reason `same_date_source_precision_match`

#### Scenario: Material field difference
- **WHEN** any normalized economic field exceeds its precision allowance
- **THEN** the event remains a same-date economic conflict

#### Scenario: Material factor difference
- **WHEN** field differences fit the precision allowances but the event-factor relative error exceeds the configured gate
- **THEN** the event remains a same-date economic conflict

### Requirement: Auditable precision evidence
The system SHALL preserve normalized field differences, source factors, factor absolute and relative error, and the precision policy version for every rounded or conflicting same-date comparison.

#### Scenario: Reconciliation detail is inspected
- **WHEN** a caller reads a rounded-match or conflict sample
- **THEN** the result contains the original differences and the rule metadata used for classification

### Requirement: Rounded matches participate in quality gates
The system SHALL treat rounded matches as compatible for event-reconciliation quality gates while continuing to block unresolved conflicts and source-only events.

#### Scenario: Rebuild contains only exact and rounded overlaps
- **WHEN** all CNInfo and TDX events are matched exactly or by accepted rounding
- **THEN** event reconciliation status is `success`

#### Scenario: Rebuild contains a true conflict
- **WHEN** at least one conflict or source-only event remains
- **THEN** event reconciliation status is `partial` and promotion eligibility remains false

### Requirement: Segmented endpoint coverage is merged
The system SHALL evaluate CNInfo and TDX endpoint completeness by merging accepted overlapping or contiguous status intervals for each instrument and source profile across the requested range.

#### Scenario: Historical and rolling intervals cover the request
- **WHEN** a historical status interval and a rolling daily interval overlap or are contiguous and together cover the requested range
- **THEN** the source profile is treated as covered even though no single row spans the full range

#### Scenario: Coverage contains a real gap
- **WHEN** accepted status intervals leave one or more dates uncovered
- **THEN** completeness remains partial and the uncovered date ranges are reported

#### Scenario: Failed retry follows valid coverage
- **WHEN** an indeterminate retry overlaps an interval already covered by an accepted prior status
- **THEN** the prior accepted coverage remains valid and the failed retry does not erase it
