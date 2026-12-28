## ADDED Requirements

### Requirement: Daily corporate-action maintenance includes bounded BSE official evidence
The A-share corporate-action daily task SHALL run bounded BSE official recent-event discovery when BSE is requested while continuing provider-specific CNInfo and TDX routing.

#### Scenario: Combined daily run includes BSE
- **WHEN** the task requests SSE, SZSE, and BSE
- **THEN** CNInfo SHALL refresh only SSE/SZSE, BSE official recent announcements SHALL refresh through the BSE provider, and TDX SHALL remain eligible for all three exchanges

#### Scenario: BSE official source fails
- **WHEN** the BSE recent announcement stage fails or is indeterminate
- **THEN** the result SHALL expose the BSE failure without relabeling it as an empty official history and SHALL preserve independent TDX/Sina processing

### Requirement: Non-trading-day runs do not fabricate predecessor completion
Daily corporate-action maintenance MUST NOT advance a completed-session dependency watermark solely because it runs on a non-trading day.

#### Scenario: Non-trading-day verification run
- **WHEN** maintenance runs while no newer completed exchange session exists
- **THEN** it SHALL safely perform bounded discovery or no-op validation and SHALL leave successful-through watermarks at the latest genuinely completed session
