# a-share-announcement-xdxr-triage Specification

## Purpose
TBD - created by archiving change stabilize-announcement-xdxr-triage-exclusions. Update Purpose after archive.
## Requirements
### Requirement: Lockup-Share Listing Announcements Are Deterministically Non-XDXR

Title-based candidate discovery SHALL deterministically exclude lockup-share
listing announcements from announcement-only XDXR triage across title variants,
without invoking the LLM classifier.

#### Scenario: SSE variant without 份 is excluded
- **WHEN** a title contains `限售股` and `上市流通` (for example `公司股改限售股上市流通公告` or `限售股上市流通公告`) and carries none of the implementation markers `转增股本实施`, `转增股份实施`, `股份到账`, `股权登记`, `除权`, `除息`
- **THEN** discovery SHALL classify the title as `deterministic_exclusion:restricted_shares_listing_circulation` and SHALL NOT select it for semantic review

#### Scenario: Existing SZSE variant stays excluded
- **WHEN** a title contains `限售股份` and `上市流通` under the same guard conditions
- **THEN** discovery SHALL keep excluding it exactly as before

#### Scenario: Combined genuine distributions stay selectable
- **WHEN** a lockup-listing title also carries a genuine distribution implementation marker (`权益分派实施`, `利润分配实施`, `现金红利发放`, `分红派息实施`) or an implementation guard marker (`转增股本实施`, `股份到账`, `股权登记`, `除权`, `除息`)
- **THEN** discovery SHALL NOT exclude the title through the lockup rule

### Requirement: Fully-Excluded Announcement-Only Cases Become Terminal

Announcement-only triage governance SHALL move an existing case to the terminal
`deterministic_excluded` routing status when none of its announcements is
retained after deterministic exclusion filtering.

#### Scenario: All announcements excluded
- **WHEN** an existing non-terminal case's announcements all classify as deterministically excluded and none matches a structured event
- **THEN** the case's routing status SHALL become `deterministic_excluded`
- **AND** any stale processing error recorded on the case SHALL be cleared
- **AND** the case SHALL NOT be dispatched to the LLM classifier in subsequent runs
- **AND** its announcements SHALL NOT appear in unmatched special-announcement lists

#### Scenario: Structured evidence keeps precedence
- **WHEN** a case has an announcement matched to a structured corporate-action event
- **THEN** the case's routing status SHALL be `structured_event_available` and SHALL NOT be excluded by this rule

#### Scenario: Partial exclusion still refreshes
- **WHEN** only part of a case's announcements is deterministically excluded
- **THEN** governance SHALL refresh the case from the retained announcements without terminating it, as before

### Requirement: Non-XDXR Verdicts Survive Action-Family Divergence

The announcement-only triage classifier SHALL accept an LLM decision whose
action family differs from the case's marker-derived family when the decision's
disposition is `non_xdxr`, and SHALL keep rejecting family divergence for every
other disposition.

#### Scenario: Excluding verdict with divergent family is accepted
- **WHEN** the LLM returns `disposition=non_xdxr` with an action family different from the case's
- **THEN** the decision SHALL be accepted
- **AND** the decision's action family SHALL be the case's family with the LLM's label preserved as a diagnostic
- **AND** the case SHALL route by the existing likelihood/confidence thresholds (typically `inactive_watch`)

#### Scenario: Non-excluding verdict with divergent family still fails
- **WHEN** the LLM returns any disposition other than `non_xdxr` with an action family different from the case's
- **THEN** validation SHALL fail with an action family mismatch error, as before

### Requirement: Announcement-only XDXR triage SHALL declare explicit rate-limit scope, end-to-end optional RPM throttle, and reserved-slot admission
`CninfoAnnouncementXdxrClassifier` (`data_sources/cninfo_announcement_xdxr_triage.py`) SHALL submit `LlmRequest` with an explicit `rate_limit_scope="cninfo_announcement_only_xdxr_triage"` and optional `requests_per_minute` (default `0`, inheriting provider limits; when positive, tightening business RPM through the common gateway).

`AnnouncementXdxrTriageConfig`, `DataManager`, `scheduler/tasks.py`, and `config/05_scheduler.json` (`a_share_cninfo_corporate_action_daily_sync`) SHALL wire optional `announcement_xdxr_llm_requests_per_minute` (default `0`) end-to-end into `CninfoAnnouncementXdxrClassifier`.

Daily announcement-only triage requests SHALL continue running as non-bulk (`bulk` omitted or `False`) so small daily batches (`max_cases <= 20`, `max_concurrency <= 4`) use provider `reserved_concurrency` and are not starved by concurrent bulk historical backfills.

#### Scenario: Triage request carries explicit rate-limit scope and non-bulk admission
- **WHEN** `CninfoAnnouncementXdxrClassifier` evaluates an unmatched issuer announcement case
- **THEN** the outgoing `LlmRequest` sets `rate_limit_scope="cninfo_announcement_only_xdxr_triage"`, passes configured `requests_per_minute`, and does not set `metadata["bulk"] = True`

#### Scenario: Optional positive business RPM propagates from daily scheduler config to gateway request
- **WHEN** `a_share_cninfo_corporate_action_daily_sync` configures `announcement_xdxr_llm_requests_per_minute=5` (or `AnnouncementXdxrTriageConfig(requests_per_minute=5)`)
- **THEN** `DataManager` propagates `requests_per_minute=5` into `CninfoAnnouncementXdxrClassifier`
- **AND** `LlmRequest.requests_per_minute` is set to `5` under `rate_limit_scope="cninfo_announcement_only_xdxr_triage"` and enforced by `LlmClient`

