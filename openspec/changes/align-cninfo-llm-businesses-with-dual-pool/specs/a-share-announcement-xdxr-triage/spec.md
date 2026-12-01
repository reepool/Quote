## ADDED Requirements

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
