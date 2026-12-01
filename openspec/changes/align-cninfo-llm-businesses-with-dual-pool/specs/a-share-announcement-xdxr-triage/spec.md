## ADDED Requirements

### Requirement: Announcement-only XDXR triage SHALL declare explicit rate-limit scope and preserve reserved-slot admission
`AnnouncementXdxrTriageClassifier` SHALL submit `LlmRequest` with an explicit `rate_limit_scope="cninfo_announcement_only_xdxr_triage"` and optional `requests_per_minute` (default `0`, inheriting provider limits; when positive, tightening business RPM through the common gateway).

Daily announcement-only triage requests SHALL continue running as non-bulk (`bulk` omitted or `False`) so small daily batches (`max_cases <= 20`, `max_concurrency <= 4`) use provider `reserved_concurrency` and are not starved by concurrent bulk historical backfills.

#### Scenario: Triage request carries explicit rate-limit scope and non-bulk admission
- **WHEN** `AnnouncementXdxrTriageClassifier` evaluates an unmatched issuer announcement case
- **THEN** the outgoing `LlmRequest` sets `rate_limit_scope="cninfo_announcement_only_xdxr_triage"`, passes configured `requests_per_minute`, and does not set `metadata["bulk"] = True`

#### Scenario: Optional positive business RPM tightens triage rate limit via gateway
- **WHEN** `AnnouncementXdxrTriageConfig(requests_per_minute=5)` is configured
- **THEN** `LlmRequest.requests_per_minute` is set to `5` under `rate_limit_scope="cninfo_announcement_only_xdxr_triage"` and enforced by `LlmClient`
