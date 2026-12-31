# company-profile-lifecycle-and-pit-views Specification

## Purpose
TBD - created by archiving change add-company-profile-pit-reads-lifecycle-and-triage. Update Purpose after archive.
## Requirements
### Requirement: Multi-fiscal-year and strict Point-In-Time (`as_of`) logical profile resolution
The system SHALL resolve a single deterministic primary profile snapshot per `(instrument_id, query_scope)` across immutable multi-year and multi-version V3 snapshots without relying on filesystem `mtime` or random `work_id` ordering, and MUST enforce zero look-ahead bias whenever `as_of` (`YYYY-MM-DD`) is provided.

#### Scenario: Strict PIT query returns the pre-revision version before revision disclosure date
- **WHEN** an instrument has an original FY2025 V3 snapshot with `published_at="2026-04-20T00:00:00+00:00"` (`v1`) and a revised FY2025 V3 snapshot with `published_at="2026-06-15T00:00:00+00:00"` (`v2`)
- **THEN** `research_profile(code, as_of="2026-05-01")` returns `v1` and never leaks `v2`, whereas `research_profile(code, as_of="2026-06-20")` returns `v2`

#### Scenario: Strict PIT query never leaks a future fiscal year or undated snapshot
- **WHEN** an instrument has FY2024 published on `2025-04-20`, FY2025 published on `2026-04-25`, and an undated record missing `published_at`
- **THEN** `research_profile(code, as_of="2026-03-01")` returns FY2024, `research_profile(code, as_of="2025-01-01")` raises `FileNotFoundError` (and batch query reports `reason="no_profile_published_as_of_date"`), and undated records never leak into `as_of` results

#### Scenario: Explicit fiscal_year and work_id views return exact requested versions
- **WHEN** a caller queries `research_profile(code, fiscal_year=2024)` or `research_profile(code, work_id=old_work_id)`
- **THEN** the service returns the exact snapshot matching the requested fiscal year or `work_id` (plus its same-report supplemental chain), includes `available_fiscal_years`, and marks whether a targeted historical `work_id` has been superseded by a newer revision

### Requirement: Five-dimensional orthogonal freshness, risk, and lifecycle overlay
The system SHALL compute a read-only `freshness_and_lifecycle` overlay for company profile reads by jointly inspecting local `quotes.db`, `research.db`, and the read index, keeping `freshness_status`, `late_filing`, `listing_risk_status`, `profile_lifecycle_state`, and `audit_opinion_type` as five independent orthogonal dimensions that compose freely without overwriting one another.

#### Scenario: Statutory IPO filing obligation guard prevents false overdue alerts
- **WHEN** an active stock has `listed_date="2026-02-10"` (listed after `2025-12-31`) and no FY2025 annual report in `effective_annual_reports` (even if `official_asset_coverage.status="confirmed_missing"`)
- **THEN** its FY2025 `freshness_and_lifecycle.freshness_status` is `"newly_listed_not_applicable"`, `is_stale` is `False`, and it is never marked overdue

#### Scenario: A+H local_valid annual report overrides incomplete coverage status
- **WHEN** an active stock has a `local_valid` full annual report in `effective_annual_reports` for the expected fiscal year while `official_asset_coverage.status="incomplete"`
- **THEN** `effective_annual_reports` takes strict precedence and `freshness_status` is NOT misclassified as overdue or missing

#### Scenario: Orthogonal composition of overdue, ST risk, delisted freeze, and withdrawn/ambiguous states
- **WHEN** an instrument exhibits combinations of: (a) past statutory deadline (`> (expected_fy+1)-04-30`) with missing annual report, (b) `ST`/`*ST` status, (c) `is_active=0` or `status='delisted'` or non-empty `delisted_date` or `"退"` in name, (d) `effective_annual_reports.decision_state='ambiguous'` or `withdrawn_without_replacement`, (e) newer unprofiled `effective_annual_reports.content_hash`, or (f) late filing after April 30
- **THEN** historical profiles are preserved intact (never deleted), and `freshness_and_lifecycle` accurately sets all applicable orthogonal fields (`freshness_status`, `is_stale`, `overdue_days`, `late_filing`, `filed_after_deadline_days`, `listing_risk_status`, `profile_lifecycle_state`, `pending_revision_update`, `update_blocked_reason`, `source_status`) without dropping other risk flags

#### Scenario: Strict PIT masking of future delistings and future announcements
- **WHEN** a company was delisted on `2026-07-01` and a caller requests `research_profile(code, as_of="2026-05-15")`
- **THEN** `freshness_and_lifecycle` reflects the company state as of `2026-05-15` (`profile_lifecycle_state="active"`, `delisted_date=None`) and excludes all revisions, announcements, and delisting events dated after `2026-05-15`

### Requirement: Read-only company profile history timeline endpoint and extended API parameters
The system SHALL expose `GET /api/v1/research/company/{instrument_id}/annual-profile/history` (read-only, 0 LLM) and support optional `fiscal_year`, `as_of`, `work_id`, `include_evolution`, `change_tier`, `freshness_status`, `listing_risk_status`, `audit_opinion_type`, and `include_delisted` parameters on existing `api/company_profile_routes.py` read endpoints.

#### Scenario: History endpoint returns multi-year and same-year revision timeline with optional PIT cutoff
- **WHEN** a client calls `GET /api/v1/research/company/{instrument_id}/annual-profile/history` (optionally with `?as_of=YYYY-MM-DD`)
- **THEN** the API returns HTTP 200 with all visible fiscal years, each fiscal year's revision chain (`work_id`, `document_version`, `document_type`, `published_at`, `effective_knowledge_date`, `review_status`, `is_current_effective`, `superseded_by_revision`, `asset_decision_id`), associated correction notices, `regimes`, and `freshness_and_lifecycle`, strictly filtering out entries after `as_of` when specified, without invoking any LLM or writing to any database

#### Scenario: Existing GET and POST profile endpoints accept optional PIT and fiscal-year filters cleanly
- **WHEN** a client calls `GET /api/v1/research/company/{instrument_id}/annual-profile?fiscal_year=2025&as_of=2026-05-01` or `POST /api/v1/research/company/annual-profiles/query` with optional `fiscal_year`/`as_of`/`include_evolution` or `GET /api/v1/research/company/annual-profiles?as_of=2026-05-01&include_delisted=false`
- **THEN** the API validates parameters (returning HTTP 422 on malformed `as_of` or invalid filter values), executes zero LLM calls, and returns strictly PIT-consistent payloads

