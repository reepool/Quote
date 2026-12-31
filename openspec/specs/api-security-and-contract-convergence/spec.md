# api-security-and-contract-convergence Specification

## Purpose
TBD - created by archiving change complete-concurrency-security-api-contracts-and-sunset. Update Purpose after archive.
## Requirements
### Requirement: Write, review, and task-trigger API endpoints SHALL enforce unified declarative authentication and scope authorization via a staged rollout switch
A unified FastAPI declarative authentication and scope-authorization dependency MUST consolidate existing trusted-identity and task-token mechanisms (preserving legacy environment-variable and header compatibility) and protect all 15 write/review/trigger POST endpoints (`/instruments/hkex/master/manual-review`, `/research/valuation/dcf/assumptions/refresh`, `/research/commodities/policy-candidates/{candidate_id}/review`, `/research/commodities/policy-candidates/review`, `/research/commodities/series-catalog-sync`, `/research/commodities/policy-discovery`, `/research/commodities/price-sync`, `/research/commodities/calendar-governance`, `/research/futures/calendar/official-backfill`, `/corporate-actions/resolution-reviews`, `/corporate-actions/resolution-reviews/asymmetric-override`, `/corporate-actions/resolution-reviews/batch`, `/data/update`, `/data/download/historical`, `/gaps/fill`) plus sensitive asset endpoints. Enforcement MUST be controlled by a typed config rollout switch (`audit_log` transition mode -> `enforce` mode) while leaving existing read-only query endpoints unaffected.

#### Scenario: Unauthenticated POST write request is logged in `audit_log` mode and rejected with 401/403 in `enforce` mode
- **WHEN** an unauthenticated client calls any of the 15 protected POST endpoints
- **THEN** in `audit_log` mode the request emits a structured security audit warning and completes for safe transition, whereas in `enforce` mode it is rejected immediately with `401`/`403` and an authenticated request carrying valid credentials and scope succeeds normally

### Requirement: CORS, dynamic SQL identifiers, health probes, application version, error envelopes, and `POST /data/validate` SHALL meet production security and contract standards
The API and storage boundary MUST enforce:
1. Configurable environment-scoped CORS allowlists replacing unrestricted `["*"]` in production;
2. A static whitelist audit and fitness test verifying every dynamic SQL table/column identifier is validated against an explicit allowlist;
3. Real `GET /health/live` (process alive) and `GET /health/ready` (core SQLite DBs readable, `data/QuoteBak` writable, scheduler alive) probes while keeping `GET /health` backwards-compatible;
4. A single application version constant shared across `api/app.py`, `/`, `/health`, `/health/live`, and `/health/ready`;
5. Convergence of ordinary and new API routes onto one standard error envelope with structured error codes while preserving `annual_report_error.v1` compatibility;
6. Explicit resolution of the stub `POST /data/validate` endpoint—either wiring it to a real `DataValidator` service if callers exist or retiring it cleanly after a documented deprecation notice, never silently returning fake zero validation results.

#### Scenario: Readiness probe fails when a required database or `QuoteBak` mount is unavailable
- **WHEN** `GET /health/ready` is called while a core SQLite database is unreadable or `data/QuoteBak` is unwritable
- **THEN** `GET /health/live` still returns `200`, while `GET /health/ready` returns `503` identifying the exact degraded dependency, and every health/root endpoint reports the exact same application version string

