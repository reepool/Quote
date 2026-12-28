## Why

The full-market 2025 A-share company-profile batch has populated the authoritative research library (`data/research/company_profile_research_v1_20261123/company_profile_common_core.v1/`) with **11,946 V3 JSON files (4.4 GB, 5,224 reviewed companies, 181,561+ facts, 201,346+ metrics)**. Today, `CompanyProfileReadService._validated_snapshot()` reads, hashes, Pydantic-validates, and deep-copies every JSON file in the namespace on every snapshot, while `api/company_profile_routes.py` invokes `release_retained_validation()` after each HTTP request. At 11,946 files, a single-stock `GET /research/company/{instrument_id}/annual-profile`, a 1–100 stock batch `POST /research/company/annual-profiles/query`, or a catalog `GET /research/company/annual-profiles` triggers a full-directory multi-GB parse taking minutes or causing OOM—blocking actual research consumption, API access, and downstream industry/factor workflows.

## What Changes

- Add a derived, self-healing per-root SQLite read index (`company_profile_read_index.sqlite3` under `output_root`) owned by `CompanyProfileReadService` (`research/company_profile/reads.py`), with immutable `company_profile_common_core.v1/*.json` files strictly remaining the single source of truth.
- Upgrade `CompanyProfileReadService` single-stock and stock-list read paths (`research_profile`, `research_profiles`, `query`, `export` with explicit `instrument_ids`, `plan_enrichment`, `plan_review_recovery`, and `_latest_by_instrument` when scoped to specific instruments or `work_id`) to load and strictly Pydantic-validate **only** the targeted instrument's JSON files (typically 1–3 files per company) via the index, preserving exact semantic equivalence with full-snapshot lineage, enrichment, review-recovery, `independent_research_release`, and malformed-file isolation.
- Upgrade `research_profile_index()` and `research_profile_catalog()` to read lightweight header metadata directly from the SQLite index instead of re-reading and hashing all 4.4 GB of JSON files on every request.
- Extend `GET /research/company/annual-profiles` (`api/company_profile_routes.py`) with optional, backwards-compatible query parameters (`instrument_id`, `exchange`, `review_status`, `fiscal_year`, `limit`, `offset`) so researchers and UI/API clients can filter and paginate across 5,200+ companies in milliseconds without changing the existing response contract when omitted.
- Maintain index freshness automatically via fast directory-stat incremental sync (`(filename, size, mtime_ns)`) on read and lightweight single-file upsert hooks from `CompanyProfileResearchWriter` / `batch_service._publish_staged_v3_outputs`, with automatic rebuild on schema change or corruption and graceful fallback when `output_root` is read-only.
- Keep `batch_service.find_existing_document_versions()` able to reuse the same index/header contract (or stay sub-second) without introducing a parallel storage or cache platform.

## Capabilities

### New Capabilities
- `company-profile-indexed-research-reads`: Derived local SQLite indexing and O(1) targeted loading for full-market (5,000+ companies / 10,000+ JSON files) company-profile reads, catalog filtering/pagination, and exact-equivalence lineage resolution in `CompanyProfileReadService` and `api/company_profile_routes.py`.

### Modified Capabilities
<!-- None: existing API response contracts, immutable V3 JSON storage format, lineage semantics, and production_authorization remain unchanged. -->

## Impact

- **Primary code**: `research/company_profile/reads.py` (authoritative read owner), `research/company_profile/runtime.py` (`CompanyProfileResearchWriter` optional post-write index update), `research/company_profile/batch_service.py` (post-publish index sync & fast existing-version lookup), `api/company_profile_routes.py` (optional filter/pagination query params on `/research/company/annual-profiles`, removing unnecessary full-scan overhead).
- **Storage**: Adds one derived, rebuildable SQLite file (`<output_root>/company_profile_read_index.sqlite3`, ~5–15 MB for 5,224 companies) alongside `company_profile_common_core.v1/`. Existing V3 JSON files, directory layout, and `data/research.db` are untouched.
- **Downstream consumers**: Interactive API (`GET`/`POST` annual profile routes), `CompanyProfileHttpTasks`, `CompanyProfileTaskService` (`query`/`export`/enrichment/review planning), and Python quant research scripts gain millisecond single-stock/batch/catalog reads across the full A-share market with bounded memory (<150 MB RSS).
- **Governance & invariants**: Adheres to `docs/development/project_development_governance.md` (single authoritative read owner in `reads.py`, no parallel storage service, no LLM/network calls on read, zero changes to financial time semantics or `production_authorization`).
