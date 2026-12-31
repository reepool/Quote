# company-profile-indexed-research-reads Specification

## Purpose
Derived per-root SQLite WAL read index, O(1) profile reads, catalog filtering/pagination, and write-through sync over immutable V3 JSON workpapers.
## Requirements
### Requirement: Derived per-root SQLite read index with immutable JSON source of truth
The system SHALL maintain a derived, rebuildable SQLite read index (`company_profile_read_index.sqlite3`) inside `output_root` owned by `CompanyProfileReadService` (`research/company_profile/reads.py` / `read_index.py`), while keeping immutable `company_profile_common_core.v1/*.json` (and optional `company_profile_evolution.v1/*.json`) files as the sole authoritative source of truth. The index schema (v2) MUST record Point-In-Time and Phase 2 metadata columns (`published_at`, `effective_knowledge_date`, `update_mode`, `change_tier`, `regime_id`, `is_transition_year`, `audit_opinion_type`, `same_period_predecessor_work_id`, `prior_fiscal_year_work_id`) on `record_files`, maintain a derived `evolution_files` table, and create composite indexes `idx_record_files_pit` and `idx_evolution_pair`.

#### Scenario: Automatic index creation and incremental sync on read
- **WHEN** `CompanyProfileReadService` reads an `output_root` whose index does not exist or where new/modified/deleted JSON files exist in `company_profile_common_core.v1/` or `company_profile_evolution.v1/`
- **THEN** the service automatically creates or incrementally updates `company_profile_read_index.sqlite3` by scanning directory metadata `(filename, size_bytes, mtime_ns, st_ino)`, reading only newly added or changed files, populating PIT and evolution metadata columns, and never mutating any V3 JSON file

#### Scenario: Steady-state zero-file-read sync
- **WHEN** no JSON files in `company_profile_common_core.v1/` or `company_profile_evolution.v1/` have been added, removed, or modified since the previous sync
- **THEN** incremental sync performs only directory stat comparison and opens zero JSON files

#### Scenario: Self-healing rebuild on index corruption or schema mismatch
- **WHEN** `company_profile_read_index.sqlite3` is corrupted, unreadable, or carries an obsolete `schema_version` (including upgrading from v1 to v2)
- **THEN** `CompanyProfileReadService` rebuilds a fresh v2 index atomically from `company_profile_common_core.v1/*.json` (and `company_profile_evolution.v1/*.json` if present) without failing the read request or altering any JSON file

#### Scenario: Graceful fallback on read-only storage
- **WHEN** `output_root` is not writable so `company_profile_read_index.sqlite3` cannot be created or updated
- **THEN** `CompanyProfileReadService` logs a warning and falls back to direct file reading with semantically equivalent PIT and lifecycle results without raising a write-permission error to read callers

### Requirement: O(1) targeted single-stock and batch profile reads with exact semantic equivalence
The system SHALL serve single-stock and stock-list reads (`research_profile`, `research_profiles`, `query` with non-empty `instrument_ids`, `export` with non-empty `instrument_ids`, `plan_enrichment`, `plan_review_recovery`, and scoped `_latest_by_instrument`) by loading and strictly Pydantic-validating ONLY the JSON files belonging to the requested `instrument_id`(s) and target fiscal year / PIT scope, producing results semantically identical to a full-namespace snapshot.

#### Scenario: Single-stock detail read avoids scanning unrelated companies and unrelated fiscal years
- **WHEN** `research_profile("600519.SH", fiscal_year=2025)` or `research_profile("600519.SH", as_of="2026-05-01")` or `GET /research/company/600519.SH/annual-profile` is called against a multi-company, multi-year research root
- **THEN** `CompanyProfileReadService` queries the SQLite index for files belonging ONLY to `600519.SH` within the resolved target fiscal year, reads and Pydantic-validates only those files (without opening unrelated companies or non-target fiscal years), and returns the exact same profile payload—including `predecessor_lineage`, `workpaper_enrichment`, `workpaper_review_recovery`, and `independent_research_release` resolution—as a full-namespace snapshot

#### Scenario: Batch stock-list read validates only requested stocks
- **WHEN** `research_profiles(instrument_ids, fiscal_year=..., as_of=...)` or `POST /research/company/annual-profiles/query` is called with 1 to 100 stock codes
- **THEN** `CompanyProfileReadService` reads and validates only the target-scope JSON files belonging to the requested stock codes, returns exact profiles for found stocks and structured `missing` entries (distinguishing `annual_report_profile_not_found`, `no_profile_published_as_of_date`, and `overdue_missing_annual_report`) for absent stocks, and leaves unrelated company files untouched

#### Scenario: Malformed or schema-invalid JSON files remain isolated
- **WHEN** `company_profile_common_core.v1/` contains corrupt JSON or schema-invalid files alongside valid V3 files for the same or another instrument
- **THEN** indexing records malformed entries without crashing, targeted reads isolate invalid files identically to `_validated_snapshot()`, and valid profiles for the target instrument are still returned

#### Scenario: Lookup by work_id resolves full same-instrument same-period lineage
- **WHEN** a read or planning call targets a specific `work_id`
- **THEN** the index resolves the owning `instrument_id` (and fiscal year) for that `work_id` and loads the relevant files for that instrument so lineage and recovery validation remain exact

### Requirement: Indexed catalog and header listing with backwards-compatible filtering and pagination
The system SHALL serve `research_profile_index()`, `research_profile_catalog()`, and `GET /research/company/annual-profiles` directly from SQLite index metadata without reading or re-hashing full JSON bodies on every request, while supporting optional PIT (`as_of`), change-tier, lifecycle/freshness, audit-opinion, delisted-inclusion, and pagination filters, and deterministically ranking S4b addendum successors with later `effective_knowledge_date` ahead of unpatched same-`document_version` bases on non-`as_of` `latest_only` queries.

#### Scenario: Unfiltered default index preserves exact legacy contract
- **WHEN** `GET /research/company/annual-profiles` or `reader.research_profile_index()` is called with no filter or pagination parameters
- **THEN** the response returns the exact existing `company_profile_research_index.v1` schema (`state`, `total`, `profiles`, `coverage_assessment`, `full_report_completeness`, `research_only`, `production_authorization`) directly from the SQLite index

#### Scenario: Filtered and paginated catalog queries across full market
- **WHEN** `GET /research/company/annual-profiles` or `reader.research_profile_index(...)` is called with any combination of `instrument_id`, `exchange` (`SH`/`SZ`/`BJ`), `review_status`, `fiscal_year`, `latest_only`, `as_of`, `change_tier`, `freshness_status`, `listing_risk_status`, `audit_opinion_type`, `include_delisted`, `limit`, and `offset`
- **THEN** the service returns the matching total count and requested slice in sub-second latency without reading full V3 JSON bodies from disk, strictly excludes records with `effective_knowledge_date > as_of` when `as_of` is supplied, and ranks same-`document_version` S4b addendum successors ahead of unpatched originals by `effective_knowledge_date DESC` without relying on `mtime` or `work_id` order

### Requirement: Scale performance and memory bounds on full-market corpus
The system SHALL meet interactive latency and bounded-memory targets against the full-market A-share corpus (5,000+ companies / 10,000+ V3 JSON files / ~4.4 GB) without triggering LLM calls or writing to production databases.

#### Scenario: Warm interactive reads meet millisecond latency and bounded RSS
- **WHEN** the index is present on a 5,000+ company research root
- **THEN** warm `research_profile(instrument_id)` and filtered/paginated `research_profile_index(...)` complete in under 200 ms each, 20-stock `research_profiles(...)` completes in under 2 seconds, peak incremental RSS stays bounded without retaining all 10,000+ Pydantic models in memory, and zero network/LLM calls or `data/research.db` writes occur

### Requirement: Write-through compatibility with batch publisher and existing-version lookup
The system SHALL keep the read index synchronized with newly published V3 files and `company_profile_evolution.v1` files and allow `batch_service.find_existing_document_versions()` to reuse the fast indexed lookup without creating a second indexing service.

#### Scenario: Batch publish and evolution writer update read index immediately
- **WHEN** `batch_service._publish_staged_v3_outputs`, `CompanyProfileResearchWriter.persist`, or `CompanyProfileResearchWriter.persist_evolution` atomically publishes a V3 JSON or evolution JSON file into `output_root`
- **THEN** subsequent reads, `/diff` queries, and `find_existing_document_versions(output_root)` immediately observe the newly published record without requiring a full-directory JSON rescan

