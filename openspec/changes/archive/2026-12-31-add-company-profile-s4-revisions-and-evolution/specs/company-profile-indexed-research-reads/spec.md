## MODIFIED Requirements

### Requirement: Indexed catalog and header listing with backwards-compatible filtering and pagination
The system SHALL serve `research_profile_index()`, `research_profile_catalog()`, and `GET /research/company/annual-profiles` directly from SQLite index metadata without reading or re-hashing full JSON bodies on every request, while supporting optional PIT (`as_of`), change-tier, lifecycle/freshness, audit-opinion, delisted-inclusion, and pagination filters, and deterministically ranking S4b addendum successors with later `effective_knowledge_date` ahead of unpatched same-`document_version` bases on non-`as_of` `latest_only` queries.

#### Scenario: Unfiltered default index preserves exact legacy contract
- **WHEN** `GET /research/company/annual-profiles` or `reader.research_profile_index()` is called with no filter or pagination parameters
- **THEN** the response returns the exact existing `company_profile_research_index.v1` schema (`state`, `total`, `profiles`, `coverage_assessment`, `full_report_completeness`, `research_only`, `production_authorization`) directly from the SQLite index

#### Scenario: Filtered and paginated catalog queries across full market
- **WHEN** `GET /research/company/annual-profiles` or `reader.research_profile_index(...)` is called with any combination of `instrument_id`, `exchange` (`SH`/`SZ`/`BJ`), `review_status`, `fiscal_year`, `latest_only`, `as_of`, `change_tier`, `freshness_status`, `listing_risk_status`, `audit_opinion_type`, `include_delisted`, `limit`, and `offset`
- **THEN** the service returns the matching total count and requested slice in sub-second latency without reading full V3 JSON bodies from disk, strictly excludes records with `effective_knowledge_date > as_of` when `as_of` is supplied, and ranks same-`document_version` S4b addendum successors ahead of unpatched originals by `effective_knowledge_date DESC` without relying on `mtime` or `work_id` order

### Requirement: Write-through compatibility with batch publisher and existing-version lookup
The system SHALL keep the read index synchronized with newly published V3 files and `company_profile_evolution.v1` files and allow `batch_service.find_existing_document_versions()` to reuse the fast indexed lookup without creating a second indexing service.

#### Scenario: Batch publish and evolution writer update read index immediately
- **WHEN** `batch_service._publish_staged_v3_outputs`, `CompanyProfileResearchWriter.persist`, or `CompanyProfileResearchWriter.persist_evolution` atomically publishes a V3 JSON or evolution JSON file into `output_root`
- **THEN** subsequent reads, `/diff` queries, and `find_existing_document_versions(output_root)` immediately observe the newly published record without requiring a full-directory JSON rescan
