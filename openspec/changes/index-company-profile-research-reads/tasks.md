## 1. Per-Root SQLite Read Index Core (`research/company_profile/reads.py`)

- [x] 1.1 Implement `_CompanyProfileReadIndex` inside `research/company_profile/reads.py` storing `<output_root>/company_profile_read_index.sqlite3` (WAL mode, `busy_timeout=5000`, `meta` + `record_files` schema with `(filename, size_bytes, mtime_ns, st_ino, source_sha256, parse_status, schema_version, work_id, instrument_id, exchange, report_period, fiscal_year, document_type, document_version, review_status, is_enrichment, is_review_recovery, has_independent_release, fact_count, metric_count, non_null_metric_count)` and secondary indexes).
- [x] 1.2 Implement incremental `os.scandir` sync (`sync()`): diff `(filename, size_bytes, mtime_ns, st_ino)` against `record_files`, delete removed filenames, parse/upsert only added or modified JSON files (bounded parallel parse for initial cold build + chunked SQLite transaction), and open zero JSON files when unchanged.
- [x] 1.3 Implement self-healing recovery (atomic rebuild on `sqlite3.DatabaseError` or `schema_version` mismatch) and graceful read-only fallback when `output_root` is not writable.

## 2. Targeted O(1) Profile Reads & Indexed Catalog (`research/company_profile/reads.py`)

- [x] 2.1 Add `_validated_records_for_instruments(instrument_ids)` and `_validated_records_for_work_id(work_id)` on `CompanyProfileReadService` to load and strictly Pydantic-validate ONLY the targeted instrument(s)' JSON files via `_CompanyProfileReadIndex`, isolating malformed files identically to `_validated_snapshot()`.
- [x] 2.2 Route `research_profile`, `research_profiles`, scoped `query(instrument_ids=...)`, scoped `export(instrument_ids=...)`, `plan_enrichment`, `plan_review_recovery`, and scoped `_latest_by_instrument` through targeted loading while keeping unscoped full-root `query(())`/`export(())` compatible.
- [x] 2.3 Upgrade `research_profile_index(...)` and `research_profile_catalog()` to serve header metadata directly from `_CompanyProfileReadIndex` without reading JSON bodies, adding optional backwards-compatible filters (`instrument_id`, `exchange`, `review_status`, `fiscal_year`, `latest_only`) and pagination (`limit`, `offset`), plus `ensure_index()` helper for one-shot pre-warming.

## 3. API Route & Publisher Integration

- [x] 3.1 Expose optional backwards-compatible query parameters (`instrument_id`, `exchange`, `review_status`, `fiscal_year`, `latest_only`, `limit`, `offset`) on `GET /research/company/annual-profiles` in `api/company_profile_routes.py` without changing default response schema.
- [x] 3.2 Wire lightweight post-publish index upsert (`upsert_file`) in `research/company_profile/batch_service.py` (`_publish_staged_v3_outputs`) and `research/company_profile/runtime.py` (`CompanyProfileResearchWriter`), and allow `batch_service.find_existing_document_versions()` to read from the shared index when available.

## 4. Verification, Full-Market Benchmark & Closeout

- [x] 4.1 Add offline unit tests covering incremental sync, zero-file-read steady state, corrupt/schema-mismatch self-healing rebuild, read-only fallback, malformed JSON isolation, catalog filtering/pagination, and strict byte/semantic equivalence between indexed reads and full `_validated_snapshot()` across lineage, enrichment, review-recovery, and `independent_research_release` fixtures.
- [x] 4.2 Run existing company-profile read/API/batch regression tests and `ruff check` with zero errors.
- [x] 4.3 Run read-only benchmark against the full-market corpus (`data/research/company_profile_research_v1_20261123`, 11,946 files / 5,224 companies): measure cold index build time, verify warm single-stock `research_profile` and filtered `research_profile_index` <200 ms, 20-stock `research_profiles` <2 s, and verify exact equivalence on sampled stocks against full-snapshot projection.
- [x] 4.4 Perform A-role review, clean temporary test artifacts under `data/QuoteBak`, and commit/push isolated changes.
