## Context

The authoritative 2025 full-market company-profile research root (`data/research/company_profile_research_v1_20261123/company_profile_common_core.v1/`) now stores **11,946 immutable V3 JSON files totaling 4.4 GB** across **5,224 reviewed A-share companies** (`181,561+` facts, `201,346+` metrics, `98.26%` computable non-null metrics).

Current read architecture in `research/company_profile/reads.py` and `api/company_profile_routes.py`:
- `CompanyProfileReadService._validated_snapshot()` scans every `*.json` file in `namespace_root`, computes SHA-256, runs full strict Pydantic `TypeAdapter.validate_json`, and returns `record.model_copy(deep=True)` for all valid records.
- `api/company_profile_routes.py` explicitly calls `reader.release_retained_validation()` + `release_native_heap()` in a `finally:` block after every HTTP request to avoid holding multi-GB Pydantic graphs in process RAM.
- Consequently, every single-stock `GET /research/company/{instrument_id}/annual-profile`, batch `POST /research/company/annual-profiles/query`, or catalog `GET /research/company/annual-profiles` re-reads and re-validates all 4.4 GB / 11,946 files from disk, causing multi-minute latency and multi-GB peak RSS spikes.

Governance constraints (`docs/development/project_development_governance.md`, `AGENTS.md §10.2`):
- Single authoritative read owner (`CompanyProfileReadService` in `research/company_profile/reads.py`).
- Immutable V3 JSON files in `company_profile_common_core.v1/*.json` remain the sole source of truth.
- Zero changes to financial time semantics, lineage/enrichment/review-recovery projection semantics, or `production_authorization = "not_authorized"`.
- Zero new external infrastructure dependencies (use Python stdlib `sqlite3`).

## Goals / Non-Goals

**Goals:**
- Single-stock detail read (`GET /research/company/{instrument_id}/annual-profile`, `reader.research_profile(id)`, `reader.query([id])`) completes in **<100 ms** warm (and <500 ms after incremental refresh) with **<150 MB** peak RSS across 5,224+ companies / 11,946+ files.
- Batch read (`POST /research/company/annual-profiles/query` for 1–100 stocks) completes in **<1 s** for 20 stocks and **<3 s** for 100 stocks by validating only the requested stocks' JSON files.
- Catalog/index listing (`GET /research/company/annual-profiles`, `reader.research_profile_index()`, `reader.research_profile_catalog()`) completes in **<100 ms** directly from SQLite metadata, supporting optional backwards-compatible filtering (`instrument_id`, `exchange`, `review_status`, `fiscal_year`) and pagination (`limit`, `offset`).
- Preserve **100% exact projection equivalence** against full-snapshot reads across all existing unit tests, including `predecessor_lineage`, `workpaper_enrichment`, `workpaper_review_recovery`, `independent_research_release`, malformed JSON isolation, and `work_id` / `processing_identity` filtering.
- Keep index self-healing and zero-maintenance: automatic incremental sync by directory `os.scandir` `(filename, size, mtime_ns)`, automatic full rebuild on missing/corrupt/schema-mismatched index, and graceful read-only fallback if `output_root` is mounted read-only.

**Non-Goals:**
- Replacing V3 JSON files as source of truth or migrating workpaper fact bodies into relational tables (no second source of truth).
- Full-text search engine, vector search, or cross-company fact-level SQL warehouse (can be layered later once read latency is solved).
- Changing LLM extraction, review policies, `production_authorization`, or annual-update (Phase 2) workflows.
- Rewriting `data/research.db` or adding background daemons/watchers to maintain the index.

## Decisions

### Decision 1: Per-root derived SQLite index (`<output_root>/company_profile_read_index.sqlite3`)
- **Choice**: Store a single derived SQLite file (WAL mode, `busy_timeout=5000`) directly inside `output_root` (`output_root / "company_profile_read_index.sqlite3"`), owned by a cohesive internal helper (`_CompanyProfileReadIndex`) inside `research/company_profile/reads.py`.
- **Schema (`schema_version = 1`)**:
  - `meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)`: stores `schema_version`, `namespace`, `last_synced_at`.
  - `record_files`:
    - `filename TEXT PRIMARY KEY` (basename inside `company_profile_common_core.v1/`)
    - `size_bytes INTEGER NOT NULL`
    - `mtime_ns INTEGER NOT NULL`
    - `source_sha256 TEXT NOT NULL`
    - `parse_status TEXT NOT NULL` (`'valid_header'` | `'malformed'` | `'non_v3'`)
    - `schema_version TEXT`
    - `work_id TEXT`
    - `instrument_id TEXT`
    - `exchange TEXT` (`SH` | `SZ` | `BJ` | derived suffix)
    - `report_period TEXT`
    - `fiscal_year INTEGER`
    - `document_type TEXT`
    - `document_version TEXT`
    - `review_status TEXT` (`NULL` | `'completed'` | `'completed_with_open_findings'` | `'incomplete'` | `'failed'`)
    - `is_enrichment INTEGER NOT NULL DEFAULT 0`
    - `is_review_recovery INTEGER NOT NULL DEFAULT 0`
    - `has_independent_release INTEGER NOT NULL DEFAULT 0`
    - `fact_count INTEGER NOT NULL DEFAULT 0`
    - `metric_count INTEGER NOT NULL DEFAULT 0`
    - `non_null_metric_count INTEGER NOT NULL DEFAULT 0`
  - Secondary indexes:
    - `idx_record_files_instrument ON record_files(instrument_id)`
    - `idx_record_files_work_id ON record_files(work_id)`
    - `idx_record_files_review_filter ON record_files(parse_status, review_status, exchange, fiscal_year, instrument_id)`
- **Rationale**:
  - Keeping the index inside `output_root` automatically isolates production (`company_profile_research_v1_20261123`), staging (`comp_dir/staged_output`), and pytest `tmp_path` fixtures with zero cross-root state leaks.
  - Indexing `filename` + `size_bytes` + `mtime_ns` lets steady-state incremental sync perform a single `os.scandir(namespace_root)` (~5–15 ms for 12,000 files on Linux page cache) and read **0 JSON bytes** when unchanged!
- **Alternatives considered**:
  - *In-memory process cache without disk index*: Rejected because cold start on 11,946 files takes >30 s + GBs of RAM, and `api/company_profile_routes.py` intentionally avoids pinning multi-GB Pydantic graphs in RAM; also fails to help CLI/script/worker processes.
  - *Storing index in `data/research.db`*: Rejected because `CompanyProfileReadService` operates on arbitrary `output_root` paths (tests, staging, isolated snapshots) and must never write to `data/research.db`.

### Decision 2: Targeted per-instrument Pydantic validation instead of full-directory `_validated_snapshot()`
- **Choice**: Add `_validated_records_for_instruments(instrument_ids)` and `_validated_records_for_work_id(work_id)` on `CompanyProfileReadService`:
  1. Sync index incrementally (`_ensure_index_synced()`).
  2. Query `record_files` for all filenames where `instrument_id IN (...)` (for `work_id`, look up its `instrument_id` first, then load all files for that `instrument_id` so full lineage/enrichment/review-recovery chains are always intact!).
  3. Read and strictly Pydantic-validate (`_RUNTIME_ADAPTER.validate_json(raw)`) **only those 1–3 files per requested instrument** (ignoring any file whose Pydantic validation raises `ValueError`, preserving exact malformed-file isolation).
  4. Feed those validated records directly into the **existing** `_latest_by_instrument(records=...)`, `_research_profile(instrument_id, records=...)`, `_research_profile_from_record(root, records=...)`, `plan_enrichment`, and `plan_review_recovery` logic.
- **Rationale**:
  - Every lineage link (`predecessor_lineage`, `workpaper_enrichment`, `workpaper_review_recovery`, `independent_research_release`) is strictly **same-instrument** (`successor.report == root.report`). Therefore, loading all files belonging to the target `instrument_id` is mathematically guaranteed to produce **100% identical** output to loading all 11,946 files across the entire market!
  - Zero duplication of business/projection rules.
- **Fallback for unscoped full-root calls**:
  - When a caller explicitly invokes unscoped `query(instrument_ids=())` or `export(instrument_ids=())` across the entire root, preserve existing behavior (full scan) without breaking any legacy callers.

### Decision 3: Incremental index sync + write-through hook + read-only fallback
- **Choice**:
  - On read, `_ensure_index_synced()` acquires a per-reader lock, runs `os.scandir(namespace_root)` to get `{filename: (size_bytes, mtime_ns)}`, diffs against `record_files`, deletes rows for removed files, and parses/upserts ONLY added or modified files (for first-time cold build of 11,946 files, uses bounded `ThreadPoolExecutor` / chunked SQLite transaction so initial index build completes in ~10–15 s once and persists to disk forever).
  - `CompanyProfileResearchWriter` and `batch_service._publish_staged_v3_outputs` optionally call `reader_index.upsert_file(path)` after atomic `os.replace`, keeping the index hot immediately after writes.
  - If `output_root` is read-only or SQLite write fails with `PermissionError`/`OperationalError(readonly)`, log a warning and fall back transparently to targeted/legacy read without failing the request.
- **Concurrency safety**:
  - SQLite WAL mode + `BEGIN IMMEDIATE` write transactions + `busy_timeout=5000` allow concurrent FastAPI readers and Telegram batch publishers to coexist safely without `database is locked`.

### Decision 4: Backwards-compatible catalog filtering & pagination on `GET /research/company/annual-profiles`
- **Choice**:
  - `research_profile_index(...)` accepts optional keyword arguments: `instrument_id: str | None = None`, `exchange: str | None = None`, `review_status: str | None = None`, `fiscal_year: int | None = None`, `latest_only: bool = False`, `limit: int | None = None`, `offset: int = 0`.
  - When called with no arguments (existing contract), returns the exact existing schema (`schema_version`, `state`, `total`, `profiles`, `coverage_assessment`, `full_report_completeness`, `research_only`, `production_authorization`) sorted by filename/record order.
  - When `limit`/`offset`/filters are supplied on `GET /research/company/annual-profiles`, `total` reflects the total matching count (before pagination) and `profiles` returns the requested page, with optional `returned`, `limit`, `offset` metadata keys only when paginated or filtered—keeping zero breaking changes for existing clients.
  - In `api/company_profile_routes.py`, single-stock and batch routes no longer build a 12,000-file retained snapshot, so peak memory stays flat (<150 MB) and response latency drops from minutes to milliseconds.

## Risks / Trade-offs

- **[Risk] First-time cold index build on 11,946 existing JSON files (4.4 GB) takes ~10–25 seconds on the very first read** → **Mitigation**: Provide a one-line CLI / helper `CompanyProfileReadService(root).ensure_index()` to pre-warm the index once before/during deployment, and execute cold build inside `asyncio.to_thread` with chunked commits so the FastAPI event loop stays responsive.
- **[Risk] Index file corruption or stale schema after code upgrades** → **Mitigation**: Store `schema_version` in `meta` table; on `sqlite3.DatabaseError` or schema mismatch, atomically recreate a fresh index file via temp path + `os.replace` from the immutable JSON source-of-truth files.
- **[Risk] Subtle lineage edge case where a malformed JSON file has an unreadable header vs Pydantic failure** → **Mitigation**: Any file with valid JSON header and matching `instrument_id` is still passed through strict `_RUNTIME_ADAPTER.validate_json` on detail/batch read; invalid records are silently isolated exactly as in `_validated_snapshot()`. Dedicated equivalence tests compare indexed vs full-snapshot results across valid, enriched, review-recovered, released, and malformed fixtures.
- **[Risk] External file modification preserving identical `(size, mtime_ns)` within the same tick** → **Mitigation**: Atomic publisher always replaces via temp file + `os.replace` (producing a new inode/mtime); tests that overwrite in place can either touch mtime or we also track `inode` (`st_ino`) alongside `(size_bytes, mtime_ns)` for rock-solid change detection!

## Migration Plan

1. Implement `_CompanyProfileReadIndex` and targeted loading inside `research/company_profile/reads.py`.
2. Wire optional filter/pagination params in `api/company_profile_routes.py` and post-publish index upsert in `research/company_profile/batch_service.py` (and optionally `runtime.py`).
3. Run full offline unit/equivalence tests + live read-only benchmark against `/home/python/Quote/data/research/company_profile_research_v1_20261123` (11,946 files) verifying cold build time, warm `<100 ms` detail/index latency, and exact equivalence on sampled stocks against full-snapshot output.
4. Pre-warm `<live_root>/company_profile_read_index.sqlite3` once after deployment; rollback is trivial—delete `company_profile_read_index.sqlite3` and revert code with zero impact on any V3 JSON file.

## Open Questions

- None blocking implementation. (Future Phase 2 annual-update diffing and cross-company fact/industry search can build directly on top of this same read owner without changing the V3 JSON storage format.)
