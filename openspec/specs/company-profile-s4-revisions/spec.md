# company-profile-s4-revisions Specification

## Purpose
TBD - created by archiving change add-company-profile-s4-revisions-and-evolution. Update Purpose after archive.
## Requirements
### Requirement: Deterministic same-year PDF section diff, OCR guard, and companion notice deduplication
The system SHALL provide a deterministic, 0-LLM revision planner (`research/company_profile/revision_diff.py`) that consolidates the prior effective same-report reading chain (`workpaper_enrichment`, `workpaper_review_recovery`, `independent_research_release`), deduplicates companion correction notices, checks OCR and unread restatement guards, and computes normalized section-level text diffs and physical span re-anchoring plans between predecessor and replacement annual report PDFs.

#### Scenario: Zero-text-change replacement in read scope routes to Mode R0
- **WHEN** a replacement annual report PDF (`variant="correction"`, non-OCR native text) shifts physical page numbers or alters only unread cover/appendix/formatting sections while every prior read section has zero text/digit changes, every prior `WorkpaperEvidence` span uniquely re-anchors, and no unread heading signals a major restatement
- **THEN** the planner assigns `recommended_mode="R0"` and `revision_diff_scope="outside_reading_scope"` with zero LLM calls

#### Scenario: OCR-scanned replacement PDF is strictly blocked from Mode R0
- **WHEN** a replacement annual report PDF relies on OCR recovery (`ocr_recovered=True` or any target page extracted via OCR)
- **THEN** the planner blocks `Mode R0` with `r0_blocked_reason="ocr_scan_revision"` and escalates to `Mode F1`

#### Scenario: Companion correction notice is absorbed by same-day or subsequent full replacement
- **WHEN** an instrument publishes both a full replacement PDF and a `更正公告` / `补充公告` for the same `(instrument_id, fiscal_year)` within the companion window (`replacement.published_at >= notice.published_at - 1 day`)
- **THEN** the notice is classified as `companion_notice_absorbed_by_full_revision`, never triggers duplicate S4b addendum execution, and may only serve as an auxiliary hint while full-PDF section diff remains authoritative

#### Scenario: Unread restatement heading or partial section edits escalate from R0 to R1 or F1
- **WHEN** a replacement PDF introduces a new unread heading containing restatement markers (e.g., `会计差错更正` / `重大更正` / `重述`), or alters text affecting `<= 30%` of consolidated prior facts without core structural restatement
- **THEN** the planner escalates to `Mode R1` (`revision_diff_scope="targeted_sections"`), and when affected facts exceed `30%`, core business structure is restated, or span re-anchoring fails broadly, it escalates to `Mode F1`

### Requirement: Mode R0 0-LLM deterministic coordinate re-anchoring
The system SHALL execute `Mode R0` (`research/company_profile/revision_executor.py`) with zero LLM calls to emit a single consolidated immutable `CompanyProfileRuntimeRecordV3` bound to the replacement report's `document_version` and `published_at`, passing strict byte-level page verification (`page_text[start:end] == quote`) and preserving verified review and `UseReview` states.

#### Scenario: Mode R0 re-anchors spans, preserves review state and UseReview, and records lineage
- **WHEN** `Mode R0` runs on a consolidated prior reviewed snapshot (including any same-report enrichment records) and a non-OCR replacement PDF with shifted pages but identical read-section text
- **THEN** zero LLM calls occur, the resulting V3 workpaper passes `validate_pages(new_pages)` with 100% byte-level accuracy, all existing `WorkpaperUseReview` decisions are conservatively inherited with valid `fact_sha256` bindings, `project_workpaper_delivery()` retains every prior `"reviewed"` / `"limited"` / `"withheld"` status, and `processing_identity` records `update_metadata` (`actual_update_mode="R0"`, `generation_mode="revision_reanchored"`), `lineage` (`same_period_predecessor_work_id`, `absorbed_predecessor_work_ids`, `asset_decision_id`, `skipped_intermediate_versions`), and pre-reanchor provenance

#### Scenario: Mode R0 escalates automatically to Mode R1 on any span re-anchoring failure
- **WHEN** even a single prior `WorkpaperEvidence` span fails exact/whitespace-normalized unique re-anchoring or its surrounding context hash changed
- **THEN** `Mode R0` fails safely without persisting a corrupted snapshot and automatically escalates upward to `Mode R1` (recording `escalated_from="R0"`)

### Requirement: Mode R1 targeted same-year patching for S4a-1 partial revisions and S4b standalone correction notices
The system SHALL execute `Mode R1` (`research/company_profile/revision_executor.py`) to patch ONLY facts affected by changed sections (S4a-1) or by a standalone correction notice (`addendum_sources`, S4b), preserving unaffected facts verbatim with conservatively inherited `UseReview` decisions and running targeted local source review and final verification on every patched or added fact.

#### Scenario: S4a-1 partial revision updates affected facts and preserves unaffected facts and UseReview
- **WHEN** a full replacement PDF alters a subset of facts (`<= 30%`) and `Mode R1` executes with a `SemanticProvider`
- **THEN** unaffected facts retain exact prior prose/metrics with re-anchored replacement coordinates and conservatively inherited `WorkpaperUseReview` decisions, affected facts undergo targeted `update`/`add`/`withdraw` plus local source review and verification, any `UseReview` decision on a modified fact is flagged for re-review rather than silently dropped or misbound, and upward escalation to `Mode F1` occurs if validation fails or affected scope exceeds threshold

#### Scenario: S4b standalone correction notice binds addendum_sources with isolated work_id
- **WHEN** an instrument has a standalone `correction_notice_without_full_replacement` with local PDF text that impacts core profile facts or metrics (and is not absorbed by a full replacement)
- **THEN** `Mode R1` keeps the original full annual report as `report`, attaches `addendum_sources` on the workpaper and `processing_identity`, tags new/updated notice citations with `evidence_source_kind="correction_addendum"` verified against notice pages, computes a distinct `work_id` via `versioned_work_identity_hash(..., addendum_hashes=...)` so the original V3 JSON is never overwritten, and updates `effective_knowledge_date = max(report.published_at, addendum.published_at)`

#### Scenario: Standalone correction notice with non-profile edits or absent local PDF degrades cleanly
- **WHEN** a standalone correction notice only fixes non-profile boilerplate (e.g., director bio, typography, signature page) or its attachment PDF is not available locally on disk
- **THEN** the system records `no_profile_impact` (for non-profile boilerplate) or `pending_pdf_acquisition` (when PDF is absent locally), emits zero new V3 snapshots, and performs zero unapproved network downloads

### Requirement: S4c jump tracking, S4d retroactive prior-year isolation, and batch `revisions_only` strategy
The system SHALL record skipped intermediate asset versions for multi-revision jumps (`S4c`), isolate retroactive prior-year revisions (`S4d`) so they never downgrade a newer fiscal year's default profile, and expose `update_strategy="revisions_only"` plus `include_correction_notices` and `include_prior_year_revisions` on `run_company_profile_annual_batch` while preserving `manual_only=true`.

#### Scenario: Retroactive prior-year revision leaves newer fiscal year as default active view
- **WHEN** an instrument already has a reviewed FY2025 profile and receives an S4d replacement PDF for FY2024
- **THEN** the revision updates only FY2024 (emitting a FY2024 `same_year_revision` evolution record), default `research_profile(instrument_id)` continues returning FY2025, and `research_profile(instrument_id, fiscal_year=2024)` returns the revised FY2024 snapshot

#### Scenario: Batch `revisions_only` routes pending same-year revisions through R0/R1/F1 without touching current stocks
- **WHEN** `run_company_profile_annual_batch(fiscal_year=2025, update_strategy="revisions_only")` is invoked
- **THEN** only stocks with an unprofiled replacement `content_hash` or pending standalone correction notice (and optional prior-year revisions when `include_prior_year_revisions=True`) are processed, `R0` candidates complete with 0 LLM calls, already-current stocks are skipped, and `company_profile_annual_batch_sync` remains strictly `manual_only=true`

