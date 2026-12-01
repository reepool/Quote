## Why

After refactoring the common LLM gateway into a quality-first dual-pool architecture (`shared_semantic` with `scorpio:deepseek-flash(6) : deepseek:deepseek-flash(3) : zai:glm-5.3-flash(1)` at 60 concurrency / 65 RPM, and `workpaper_review` with `scorpio:grok-4.7(8) : deepseek:deepseek-flash(1) : scorpio:deepseek-flash(1)` at 20 concurrency for strict independent review), an audit of all non-company-profile LLM businesses revealed four alignment gaps across the active CNInfo pipelines:

1. **Extraction/verification pool conflation**: `CninfoCorporateActionLlmResolver` sends both Stage 1 document extraction and Stage 2 independent semantic verification to the same logical profile (`semantic_extraction` -> `shared_semantic`), depriving Stage 2 verification of `scorpio:grok-4.7`, routing a portion of verification to `zai:glm-5.3-flash`, and creating high same-source extraction+verification overlap (~36% both hitting `scorpio:deepseek-flash`). Sharing a single `rate_limit_scope` and raw business RPM across two pools with different minimum provider RPMs (`shared_semantic` min `15` vs `workpaper_review` `scorpio:grok` `10`) would also trigger `LlmConfigurationError` on Stage 2 whenever `llm_requests_per_minute` is set between `11` and `15`.
2. **Title classification concurrency inversion & unverified reasoning budget**: Business callers (`config/05_scheduler.json`, `data_manager.py`, `cninfo_announcement_title_llm.py`) configure `title_max_concurrency=50` (and `data_manager.py` hardcodes 4 clamps at `50`), yet `corporate_action_title_classification__*` profiles in `config/13_llm.json` are capped at `24/8/8` (40 aggregate, choking at 8 on `zai`/`deepseek`). Meanwhile `corporate_action_title_classification__zai` is currently set to `reasoning_effort="medium"` without a title-classification holdout, inconsistent with our quality-first rule that any reasoning-effort downgrade must first pass a real holdout evaluation.
3. **Underutilized throughput in CNInfo backfill/governance/incremental jobs**: Manual resolution (`a_share_cninfo_corporate_action_llm_resolution`), full-market resolution governance (`a_share_cninfo_corporate_action_resolution_governance`), and scheduled incremental (`a_share_cninfo_corporate_action_llm_incremental`) jobs still default to `mode="serial"`, `llm_concurrency=15`, `stage_queue_size=200` (and pipeline ceiling `50`), leaving `shared_semantic` underutilized.
4. **Incomplete workload/rate-limit observability in announcement-only XDXR triage**: Active daily `cninfo_announcement_xdxr_triage` (`announcement_xdxr_llm_mode="active"`) omits `cninfo_announcement_only_xdxr_triage` from `provider_resources[*].workload_weights` and does not declare an explicit `rate_limit_scope` or optional end-to-end business RPM cap.

## What Changes

- **Separate CNInfo extraction and independent semantic verification across dual pools**:
  - Add logical route `corporate_action_semantic_verification` in `config/13_llm.json`, routed to the existing `workpaper_review` pool via dedicated concrete profiles (`corporate_action_semantic_verification__scorpio_grok`, `__deepseek`, `__scorpio_deepseek`) with `default_workload: "corporate_action_semantic_verification"`. Keep `pools.workpaper_review.total_concurrency = 20`, `8:1:1` weights, member set, and provider limits unchanged so `route_fingerprint("workpaper_review")` remains bit-for-bit stable for the parallel company-profile team.
  - Extend `CninfoCorporateActionLlmResolver` (`data_sources/cninfo_corporate_action_llm.py`), `DataManager` (`analyze_cninfo_corporate_action_candidates`, `govern_cninfo_corporate_action_resolutions`, `maintain_a_share_cninfo_primary_factors`, and daily anomaly governance wrappers in `data_manager.py`), `scheduler/tasks.py`, and `config/05_scheduler.json` (`verifier_profile` on `llm_resolution`, `resolution_governance`, `llm_incremental`, and `anomaly_llm_verifier_profile` on `a_share_cninfo_corporate_action_daily_sync`) to accept and wire the verification route (defaulting to `"corporate_action_semantic_verification"` in orchestrated entry points while preserving backward-compatible fallback when omitted in direct unit calls).
  - Decouple Stage 2 `rate_limit_scope` (`"cninfo_corporate_action_semantic_verification"`) and safely clamp Stage 2 positive business RPM against the minimum positive backing provider/profile RPM of the verifier route (`10` on `scorpio:grok`, NOT the pool sum `60`) so `11..15` business RPM overrides never trigger `LlmConfigurationError`.
  - Unify `input_hash` computation into a single helper shared by `input_hash_for_parser` and `analyze()`, and include distinct verifier route identity in `verification_input_hash`, unified `input_hash`, and persisted `lineage` (`verifier_source_label`, `verifier_selected_profile`, `verifier_route_fingerprint`).
- **Align title-classification concurrency and enforce quality-first reasoning holdout**:
  - Raise `corporate_action_title_classification__*` `max_concurrency` in `config/13_llm.json` to `60` (`scorpio_deepseek`), `20` (`deepseek`), and `20` (`zai`); restore `corporate_action_title_classification__zai` to `reasoning_effort: "high"` with lengthened timeouts (`attempt_timeout_seconds: 540`, `timeout_seconds: 1800`, `queue_timeout_seconds: 1200`) pending a passing title-classification holdout.
  - Raise `CninfoAnnouncementTitleClassifier.MAX_CONCURRENCY` from `50` to `60` and update all 4 hardcoded `min(..., 50)` clamps in `data_manager.py` to reference `CninfoAnnouncementTitleClassifier.MAX_CONCURRENCY`.
  - Gate any future `reasoning_effort` downgrade on `corporate_action_title_classification__*` behind an offline/holdout accuracy evaluation proving zero regression in `relevant`/`possibly_relevant` recall and `event_applicability` accuracy.
- **Align CNInfo async pipeline & scheduler defaults with expanded pool capacity**:
  - Raise `CNINFO_PIPELINE_MAX_LLM_CONCURRENCY` in `data_sources/cninfo_corporate_action_pipeline.py` from `50` to `60` while keeping `document_parse_concurrency <= 8` and `writer_concurrency == 1` SQLite invariants intact.
  - Update `a_share_cninfo_corporate_action_llm_resolution`, `a_share_cninfo_corporate_action_resolution_governance`, and `a_share_cninfo_corporate_action_llm_incremental` in `config/05_scheduler.json` to default to `mode="async"`, `llm_concurrency=30`, `stage_queue_size=400` while preserving each job's exact safety gates (`llm_resolution` & `resolution_governance`: `enabled=true, manual_only=true, dry_run=true`; `llm_incremental`: `enabled=false, manual_only=false, dry_run=true`).
- **Complete workload & rate-limit wiring for announcement-only XDXR triage**:
  - Register `"cninfo_announcement_only_xdxr_triage": 1` in `config/13_llm.json` `provider_resources[*].workload_weights`.
  - Add explicit `rate_limit_scope="cninfo_announcement_only_xdxr_triage"` and optional `requests_per_minute: int = 0` in `AnnouncementXdxrTriageConfig` and `CninfoAnnouncementXdxrClassifier` (`data_sources/cninfo_announcement_xdxr_triage.py`), wired end-to-end from `config/05_scheduler.json` (`announcement_xdxr_llm_requests_per_minute: 0`) -> `scheduler/tasks.py` -> `data_manager.py`, preserving non-bulk reserved-slot admission.

## Capabilities

### New Capabilities
- `cninfo-corporate-action-dual-pool-routing`: Independent logical verification routing (`corporate_action_semantic_verification`) with safe cross-pool RPM/scope handling, title-classification concurrency alignment with quality-first reasoning holdout, and async pipeline/scheduler capacity alignment for CNInfo corporate-action LLM workflows.

### Modified Capabilities
- `weighted-llm-pool-routing`: Add logical route `corporate_action_semantic_verification` onto pool `workpaper_review` (keeping `total_concurrency = 20` and `route_fingerprint("workpaper_review")` completely unchanged), align `corporate_action_title_classification__*` concurrency caps and `zai` quality-first `reasoning_effort`, and register `cninfo_announcement_only_xdxr_triage` in `provider_resources[*].workload_weights`.
- `a-share-announcement-xdxr-triage`: Add explicit `rate_limit_scope` and end-to-end optional business `requests_per_minute` throttle to announcement-only XDXR triage requests (`CninfoAnnouncementXdxrClassifier`) while retaining non-bulk reserved-slot admission.

## Impact

- **Affected code & config (implementation phase)**:
  - `config/13_llm.json`
  - `config/05_scheduler.json`
  - `data_sources/cninfo_corporate_action_llm.py`
  - `data_sources/cninfo_corporate_action_pipeline.py`
  - `data_sources/cninfo_announcement_title_llm.py`
  - `data_sources/cninfo_announcement_xdxr_triage.py`
  - `data_manager.py`
  - `scheduler/tasks.py`
  - `docs/development/common_llm_gateway_usage.md`
  - `tests/unit/test_utils/test_llm_routing_config.py`, `tests/unit/test_scheduler_cninfo_corporate_action_llm.py`, `tests/unit/test_data_sources/test_cninfo_*`
- **Explicitly untouched**:
  - `research/company_profile/*` and `route_fingerprint("workpaper_review")` (parallel team boundary; `workpaper_review` pool `total_concurrency=20`, membership, `8:1:1` weights, and `scorpio:grok` limits stay unchanged)
  - Frozen legacy `business_profile` rollout (`config/business_profile_production_rollout.json`, `enabled=false`)
  - Deterministic evidence gates, auto-promotion thresholds, `document_parse <= 8`, and `sqlite_writer == 1` invariants.
