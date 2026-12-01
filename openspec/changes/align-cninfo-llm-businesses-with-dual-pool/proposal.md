## Why

After refactoring the common LLM gateway into a quality-first dual-pool architecture (`shared_semantic` with `scorpio:deepseek-flash(6) : deepseek:deepseek-flash(3) : zai:glm-5.3-flash(1)` at 60 concurrency / 65 RPM, and `workpaper_review` with `scorpio:grok-4.7(8) : deepseek:deepseek-flash(1) : scorpio:deepseek-flash(1)` for strict independent review), an audit of all non-company-profile LLM businesses revealed four alignment gaps across the active CNInfo pipelines:

1. **Extraction/verification pool conflation**: `CninfoCorporateActionLlmResolver` sends both Stage 1 document extraction and Stage 2 independent semantic verification to the same logical profile (`semantic_extraction` -> `shared_semantic`), depriving Stage 2 verification of `scorpio:grok-4.7`, routing a portion of verification to `zai:glm-5.3-flash`, and creating high same-source extraction+verification overlap (~36% both hitting `scorpio:deepseek-flash`).
2. **Title classification concurrency inversion & unverified reasoning budget**: Business callers (`config/05_scheduler.json`, `cninfo_announcement_title_llm.py`) configure `title_max_concurrency=50`, yet `corporate_action_title_classification__*` profiles in `config/13_llm.json` are capped at `24/8/8` (40 aggregate, choking at 8 on `zai`/`deepseek`), while any future reasoning-effort downgrade must be gated by a real accuracy holdout to preserve quality-first guarantees.
3. **Underutilized throughput in CNInfo backfill/incremental jobs**: Manual resolution (`a_share_cninfo_corporate_action_llm_resolution`) and incremental (`a_share_cninfo_corporate_action_llm_incremental`) jobs still default to `mode="serial"`, `llm_concurrency=15`, `stage_queue_size=200` (and pipeline ceiling `50`), leaving the 60-concurrency / 65-RPM `shared_semantic` pool underutilized during batch operations.
4. **Incomplete workload/rate-limit observability in announcement-only XDXR triage**: Active daily `cninfo_announcement_xdxr_triage` (`announcement_xdxr_llm_mode="active"`) omits `cninfo_announcement_only_xdxr_triage` from `provider_resources[*].workload_weights` and does not declare an explicit `rate_limit_scope` or optional business RPM cap.

## What Changes

- **Separate CNInfo extraction and independent semantic verification across dual pools**:
  - Add logical route `corporate_action_semantic_verification` in `config/13_llm.json`, routed to the existing `workpaper_review` pool via dedicated concrete profiles (`corporate_action_semantic_verification__scorpio_grok`, `__deepseek`, `__scorpio_deepseek`) with `default_workload: "corporate_action_semantic_verification"`.
  - Extend `CninfoCorporateActionLlmResolver` (`data_sources/cninfo_corporate_action_llm.py`), `DataManager.analyze_cninfo_corporate_action_candidates` (`data_manager.py`), `scheduler/tasks.py`, and `config/05_scheduler.json` to accept and wire `verifier_profile` (defaulting to `"corporate_action_semantic_verification"` in orchestrated entry points while preserving backward-compatible fallback when omitted in direct unit calls).
  - Include distinct verifier route identity in `verification_input_hash`, resume/input identity, and persisted `lineage` (`verifier_source_label`, `verifier_selected_profile`, `verifier_route_fingerprint`).
- **Align title-classification concurrency and quality-gated reasoning tuning**:
  - Raise `corporate_action_title_classification__*` `max_concurrency` in `config/13_llm.json` to `60` (`scorpio_deepseek`), `20` (`deepseek`), and `20` (`zai`), and raise `cninfo_announcement_title_llm.MAX_CONCURRENCY` from `50` to `60`.
  - Define an explicit quality-first holdout gate before any `reasoning_effort` downgrade on `corporate_action_title_classification__*` (zero regression on `relevant`/`possibly_relevant` recall and `event_applicability` accuracy).
- **Align CNInfo async pipeline & scheduler defaults with expanded pool capacity**:
  - Raise `CNINFO_PIPELINE_MAX_LLM_CONCURRENCY` in `data_sources/cninfo_corporate_action_pipeline.py` from `50` to `60` while keeping `document_parse_concurrency <= 8` and `writer_concurrency == 1` SQLite invariants intact.
  - Update `a_share_cninfo_corporate_action_llm_resolution` and `a_share_cninfo_corporate_action_llm_incremental` in `config/05_scheduler.json` to default to `mode="async"`, `llm_concurrency=30`, `stage_queue_size=400` while preserving `dry_run=true` and `manual_only=true` safety gates.
- **Complete workload & rate-limit wiring for announcement-only XDXR triage**:
  - Register `"cninfo_announcement_only_xdxr_triage": 1` in `config/13_llm.json` `provider_resources[*].workload_weights`.
  - Add explicit `rate_limit_scope="cninfo_announcement_only_xdxr_triage"` and optional `requests_per_minute: int = 0` in `data_sources/cninfo_announcement_xdxr_triage.py`, preserving non-bulk reserved-slot admission so daily triage is never starved by large bulk backfills.

## Capabilities

### New Capabilities
- `cninfo-corporate-action-dual-pool-routing`: Independent logical verification routing (`corporate_action_semantic_verification`), title-classification concurrency alignment with quality-gated reasoning holdout, and async pipeline/scheduler capacity alignment for CNInfo corporate-action LLM workflows.

### Modified Capabilities
- `weighted-llm-pool-routing`: Add logical route `corporate_action_semantic_verification` onto pool `workpaper_review`, align `corporate_action_title_classification__*` concurrency caps with provider resources, and register `cninfo_announcement_only_xdxr_triage` in `provider_resources[*].workload_weights`.
- `a-share-announcement-xdxr-triage`: Add explicit `rate_limit_scope` and optional business `requests_per_minute` throttle to announcement-only XDXR triage requests while retaining non-bulk reserved-slot admission.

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
  - `research/company_profile/*` (parallel team boundary; unaffected because `workpaper_review` pool membership/weights stay unchanged)
  - Frozen legacy `business_profile` rollout (`config/business_profile_production_rollout.json`, `enabled=false`)
  - Deterministic evidence gates, auto-promotion thresholds, `document_parse <= 8`, and `sqlite_writer == 1` invariants.
