## Context

The common LLM gateway (`config/13_llm.json`, `utils/llm/`) now operates a quality-first dual-pool topology:
- **`shared_semantic`** (`total_concurrency=60`, `queue_size=500`, aggregate `65 RPM`, min member RPM `15`): `scorpio:deepseek-flash(6) : deepseek:deepseek-flash(3) : zai:glm-5.3-flash(1)` for extraction and classification.
- **`workpaper_review`** (currently `total_concurrency=20`, `queue_size=300`, min member RPM `10`, backing member capacities `10 + 20 + 60 = 90`): `scorpio:grok-4.7(8) : deepseek:deepseek-flash(1) : scorpio:deepseek-flash(1)` for strict independent review (excluding `zai:glm-5.3-flash`).

Outside the company-profile module (which is developed in parallel), the Quote repository has three active production LLM workflows—all in the CNInfo corporate-action domain, orchestrated across four CNInfo scheduler jobs (`a_share_cninfo_daily_incremental`, `a_share_cninfo_corporate_action_llm_resolution`, `a_share_cninfo_corporate_action_resolution_governance`, `a_share_cninfo_corporate_action_llm_incremental`) plus discovery (`a_share_cninfo_corporate_action_candidate_discovery`):
1. **CNInfo announcement title classification** (`data_sources/cninfo_announcement_title_llm.py`, logical profile `corporate_action_title_classification`)
2. **CNInfo corporate-action extraction + independent semantic verification** (`data_sources/cninfo_corporate_action_llm.py`, `data_sources/cninfo_corporate_action_pipeline.py`, currently sending both stages to `semantic_extraction`)
3. **CNInfo announcement-only XDXR triage** (`data_sources/cninfo_announcement_xdxr_triage.py`, active in daily incremental runs via `semantic_extraction`)

Legacy `business_profile` semantic production (`config/business_profile_production_rollout.json`) is frozen (`enabled=false`) and explicitly out of scope.

## Goals / Non-Goals

**Goals:**
- Decouple CNInfo corporate-action Stage 2 independent semantic verification from Stage 1 extraction by routing Stage 2 through a new logical route `corporate_action_semantic_verification` backed by `workpaper_review` (raising `workpaper_review.total_concurrency` from `20` to `30` to avoid pool-layer starvation between CNInfo bulk verification and company-profile reviews), with separate Stage 2 `rate_limit_scope` and safe cross-pool RPM clamping.
- Remove both the local profile concurrency bottleneck (`24/8/8` vs caller `50`) on `corporate_action_title_classification__*` and the 4 hardcoded `min(..., 50)` clamps in `data_manager.py`, while restoring `corporate_action_title_classification__zai` to `reasoning_effort="high"` so all active title-classification profiles obey the quality-first holdout gate.
- Align CNInfo manual resolution, resolution governance, and incremental pipeline defaults (`config/05_scheduler.json`, `cninfo_corporate_action_pipeline.py`) to `async` execution (`llm_concurrency=30`, ceiling `60`, `stage_queue_size=400`) while keeping each job's existing execution safety gates, `document_parse <= 8`, and `writer_concurrency == 1`.
- Complete workload registration and end-to-end `rate_limit_scope` / optional RPM throttling for active daily `cninfo_announcement_xdxr_triage`.

**Non-Goals:**
- Modifying `research/company_profile/*` or changing `workpaper_review` pool membership, `8:1:1` weights, or provider resource limits.
- Creating a third physical LLM pool (reusing `workpaper_review` keeps circuit-breakers and quota accounting unified).
- Altering deterministic evidence gates, auto-promotion thresholds, or financial/temporal correctness rules in CNInfo corporate-action resolution.
- Re-enabling or updating the frozen legacy `business_profile` rollout.

## Decisions

### Decision 1: Reuse `workpaper_review` pool via dedicated route `corporate_action_semantic_verification` and raise pool `total_concurrency` to `30`
- **Choice**: Add route `corporate_action_semantic_verification` pointing to `pool: "workpaper_review"`, with dedicated concrete profiles (`corporate_action_semantic_verification__scorpio_grok`, `__deepseek`, `__scorpio_deepseek`) carrying `default_workload: "corporate_action_semantic_verification"` (already registered in `provider_resources[*].workload_weights`). Raise `pools.workpaper_review.total_concurrency` from `20` to `30` (backing member capacity sum is `90`, and `scorpio:grok` retains its `10` hard concurrency / `8` bulk + `2` reserved split).
- **Rationale**: Reusing `workpaper_review` avoids duplicating circuit-breaker state for the same three reviewer models, while raising `total_concurrency` to `30` ensures a 30-worker CNInfo bulk batch does not saturate all pool slots before reaching provider-level `reserved_concurrency` protection for concurrent company-profile reviews.
- **Alternative considered**: Leaving `workpaper_review.total_concurrency` at `20`. Rejected because pool semaphore admission runs before provider `reserved_concurrency`, so 30 CNInfo `bulk=True` coroutines could force concurrent company-profile reviews into pool-level queueing.

### Decision 2: Backward-compatible `verifier_profile`, unified `input_hash`, and cross-pool safe RPM / `rate_limit_scope`
- **Choice**:
  - Add optional `verifier_profile: Optional[str] = None`, `verifier_model_identity: Optional[str] = None`, and `verifier_requests_per_minute: Optional[int] = None` to `CninfoCorporateActionLlmResolver.__init__`. When `verifier_profile` is omitted (or equal to `profile`), `self.verifier_profile = self.profile` and `input_hash` preserves its exact legacy structure so direct callers and unit tests remain backward compatible. When distinct (`verifier_profile="corporate_action_semantic_verification"` in orchestrated `DataManager` / scheduler calls), `input_hash` appends `verifier_profile` and `verifier_model_identity`.
  - Unify `input_hash` construction into one shared helper method called by both `input_hash_for_parser(...)` and `analyze(...)` (eliminating the current inline duplicate hash in `analyze()` at `cninfo_corporate_action_llm.py:3319-3329` so resume checks and persisted `analysis_key` can never diverge).
  - Use a dedicated `rate_limit_scope="cninfo_corporate_action_semantic_verification"` on Stage 2 `LlmRequest` when `verifier_profile != profile` (or unconditionally on Stage 2) and clamp Stage 2 positive business RPM to `min(business_rpm, verifier_min_provider_rpm)` in `DataManager` before constructing the resolver.
- **Rationale**: `LlmClient._resolve_business_rpm` (`utils/llm/client.py:1559-1570`) fails closed with non-failover `LlmConfigurationError` if `request.requests_per_minute > min(provider_rpm)` (`10` on `scorpio:grok`), and `ProfileLimiterRegistry.get_shared` raises `LlmConfigurationError` if two requests pass different positive RPM values under the same `rate_limit_scope`. Decoupling Stage 2 scope and auto-clamping Stage 2 RPM avoids any configuration crash when an operator configures `pipeline.llm_requests_per_minute` in `11..15` (valid on `shared_semantic`), without requiring extra operator config knobs.
- **Fail-closed contract**: When `profile` is enabled but `verifier_profile` is unknown or disabled in `DataManager.analyze_cninfo_corporate_action_candidates`, stop before dispatching LLM calls, return `status="partial"` (when `batch` is non-empty), `counts["llm_disabled"] = len(batch)`, and record explicit diagnostic metadata (`parameters["verifier_profile_enabled"] = False` and error code `"verifier_profile_disabled"` in `errors` / warning log).

### Decision 3: Quality-first baseline (`reasoning_effort="high"`) for ALL active title-classification profiles + full 60-concurrency alignment
- **Choice**: Align `corporate_action_title_classification__*` `max_concurrency` to `60/20/20`, raise `CninfoAnnouncementTitleClassifier.MAX_CONCURRENCY` from `50` to `60`, and update all 4 hardcoded `min(int(title_max_concurrency), 50)` clamps in `data_manager.py` (`30769`, `31545`, `33878`, `34106`) to use `CninfoAnnouncementTitleClassifier.MAX_CONCURRENCY`. Simultaneously restore `corporate_action_title_classification__zai` from `"medium"` to `"high"` (with `attempt_timeout_seconds: 540`, `timeout_seconds: 1800`, `queue_timeout_seconds: 1200`) until a real CNInfo title-classification holdout passes.
- **Rationale**: Eliminates the internal contradiction where `zai` sat at `"medium"` without any title-classification holdout, and removes the silent `50` ceiling in `data_manager.py` that would otherwise nullify `MAX_CONCURRENCY = 60`.

### Decision 4: Conservative `async` scheduler defaults (`llm_concurrency=30`, `stage_queue_size=400`) across all three CNInfo resolution jobs with exact safety gates
- **Choice**: Switch `pipeline` defaults in `config/05_scheduler.json` from `mode="serial"` / `llm_concurrency=15` / `stage_queue_size=200` to `mode="async"` / `llm_concurrency=30` / `stage_queue_size=400` across all three resolution jobs (`a_share_cninfo_corporate_action_llm_resolution`, `a_share_cninfo_corporate_action_resolution_governance`, and `a_share_cninfo_corporate_action_llm_incremental`), and raise `CNINFO_PIPELINE_MAX_LLM_CONCURRENCY` from `50` to `60`. Preserve each job's existing execution safety gates unchanged:
  - `a_share_cninfo_corporate_action_llm_resolution`: `enabled=true`, `manual_only=true`, `dry_run=true`
  - `a_share_cninfo_corporate_action_resolution_governance`: `enabled=true`, `manual_only=true`, `dry_run=true`
  - `a_share_cninfo_corporate_action_llm_incremental`: `enabled=false`, `manual_only=false`, `dry_run=true` (disabled scheduled cron job)
- **Rationale**: Covering `resolution_governance` alongside `llm_resolution` and `llm_incremental` keeps all CNInfo resolution entry points consistent; accurately preserving `llm_incremental`'s `enabled=false, manual_only=false` avoids mutating its scheduled-job metadata.

### Decision 5: End-to-end `rate_limit_scope` + optional business RPM + non-bulk reserved slots for daily XDXR triage
- **Choice**: Register `"cninfo_announcement_only_xdxr_triage": 1` in all `provider_resources[*].workload_weights`, pass `rate_limit_scope="cninfo_announcement_only_xdxr_triage"` and optional `requests_per_minute` (default `0`) in `CninfoAnnouncementXdxrClassifier` (`data_sources/cninfo_announcement_xdxr_triage.py`), keep `bulk` unset (`False`), and wire `announcement_xdxr_llm_requests_per_minute: 0` through `config/05_scheduler.json`, `scheduler/tasks.py`, and `data_manager.py` into `AnnouncementXdxrTriageConfig` and `CninfoAnnouncementXdxrClassifier`.
- **Rationale**: Makes the business RPM throttle actually reachable from scheduled daily runs while ensuring small daily triage batches (`max_cases <= 20`, `max_concurrency <= 4`) always retain non-bulk reserved-slot priority over concurrent bulk backfills.

## Risks / Trade-offs

- **[Risk] Stage 2 CNInfo verification shifting 80% to `scorpio:grok-4.7` increases per-event verification cost and latency compared to DeepSeek** → Mitigation: CNInfo verification prompts are much smaller than full annual reports (`MAX_SEMANTIC_VERIFICATION_OUTPUT_TOKENS=8192`, quote-only assertions), `workpaper_review` has `borrow_idle_capacity=true` to overflow seamlessly to `deepseek` / `scorpio:deepseek` when Grok's 10 RPM is busy, and `verifier_profile` remains overridable per job in `05_scheduler.json` / CLI parameters.
- **[Risk] Changing `verifier_profile` alters `input_hash` for `resume=True` manual backfills with `exclude_reviewed_events=false`** → Mitigation: Daily incremental and resolution governance runs use `exclude_reviewed_events=true` and skip already-promoted/reviewed events; manual full backfills can pass `verifier_profile="semantic_extraction"` or `exclude_reviewed_events=true` if re-verifying historical candidates is not desired.
- **[Risk] Existing unit tests asserting `workpaper_review.total_concurrency == 20`, `05_scheduler.json` pipeline `mode == "serial"`, or `title_profile["max_concurrency"] == 8`** → Mitigation: Update those specific assertions in `tests/unit/test_utils/test_llm_routing_config.py` and `tests/unit/test_scheduler_cninfo_corporate_action_llm.py` alongside new dual-pool verification, cross-pool RPM clamping, and 60-concurrency tests.

## Migration Plan

1. Implement Milestone 1 (gateway config + unified `input_hash` & resolver `verifier_profile`/scope/RPM + `DataManager` & all 4 scheduler entry points) and validate offline with unit tests.
2. Implement Milestone 2 (title-classification concurrency alignment across `13_llm.json` / `cninfo_announcement_title_llm.py` / `data_manager.py` + pipeline/scheduler async defaults + end-to-end XDXR triage workload/scope/RPM wiring) and run full CNInfo + LLM unit regression suites.
3. Run controlled `dry_run=true` / small-batch live verification of CNInfo extraction (`shared_semantic`) + independent verification (`workpaper_review`) confirming distinct `source_label` and `verifier_source_label` in lineage.
4. Optionally run controlled holdout evaluation on CNInfo announcement titles before deciding whether to lower `corporate_action_title_classification__*` `reasoning_effort`.
5. Rollback: Pass `verifier_profile="semantic_extraction"` and `pipeline.mode="serial"` in `config/05_scheduler.json` (or revert config commit); no database schema migrations are required because `verifier_source_label`, `verifier_selected_profile`, and `verifier_route_fingerprint` columns/lineage fields already exist.
