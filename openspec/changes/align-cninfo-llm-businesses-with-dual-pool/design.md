## Context

The common LLM gateway (`config/13_llm.json`, `utils/llm/`) now operates a quality-first dual-pool topology:
- **`shared_semantic`** (`total_concurrency=60`, `queue_size=500`, aggregate `65 RPM`): `scorpio:deepseek-flash(6) : deepseek:deepseek-flash(3) : zai:glm-5.3-flash(1)` for extraction and classification.
- **`workpaper_review`** (`total_concurrency=20`, `queue_size=300`): `scorpio:grok-4.7(8) : deepseek:deepseek-flash(1) : scorpio:deepseek-flash(1)` for strict independent review (excluding `zai:glm-5.3-flash`).

Outside the company-profile module (which is developed in parallel), the Quote repository has three active production LLM workflows—all in the CNInfo corporate-action domain:
1. **CNInfo announcement title classification** (`data_sources/cninfo_announcement_title_llm.py`, logical profile `corporate_action_title_classification`)
2. **CNInfo corporate-action extraction + independent semantic verification** (`data_sources/cninfo_corporate_action_llm.py`, `data_sources/cninfo_corporate_action_pipeline.py`, currently sending both stages to `semantic_extraction`)
3. **CNInfo announcement-only XDXR triage** (`data_sources/cninfo_announcement_xdxr_triage.py`, active in daily incremental runs via `semantic_extraction`)

Legacy `business_profile` semantic production (`config/business_profile_production_rollout.json`) is frozen (`enabled=false`) and explicitly out of scope.

## Goals / Non-Goals

**Goals:**
- Decouple CNInfo corporate-action Stage 2 independent semantic verification from Stage 1 extraction by routing Stage 2 through a new logical route `corporate_action_semantic_verification` backed by the existing high-rigor `workpaper_review` pool, eliminating `zai` exposure and reducing same-source self-verification.
- Remove the local profile concurrency bottleneck (`24/8/8` vs caller `50`) on `corporate_action_title_classification__*` and establish a quality-first holdout gate before any `reasoning_effort` reduction.
- Align CNInfo manual/incremental pipeline defaults (`config/05_scheduler.json`, `cninfo_corporate_action_pipeline.py`) to `async` execution (`llm_concurrency=30`, ceiling `60`, `stage_queue_size=400`) while keeping `dry_run=true`, `manual_only=true`, `document_parse <= 8`, and `writer_concurrency == 1`.
- Complete workload registration and explicit `rate_limit_scope` / optional RPM throttling for active daily `cninfo_announcement_xdxr_triage`.

**Non-Goals:**
- Modifying `research/company_profile/*` or changing `workpaper_review` pool membership/weights.
- Creating a third physical LLM pool (reusing `workpaper_review` keeps pool concurrency, circuit-breakers, and quota accounting unified).
- Altering deterministic evidence gates, auto-promotion thresholds, or financial/temporal correctness rules in CNInfo corporate-action resolution.
- Re-enabling or updating the frozen legacy `business_profile` rollout.

## Decisions

### Decision 1: Reuse `workpaper_review` pool via a dedicated logical route `corporate_action_semantic_verification`
- **Choice**: Add route `corporate_action_semantic_verification` pointing to `pool: "workpaper_review"`, with dedicated concrete profiles (`corporate_action_semantic_verification__scorpio_grok`, `__deepseek`, `__scorpio_deepseek`) carrying `default_workload: "corporate_action_semantic_verification"` (already registered in `provider_resources[*].workload_weights`).
- **Rationale**: Reusing `workpaper_review` avoids duplicating pool concurrency caps and circuit-breaker state for the exact same three high-rigor reviewer models (`scorpio:grok-4.7`, `deepseek:deepseek-flash`, `scorpio:deepseek-flash`), while separate concrete profiles preserve clean workload attribution and allow independent `max_concurrency` / timeout tuning if needed later.
- **Alternative considered**: Passing `profile="workpaper_review"` directly from CNInfo verification. Rejected because `workpaper_review__*` sets `default_workload: "business_profile_semantic_verification"`, which would mix CNInfo and company-profile workload metrics unless every caller overrode metadata.

### Decision 2: Backward-compatible `verifier_profile` wiring & deterministic `input_hash`
- **Choice**: Add optional `verifier_profile: Optional[str] = None` and `verifier_model_identity: Optional[str] = None` to `CninfoCorporateActionLlmResolver.__init__`. When omitted (or equal to `profile`), `self.verifier_profile = self.profile` and `input_hash_for_parser` keeps its exact legacy hash structure so existing unit tests and direct callers remain untouched. When distinct (`verifier_profile="corporate_action_semantic_verification"` in `DataManager` / scheduler defaults), `input_hash_for_parser` appends `verifier_profile` and `verifier_model_identity`, ensuring `resume=True` does not silently treat an old single-pool analysis as verified by the new dual-pool verifier.
- **Note on `rate_limit_scope`**: Extraction and verification keep sharing `"cninfo_corporate_action_resolution"` when `requests_per_minute > 0` so a business-level RPM override bounds the whole workflow consistently.

### Decision 3: Quality-first gate for title-classification `reasoning_effort`
- **Choice**: Immediately align `corporate_action_title_classification__*` `max_concurrency` to `60/20/20` (and `cninfo_announcement_title_llm.MAX_CONCURRENCY = 60`), while keeping DeepSeek `reasoning_effort="high"` (and `zai` `"medium"`) as the initial safe baseline. Any downgrade of DeepSeek `corporate_action_title_classification` to `"medium"` or `"low"` is explicitly gated behind a holdout test on real CNInfo announcement titles proving zero recall loss on `relevant`/`possibly_relevant` and zero regression on `event_applicability`.
- **Rationale**: Honors the project's quality-first principle; title classification is the only short/simple-schema active production LLM task, yet missing a single `implementation` or `record_date_notice` title causes silent omission of a corporate action.

### Decision 4: Conservative `async` scheduler defaults (`llm_concurrency=30`, `stage_queue_size=400`)
- **Choice**: Switch `a_share_cninfo_corporate_action_llm_resolution` and `a_share_cninfo_corporate_action_llm_incremental` defaults in `config/05_scheduler.json` from `mode="serial"` / `llm_concurrency=15` / `stage_queue_size=200` to `mode="async"` / `llm_concurrency=30` / `stage_queue_size=400`, and raise `CNINFO_PIPELINE_MAX_LLM_CONCURRENCY` from `50` to `60`.
- **Rationale**: `30` concurrent workers saturate roughly half of `shared_semantic` (`60` concurrency / `65 RPM`) while leaving ample headroom for concurrent daily tasks and Stage 2 verification on `workpaper_review` (`20` concurrency). `dry_run=true` and `manual_only=true` remain untouched so switching defaults carries zero unintended execution risk.

### Decision 5: Explicit `rate_limit_scope` + non-bulk reserved slots for daily XDXR triage
- **Choice**: Register `"cninfo_announcement_only_xdxr_triage": 1` in all `provider_resources[*].workload_weights`, and pass `rate_limit_scope="cninfo_announcement_only_xdxr_triage"` + optional `requests_per_minute` (default `0`) in `AnnouncementXdxrTriageClassifier`, keeping `bulk` unset (`False`).
- **Rationale**: Daily triage processes at most 20 issuer cases at `max_concurrency=4`, so reserving non-bulk priority prevents multi-hour bulk backfills from starving daily XDXR anomaly detection.

## Risks / Trade-offs

- **[Risk] Stage 2 CNInfo verification shifting 80% to `scorpio:grok-4.7` increases per-event verification cost and latency compared to DeepSeek** → Mitigation: CNInfo verification prompts are much smaller than full annual reports (`MAX_SEMANTIC_VERIFICATION_OUTPUT_TOKENS=8192`, quote-only assertions), `workpaper_review` has `borrow_idle_capacity=true` to overflow seamlessly to `deepseek` / `scorpio:deepseek` when Grok's 10 RPM is busy, and `verifier_profile` remains overridable per job in `05_scheduler.json` / CLI parameters.
- **[Risk] Changing `verifier_profile` alters `input_hash` for `resume=True` manual backfills with `exclude_reviewed_events=false`** → Mitigation: Daily incremental runs use `exclude_reviewed_events=true` and skip already-promoted/reviewed events; manual full backfills can pass `verifier_profile="semantic_extraction"` or `exclude_reviewed_events=true` if re-verifying historical candidates is not desired.
- **[Risk] Existing unit tests asserting `05_scheduler.json` pipeline `mode == "serial"` or `title_profile["max_concurrency"] == 8`** → Mitigation: Update those specific assertions in `tests/unit/test_scheduler_cninfo_corporate_action_llm.py` and `tests/unit/test_utils/test_llm_routing_config.py` alongside new dual-pool verification tests.

## Migration Plan

1. Implement Milestone 1 (gateway config + resolver `verifier_profile` + `DataManager` / scheduler wiring) and validate offline with unit tests.
2. Implement Milestone 2 (title-classification concurrency alignment + pipeline/scheduler async defaults + XDXR triage workload/scope wiring) and run full CNInfo + LLM unit regression suites.
3. Run controlled `dry_run=true` / small-batch live verification of CNInfo extraction (`shared_semantic`) + independent verification (`workpaper_review`) confirming distinct `source_label` and `verifier_source_label` in lineage.
4. Optionally run controlled holdout evaluation on CNInfo announcement titles before deciding whether to lower `corporate_action_title_classification__*` `reasoning_effort`.
5. Rollback: Pass `verifier_profile="semantic_extraction"` and `pipeline.mode="serial"` in `config/05_scheduler.json` (or revert config commit); no database schema migrations are required because `verifier_source_label`, `verifier_selected_profile`, and `verifier_route_fingerprint` columns/lineage fields already exist.
