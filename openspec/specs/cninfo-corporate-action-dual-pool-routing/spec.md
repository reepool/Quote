# cninfo-corporate-action-dual-pool-routing Specification

## Purpose
TBD - created by archiving change align-cninfo-llm-businesses-with-dual-pool. Update Purpose after archive.
## Requirements
### Requirement: CNInfo corporate-action extraction and independent semantic verification SHALL use separable logical routes with safe cross-pool rate limiting
`CninfoCorporateActionLlmResolver`, `DataManager` (`analyze_cninfo_corporate_action_candidates`, `govern_cninfo_corporate_action_resolutions`, `maintain_a_share_cninfo_primary_factors`, and daily anomaly governance wrappers), and CNInfo scheduler resolution tasks SHALL support an explicit verification logical route distinct from the extraction `profile` (`verifier_profile` on `a_share_cninfo_corporate_action_llm_resolution`, `a_share_cninfo_corporate_action_resolution_governance`, and `a_share_cninfo_corporate_action_llm_incremental`; `anomaly_llm_verifier_profile` on `a_share_cninfo_corporate_action_daily_sync`).

By default in orchestrated application and scheduler paths, Stage 1 document extraction SHALL route through `semantic_extraction` (`shared_semantic` pool) and Stage 2 independent semantic verification SHALL route through `corporate_action_semantic_verification` (`workpaper_review` pool, prioritizing `scorpio:grok-4.7` with failover to `deepseek:deepseek-flash` and `scorpio:deepseek-flash`, excluding `zai:glm-5.3-flash`). Direct callers that omit `verifier_profile` SHALL preserve backward-compatible fallback to `profile`.

When `verifier_profile` differs from `profile`, Stage 2 verification requests SHALL use an independent `rate_limit_scope` (`"cninfo_corporate_action_semantic_verification"`) and SHALL clamp any positive business `requests_per_minute` override to the **minimum positive** backing provider/profile RPM of the verifier route (not the aggregate pool sum) so a business RPM valid for `shared_semantic` (for example `11..15`) NEVER triggers `LlmConfigurationError` against `workpaper_review` (`scorpio:grok` 10 RPM).

Both `verification_input_hash` and persisted analysis lineage (`source_label`, `selected_profile`, `route_fingerprint`, `verifier_source_label`, `verifier_selected_profile`, `verifier_route_fingerprint`) SHALL record extraction and verification routes independently. `input_hash_for_parser` and `analyze()` SHALL share a single hash builder so their outputs are always bit-for-bit identical; when `verifier_profile` differs from `profile`, that shared hash SHALL incorporate `verifier_profile` and `verifier_model_identity` so resume checks do not silently reuse analyses produced under a different verification route.

#### Scenario: Orchestrated CNInfo resolution routes extraction and verification to separate pools
- **WHEN** `analyze_cninfo_corporate_action_candidates` or `govern_cninfo_corporate_action_resolutions` runs with default `profile="semantic_extraction"` and `verifier_profile="corporate_action_semantic_verification"`
- **THEN** Stage 1 extraction executes on `shared_semantic` and Stage 2 verification executes on `workpaper_review` under `rate_limit_scope="cninfo_corporate_action_semantic_verification"`
- **AND** persisted lineage records distinct extraction and verifier `source_label`, `selected_profile`, and `route_fingerprint`
- **AND** `resolver.input_hash(...)` matches `analysis.input_hash` bit-for-bit

#### Scenario: Positive business RPM valid on extraction pool does not fail Stage 2 on lower-RPM verifier provider
- **WHEN** `analyze_cninfo_corporate_action_candidates` runs with `pipeline.llm_requests_per_minute=15` against `semantic_extraction` (min provider RPM 15) and `corporate_action_semantic_verification` (min provider RPM 10 on `scorpio:grok`, pool sum 60)
- **THEN** Stage 1 runs with `requests_per_minute=15` under `rate_limit_scope="cninfo_corporate_action_resolution"`
- **AND** Stage 2 automatically clamps to `requests_per_minute=10` (minimum positive member limit, not pool sum `60`) under `rate_limit_scope="cninfo_corporate_action_semantic_verification"` without raising `LlmConfigurationError`

#### Scenario: Legacy direct resolver call without verifier_profile remains backward compatible
- **WHEN** a caller constructs `CninfoCorporateActionLlmResolver(client, profile="semantic_extraction")` without passing `verifier_profile`
- **THEN** Stage 2 verification falls back to `profile="semantic_extraction"` and preserves the pre-change `input_hash` and `rate_limit_scope` contract

#### Scenario: Disabled verification route fails closed with explicit parameter diagnostic when gateway-managed
- **WHEN** `analyze_cninfo_corporate_action_candidates` runs with `llm_client=None` and `verifier_profile` is an unknown or disabled logical route while `profile` is enabled
- **THEN** the entry point fails closed before dispatching batch LLM extraction requests
- **AND** returns `status="partial"` (when candidate batch is non-empty), `counts["llm_disabled"] == len(batch)`, `parameters["verifier_profile_enabled"] is False`, and `parameters["disabled_reason"] == "verifier_profile_disabled"` without adding synthetic entries to event-level `errors`

### Requirement: CNInfo title classification concurrency SHALL match pool capacity end-to-end and gate any reasoning downgrade by quality holdout
`corporate_action_title_classification__*` concrete profiles in `config/13_llm.json` SHALL configure `max_concurrency` aligned with their backing provider resources (`60` for `scorpio:deepseek`, `20` for `deepseek`, `20` for `zai`), `CninfoAnnouncementTitleClassifier.MAX_CONCURRENCY` SHALL allow up to `60` concurrent chunk requests, and all `title_max_concurrency` clamps in `data_manager.py` SHALL reference `CninfoAnnouncementTitleClassifier.MAX_CONCURRENCY` (`60`) rather than hardcoded `50`.

All active `corporate_action_title_classification__*` profiles (including `corporate_action_title_classification__zai`, with `attempt_timeout_seconds >= 540`) SHALL default to `reasoning_effort: "high"` until an offline/holdout accuracy evaluation on real CNInfo announcement titles verifies zero regression in `relevant`/`possibly_relevant` recall and `event_applicability` accuracy. Any lowering of `reasoning_effort` MUST be gated by that passing holdout.

#### Scenario: Title classifier supports 50-60 concurrency end-to-end without artificial bottlenecks
- **WHEN** a CNInfo discovery, governance, or incremental job submits announcement title chunks through `DataManager` with `title_max_concurrency=60`
- **THEN** `DataManager` and `CninfoAnnouncementTitleClassifier` preserve `60` without clamping back to `50`
- **AND** `LlmConfig.describe_logical_profile("corporate_action_title_classification").effective_max_concurrency` equals `60`

#### Scenario: Reasoning-effort downgrade requires quality holdout evidence across all active providers
- **WHEN** `config/13_llm.json` is loaded prior to a passing title-classification holdout
- **THEN** every enabled `corporate_action_title_classification__*` profile uses `reasoning_effort == "high"`
- **AND** any subsequent downgrade is only applied after holdout comparison proves no recall drop on `relevant`/`possibly_relevant` announcements or `event_applicability` misclassifications

### Requirement: CNInfo resolution, governance, and incremental pipelines SHALL align async concurrency and queue sizing while preserving exact job safety gates
`CNINFO_PIPELINE_MAX_LLM_CONCURRENCY` in `data_sources/cninfo_corporate_action_pipeline.py` SHALL be raised from `50` to `60` to match `shared_semantic.total_concurrency = 60`, while preserving the hard local safety bounds `document_parse_concurrency <= 8` and `writer_concurrency == 1`.

In `config/05_scheduler.json`, `a_share_cninfo_corporate_action_llm_resolution`, `a_share_cninfo_corporate_action_resolution_governance`, and `a_share_cninfo_corporate_action_llm_incremental` SHALL default their `pipeline` configuration to `mode="async"`, `llm_concurrency=30`, and `stage_queue_size=400`, while preserving each job's existing execution safety gates unchanged:
- `a_share_cninfo_corporate_action_llm_resolution` and `a_share_cninfo_corporate_action_resolution_governance`: `enabled=true`, `manual_only=true`, `dry_run=true`
- `a_share_cninfo_corporate_action_llm_incremental`: `enabled=false`, `manual_only=false`, `dry_run=true`

#### Scenario: Async pipeline config accepts up to 60 LLM concurrency while enforcing SQLite and PDF bounds
- **WHEN** `CninfoCorporateActionPipelineConfig` is validated with `llm_concurrency=60`, `document_parse_concurrency=8`, and `writer_concurrency=1`
- **THEN** validation succeeds
- **AND** `llm_concurrency=61`, `document_parse_concurrency=9`, or `writer_concurrency=2` continue to fail validation

#### Scenario: Scheduler resolution, governance, and incremental defaults use async pipeline with exact safety gates intact
- **WHEN** `config/05_scheduler.json` is loaded
- **THEN** `a_share_cninfo_corporate_action_llm_resolution`, `a_share_cninfo_corporate_action_resolution_governance`, and `a_share_cninfo_corporate_action_llm_incremental` specify `pipeline.mode == "async"`, `pipeline.llm_concurrency == 30`, `pipeline.stage_queue_size == 400`, and `dry_run is True`
- **AND** `a_share_cninfo_corporate_action_llm_resolution` and `a_share_cninfo_corporate_action_resolution_governance` preserve `manual_only is True` while `a_share_cninfo_corporate_action_llm_incremental` preserves `enabled is False` and `manual_only is False`
