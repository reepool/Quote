## ADDED Requirements

### Requirement: CNInfo corporate-action extraction and independent semantic verification SHALL use separable logical routes
`CninfoCorporateActionLlmResolver`, `DataManager.analyze_cninfo_corporate_action_candidates`, and CNInfo scheduler resolution tasks SHALL support an explicit `verifier_profile` distinct from the extraction `profile`.

By default in orchestrated application and scheduler paths, Stage 1 document extraction SHALL route through `semantic_extraction` (`shared_semantic` pool) and Stage 2 independent semantic verification SHALL route through `corporate_action_semantic_verification` (`workpaper_review` pool, prioritizing `scorpio:grok-4.7` with failover to `deepseek:deepseek-flash` and `scorpio:deepseek-flash`, excluding `zai:glm-5.3-flash`). Direct callers that omit `verifier_profile` SHALL preserve backward-compatible fallback to `profile`.

Both `verification_input_hash` and the persisted analysis lineage (`source_label`, `selected_profile`, `route_fingerprint`, `verifier_source_label`, `verifier_selected_profile`, `verifier_route_fingerprint`) SHALL record extraction and verification routes independently. When `verifier_profile` differs from `profile`, `input_hash_for_parser` SHALL incorporate `verifier_profile` and `verifier_model_identity` so resume checks do not silently reuse analyses produced under a different verification route.

#### Scenario: Orchestrated CNInfo resolution routes extraction and verification to separate pools
- **WHEN** `analyze_cninfo_corporate_action_candidates` runs with default `profile="semantic_extraction"` and `verifier_profile="corporate_action_semantic_verification"`
- **THEN** Stage 1 extraction executes on `shared_semantic` and Stage 2 verification executes on `workpaper_review`
- **AND** persisted lineage records distinct extraction and verifier `source_label`, `selected_profile`, and `route_fingerprint`

#### Scenario: Legacy direct resolver call without verifier_profile remains backward compatible
- **WHEN** a caller constructs `CninfoCorporateActionLlmResolver(client, profile="semantic_extraction")` without passing `verifier_profile`
- **THEN** Stage 2 verification falls back to `profile="semantic_extraction"` and preserves the pre-change `input_hash` contract

#### Scenario: Disabled verification route fails closed with explicit diagnostic
- **WHEN** `verifier_profile` is configured to an unknown or disabled logical route in `analyze_cninfo_corporate_action_candidates`
- **THEN** the entry point fails closed before dispatching batch LLM extraction requests and reports a classified configuration/disabled diagnostic

### Requirement: CNInfo title classification concurrency SHALL match pool capacity and gate any reasoning downgrade by quality holdout
`corporate_action_title_classification__*` concrete profiles in `config/13_llm.json` SHALL configure `max_concurrency` aligned with their backing provider resources (`60` for `scorpio:deepseek`, `20` for `deepseek`, `20` for `zai`), and `cninfo_announcement_title_llm.MAX_CONCURRENCY` SHALL allow up to `60` concurrent chunk requests so `title_max_concurrency=50` is no longer bottlenecked by local `8/8/24` profile caps.

Any lowering of `reasoning_effort` on `corporate_action_title_classification__*` (for example from `"high"` to `"medium"` or `"low"`) MUST be gated by an offline/holdout accuracy evaluation on real CNInfo announcement titles verifying zero regression in `relevant`/`possibly_relevant` recall and `event_applicability` accuracy; absent a passing holdout, quality-first `"high"` SHALL remain the default on DeepSeek profiles.

#### Scenario: Title classifier supports 50-60 concurrency without artificial profile bottleneck
- **WHEN** a CNInfo discovery or incremental job submits announcement title chunks with `title_max_concurrency=50` (or up to `60`)
- **THEN** `CninfoAnnouncementTitleClassifier` accepts the limit and `LlmConfig.describe_logical_profile("corporate_action_title_classification").effective_max_concurrency` equals `60`

#### Scenario: Reasoning-effort downgrade requires quality holdout evidence
- **WHEN** an operator evaluates lowering `corporate_action_title_classification__*` `reasoning_effort`
- **THEN** the change is only applied after holdout comparison proves no recall drop on `relevant`/`possibly_relevant` announcements or `event_applicability` misclassifications

### Requirement: CNInfo manual and incremental LLM resolution pipelines SHALL align async concurrency and queue sizing with shared_semantic capacity
`CNINFO_PIPELINE_MAX_LLM_CONCURRENCY` in `data_sources/cninfo_corporate_action_pipeline.py` SHALL be raised from `50` to `60` to match `shared_semantic.total_concurrency = 60`, while preserving the hard local safety bounds `document_parse_concurrency <= 8` and `writer_concurrency == 1`.

In `config/05_scheduler.json`, `a_share_cninfo_corporate_action_llm_resolution` and `a_share_cninfo_corporate_action_llm_incremental` SHALL default their `pipeline` configuration to `mode="async"`, `llm_concurrency=30`, and `stage_queue_size=400`, while keeping `dry_run=true` and `manual_only=true` unchanged so no unintended live write or unattended backfill is triggered.

#### Scenario: Async pipeline config accepts up to 60 LLM concurrency while enforcing SQLite and PDF bounds
- **WHEN** `CninfoCorporateActionPipelineConfig` is validated with `llm_concurrency=60`, `document_parse_concurrency=8`, and `writer_concurrency=1`
- **THEN** validation succeeds
- **AND** `llm_concurrency=61`, `document_parse_concurrency=9`, or `writer_concurrency=2` continue to fail validation

#### Scenario: Scheduler backfill and incremental defaults use async pipeline with safety gates intact
- **WHEN** `config/05_scheduler.json` is loaded
- **THEN** `a_share_cninfo_corporate_action_llm_resolution` and `a_share_cninfo_corporate_action_llm_incremental` specify `pipeline.mode == "async"`, `pipeline.llm_concurrency == 30`, `pipeline.stage_queue_size == 400`, `dry_run is True`, and `manual_only is True`
