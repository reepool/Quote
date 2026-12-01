## ADDED Requirements

### Requirement: High-rigor review pool SHALL serve CNInfo corporate-action semantic verification alongside workpaper review without pool-layer starvation
The existing `workpaper_review` pool in `config/13_llm.json` SHALL also serve the logical route `corporate_action_semantic_verification` through dedicated concrete profiles (`corporate_action_semantic_verification__scorpio_grok`, `corporate_action_semantic_verification__deepseek`, and `corporate_action_semantic_verification__scorpio_deepseek`) whose `default_workload` is `"corporate_action_semantic_verification"`.

To prevent a 30-worker CNInfo bulk batch from saturating all pool-level permits ahead of provider `reserved_concurrency` protection for concurrent company-profile reviews, `pools.workpaper_review.total_concurrency` SHALL be raised from `20` to `30` while preserving `8:1:1` weights, member set, and all provider resource limits.

All `provider_resources[*].workload_weights` entries in `config/13_llm.json` SHALL explicitly register `"cninfo_announcement_only_xdxr_triage": 1` so daily announcement-only triage appears explicitly in provider admission fairness and observability snapshots.

#### Scenario: corporate_action_semantic_verification resolves through workpaper_review pool with dedicated workload and expanded pool ceiling
- **WHEN** a caller submits `LlmRequest(profile="corporate_action_semantic_verification")`
- **THEN** the gateway routes through pool `workpaper_review` (`total_concurrency == 30`) across `scorpio:grok-4.7` (weight 8), `deepseek:deepseek-flash` (weight 1), and `scorpio:deepseek-flash` (weight 1)
- **AND** each selected concrete profile attributes admission to workload `corporate_action_semantic_verification` without including `zai:glm-5.3-flash`

#### Scenario: Announcement-only triage workload is explicitly registered on all provider resources
- **WHEN** `config/13_llm.json` is loaded via `UnifiedConfigManager`
- **THEN** every configured `provider_resources` entry includes `"cninfo_announcement_only_xdxr_triage"` in `workload_weights`
