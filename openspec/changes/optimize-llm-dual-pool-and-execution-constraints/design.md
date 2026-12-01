## Context

The Quote project's common LLM gateway (`utils/llm/`) serves multiple asynchronous business pipelines (CNInfo announcement title classification, corporate-action semantic extraction/verification, and company-profile annual report reading/review) through `config/13_llm.json`.

Recent live multi-model evaluation on 2025 A-share annual reports (`600100.SH` 同方股份, `600377.SH` 宁沪高速) showed:
- `scorpio:grok-4.7` achieved 11/11 finding recall on independent source review (the only model catching every material error), but timed out at 540s on full extraction and costs ~10x more per call.
- `scorpio:deepseek-flash` aggregates 3 independent `deepseek-v4-flash` upstreams with low cost; one upstream enforces strict `max_completion_tokens` caps that truncated outputs at `2500`/`12000` (`content_chars=0`), whereas raising output budget (`16384`–`32768`) eliminated selection truncations (`3/3`) and allowing `max_retries=2` + longer `attempt_timeout_seconds=420` absorbs slow upstream TTFT (~17s–90s) and per-upstream variability.
- `zai:glm-5.3-flash` is low-cost and structurally capable for extraction, but with `reasoning_effort="high"` took 398s (36.9k reasoning tokens); tuning `reasoning_effort="medium"` cut extraction latency by 2.4x to `166.1s` (25.6k chars output), while its review grading was too lenient (7/11 findings, downgrading all major errors to `minor`).
- `deepseek:deepseek-flash` (official API) has the lowest TTFT (0.16–0.50s), zero-quarantine schema fidelity, and 155–210s full extraction latency, making it an ideal reliability anchor and failover target.

Meanwhile, a full codebase constraint audit exposed six interlocking gateway bottlenecks:
1. `DEFAULT_FAILOVER_CODES` and `pool._health_failure` omit `response_truncated`.
2. `LlmRunBudget` hardcodes `16_384` as the workpaper development output-token ceiling (`utils/llm/budget.py:319`), blocking `32768`-token requests with `payload_not_admitted`.
3. `LlmProfile` lacks `min_output_tokens` and `LlmProfile.from_mapping` omits `disable_thinking` JSON deserialization.
4. `LlmClient` creates its default shared `HttpxOpenAICompatibleTransport` using `max(http_max_connections)` instead of `sum(...)`, starving concurrent multi-provider pools when `scorpio:deepseek` scales to 60 concurrency.
5. `queue_timeout_seconds=90`, `attempt_timeout_seconds=300`, and `timeout_seconds=620` with `max_hops=3` caused `_routed_attempt_timeout_seconds` to divide hop 1 down to `206.7s`, silently overriding longer profile timeouts.
6. Retrying `LlmResponseTruncatedError` currently enters `schema_repair`, appending truncated `prior_response` to `messages` instead of retrying cleanly or failing over.

Company-profile-side constraints (`research/company_profile/workpaper.py`, `workpaper_metric_format.py`, `operations.py`, `workpaper_llm.py`, `task_entry.py`, `reading_budget.py`) are under active parallel development and are coordinated via `docs/development/company_profile_llm_compatibility_and_timeout_handoff_20261201.md`.

## Goals / Non-Goals

**Goals:**
- Separate extraction/classification (`shared_semantic`) and deep-reasoning independent source review (`workpaper_review`) into two pools with workload-matched members and cost-effective weights.
- Configure `scorpio:deepseek` for its 3-upstream capacity (`requests_per_minute: 30`, `hard_max_concurrency: 60`, `attempt_timeout_seconds: 420`, `max_retries: 2`, `min_output_tokens: 32768`).
- Optimize `zai:glm-5.3-flash` (`reasoning_effort: "medium"`, lengthened timeouts) so it delivers cost-effective throughput in `shared_semantic` while being excluded from `workpaper_review`.
- Remove all identified gateway-side bottlenecks (`response_truncated` failover/health, `32_768` budget ceiling, `min_output_tokens` + `disable_thinking` loading, summed HTTP connection pools, lengthened & hop-aligned timeouts, expanded queue capacities, clean truncation retries).
- Preserve 100% backward compatibility for existing callers (`semantic_extraction`, `corporate_action_title_classification`, direct concrete profiles).

**Non-Goals:**
- Modifying `research/company_profile/*` files owned by the parallel company-profile team (handed off in `docs/development/company_profile_llm_compatibility_and_timeout_handoff_20261201.md`).
- Raising `MAX_PROVIDER_CONCURRENCY` beyond the project-wide hard limit of `60` (already enforced by unit tests and sufficient for `hard_max_concurrency=60` and `pool.total_concurrency=60`).
- Changing `orchestration.resource_limits.document_parse <= 8` or `sqlite_writer == 1` (CPU/SQLite safety bounds remain unchanged).

## Decisions

### Decision 1: Dual Pools (`shared_semantic` + `workpaper_review`) and Calibrated Quality-First Weights
- **`shared_semantic`** (`total_concurrency=60`, `queue_size=500`, `max_hops=2`):
  - `scorpio:deepseek-flash`: `weight=6` (60% share; 3 upstreams, RPM=30, conc=60, `min_output_tokens=32768`, `attempt_timeout_seconds=420`, `max_retries=2`)
  - `deepseek:deepseek-flash`: `weight=3` (30% share; official anchor, RPM=20, conc=20, `attempt_timeout_seconds=360`)
  - `zai:glm-5.3-flash`: `weight=1` (10% share; quality-first split — `semantic_extraction__zai` retains `reasoning_effort="high"` with `attempt_timeout_seconds=900` / `timeout_seconds=2700` after apples-to-apples A/B testing proved `medium` caused schema violations on complex annual reports while `high` hit 9/9 key numbers in 531s; `corporate_action_title_classification__zai` retains `reasoning_effort="medium"` for flat enum title classification)
  - `scorpio:grok-4.7` removed from `shared_semantic` members (concrete `semantic_extraction__scorpio_grok` kept enabled for legacy direct references).
- **`workpaper_review`** (`total_concurrency=20`, `queue_size=300`, `max_hops=2`, logical route `workpaper_review`):
  - `scorpio:grok-4.7`: `weight=8` (80% share; `reasoning_effort="high"`, `attempt_timeout_seconds=540`)
  - `deepseek:deepseek-flash`: `weight=1` (10% share + idle-capacity overflow & failover; `attempt_timeout_seconds=420`)
  - `scorpio:deepseek-flash`: `weight=1` (10% share + idle-capacity overflow & failover; `min_output_tokens=32768`, `attempt_timeout_seconds=420`, `max_retries=2`)
  - `zai:glm-5.3-flash` excluded from `workpaper_review`.
- *Alternative considered*: Keeping one pool with lower Grok weight. Rejected because Grok fails/times out on full extraction while Zai fails strict review severity grading; mixing them degrades both workloads.

### Decision 2: Declarative `min_output_tokens` and `disable_thinking` on `LlmProfile`
- Add `min_output_tokens: int = 0` to `LlmProfile`, parsed in `LlmProfile.from_mapping`, exposed in `safe_dict()`, and included in `_profile_contract()` so route fingerprints reflect output-floor changes.
- Fix `LlmProfile.from_mapping`, `safe_dict()`, and `_profile_contract()` to deserialize and expose `disable_thinking` (currently defined on the dataclass but dropped during JSON parsing).
- In `LlmClient._complete_concrete`, compute `effective_max_output_tokens = max(request.max_output_tokens or 0, profile.min_output_tokens) if (request.max_output_tokens is not None or profile.min_output_tokens > 0) else None`, and pass `effective_max_output_tokens` to `_build_payload`, `request_identity`, and physical-budget reservation.
- *Alternative considered*: Updating every caller (`workpaper_llm.py`, `task_entry.py`, announcements) to pass `32768`. Rejected because only strict-cap reasoning upstreams (`scorpio:deepseek`) require a 32K floor and modifying `research/company_profile/` conflicts with parallel development.

### Decision 3: Coherent Timeout Sizing Without Starving Hop 1
- `_routed_attempt_timeout_seconds` divides remaining logical budget across `eligible_attempt_count = min(len(members), max_hops - failover_count + 1)`.
- With 3 members and `max_hops=2`, hop 1 receives `timeout_seconds / 3`:
  - `shared_semantic` (`semantic_extraction__*`): `timeout_seconds=1500` -> hop 1 gets `500s >= 420s` (`semantic_extraction__zai` uses `timeout_seconds=2700`, `attempt_timeout_seconds=900`, `queue_timeout_seconds=1200` -> hop 1 gets `900s >= 900s`); other extraction profiles use `queue_timeout_seconds=900`.
  - `shared_semantic` (`corporate_action_title_classification__*`): `timeout_seconds=1320` -> hop 1 gets `440s >= 420s`; `queue_timeout_seconds=900`.
  - `workpaper_review` (`workpaper_review__*`): `timeout_seconds=1800` -> hop 1 gets `600s >= 540s`; `queue_timeout_seconds=1200`.
- `failover.min_attempt_seconds` raised from `5` to `15` to avoid wasting physical calls when <15s remain on long reasoning endpoints.

### Decision 4: Truncation-Aware Failover and Clean Truncation Retries
- Add `"response_truncated"` to `DEFAULT_FAILOVER_CODES` in `utils/llm/models.py`, to `failover.on` in both pools in `config/13_llm.json`, and to `_health_failure` in `utils/llm/orchestration/pool.py`.
- In `utils/llm/client.py`, when catching `LlmResponseTruncatedError`, do NOT call `_repair_payload` (which appends truncated/empty `prior_response` as a `schema_repair` user turn). If `attempt_count < max_attempts`, retry the clean base payload (allowing multi-upstream aggregators like Scorpio to hit another upstream); otherwise raise `LlmResponseTruncatedError` so the routed pool fails over to the next healthy member.

### Decision 5: Aggregated Shared HTTP Connection Pool & 32K Budget Admission
- In `utils/llm/client.py` (`LlmClient.__init__`), sum `http_max_connections` and `http_max_keepalive_connections` across all distinct `provider_resources` (with a floor of 20/10 and a safe cap of 512/256), and mirror the same distinct-resource sum in `LlmConfig.describe_logical_profile` (`utils/llm/models.py`).
- In `utils/llm/budget.py`, raise the workpaper development output-token ceiling (`company_profile_workpaper_development.2026-11-11`) from `16_384` to `32_768`.

## Risks / Trade-offs

- **[Risk] Higher `min_output_tokens=32768` increases per-request token reservation in `LlmRunBudget`** → Mitigation: `LlmRunBudget` output ceiling is raised to `32_768`, and `docs/development/company_profile_llm_compatibility_and_timeout_handoff_20261201.md` explicitly alerts the company-profile team to align `reading_budget.py` pre-checks with `profile.min_output_tokens`.
- **[Risk] Longer `timeout_seconds` (1320–1800s) and `queue_timeout_seconds` (900–1200s) can delay failure detection if an upstream silently hangs** → Mitigation: Per-attempt `attempt_timeout_seconds` (360–540s) and streaming read timeouts still bound each individual physical attempt, and pool circuit breakers (`failure_threshold=3`, `open_seconds=60`) isolate failing members rapidly.
- **[Risk] Changing `shared_semantic` members/weights alters `route_fingerprint`** → Mitigation: Expected and required by `weighted-llm-pool-routing` spec so stale checkpoints from prior pool membership are not silently reused; `routes[*].revision` is bumped to `v3-dual-pool-cost-optimized`.
- **[Risk] `scorpio:deepseek` high concurrency (60) / RPM (30) could trigger upstream 429s under sudden load** → Mitigation: Provider coordinator retains `adaptive_concurrency_enabled: true` (`default_bulk_concurrency=54`, `adaptive_min_bulk_concurrency=4`, `rate_limit_cooldown_seconds=10.0`) to automatically back off bulk traffic on 429s and recover smoothly.

## Migration Plan

1. Deploy gateway code changes (`models.py`, `client.py`, `budget.py`, `pool.py`) and updated `config/13_llm.json` together in one atomic commit.
2. Verify offline unit tests across config validation, pool routing, failover, truncation retries, HTTP connection sizing, and physical budget admission.
3. Run controlled live dual-pool smoke verification against `semantic_extraction` (`shared_semantic`) and `workpaper_review` (`workpaper_review`).
4. Rollback strategy: Revert `config/13_llm.json` to restore prior single-pool weights/timeouts; new optional fields (`min_output_tokens`, `disable_thinking`) default to `0`/`False`, preserving full backward compatibility.
