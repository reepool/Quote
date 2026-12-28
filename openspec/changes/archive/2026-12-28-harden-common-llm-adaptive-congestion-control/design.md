## Context

The process-wide provider coordinator already enforces a shared concurrency ceiling and applies adaptive decrease/recovery. Live CNInfo processing exposed an instability: three correlated failures at the same timestamp were handled as three independent congestion signals, reducing the effective limit from 15 to 11, then 8, then 6. The provider had previously sustained 15 active requests, so 6 represented controller state rather than measured provider capacity.

The provider account advertises a maximum of 60 concurrent requests, but sustainable concurrency varies with prompt size, output size, model latency, CDN behavior, and workload mix. The controller must therefore probe capacity without assuming either that 60 is always safe or that one transient burst proves a permanently lower limit.

## Goals / Non-Goals

**Goals:**

- Coalesce correlated retryable failures into one provider congestion episode.
- Treat explicit throttling more aggressively than ordinary 5xx, timeout, or transport faults.
- Ignore isolated soft failures until a bounded outcome window indicates real congestion.
- Recover proportionally after a quiet successful interval instead of adding one slot slowly.
- Preserve cancellation safety, fairness, deadlines, and the existing public gateway contract.
- Expose enough redacted state to explain every decrease, hold, and recovery probe.

**Non-Goals:**

- Automatically driving production directly to the advertised 60-request ceiling.
- Moving business-specific prompt sizing, document selection, or persistence into `utils.llm`.
- Building distributed coordination across application processes.
- Treating schema/JSON repair failures as provider-capacity failures.

## Decisions

### 1. Congestion is evaluated in provider episodes, not per request

The coordinator maintains a monotonic `congestion_episode_until`. A failure may extend cooldown and update raw counters, but only the first qualifying signal in the configured coalescing window may reduce concurrency. Later correlated failures increment a coalesced counter without applying another decrease.

This directly prevents a simultaneous fault burst from producing `15 -> 11 -> 8 -> 6`.

### 2. Hard and soft failures use different admission policy

HTTP 429 or `rate_limit_error` is a hard signal. It immediately opens one congestion episode, applies the configured hard decrease ratio, and honors the longer of `Retry-After` and configured cooldown.

If a soft episode is already active when 429 arrives, the coordinator upgrades that episode once. The hard target is calculated from the concurrency limit at the start of the episode, rather than multiplying the already reduced soft limit. Later 429 responses in the same episode remain coalesced. Provider-wide cooldown uses the original valid `Retry-After`; request-local backoff may still be capped by the profile and total deadline.

HTTP 408, retryable 5xx, timeout, DNS, and transport errors are soft signals. They enter a bounded sliding outcome window. One isolated soft failure does not reduce concurrency. A decrease occurs only when the configured minimum soft-failure count and failure-rate threshold are both reached. The decrease uses a gentler ratio and is coalesced within the same episode window.

Parse and schema validation errors remain request/content failures and do not affect provider concurrency.

### 3. Recovery uses proportional probes after quiet success

After a decrease, recovery waits until:

- the congestion and cooldown windows have expired;
- no retryable failure has occurred for the configured quiet period; and
- the configured number of successful provider responses has completed.

The next limit is `ceil(current * recovery_growth_factor)`, bounded by the configured bulk target. With a factor near `1.33`, recovery naturally follows `6 -> 8 -> 11 -> 15`. Each increase is recorded as a recovery probe and resets the success counter. A new qualifying congestion episode during recovery applies the normal classified decrease and restarts the quiet period.

### 4. The sliding window is count-bounded and uses monotonic time

The coordinator stores only a bounded deque of provider outcomes, containing timestamp and success/failure class. This avoids unbounded memory and makes deterministic fake-clock testing possible. Window diagnostics report request count, soft-failure count, and derived failure rate.

### 5. Configuration remains provider-resource scoped

New settings live on `ProviderResourceConfig` so all clients and profiles sharing one account use the same controller:

- failure coalescing window;
- outcome window size;
- minimum soft failures and failure-rate threshold;
- hard and soft decrease ratios;
- recovery quiet period, success count, and growth factor.

Existing configuration keys remain valid. Conservative defaults preserve adaptive control without requiring business changes.

### 6. Snapshots expose raw failures and control decisions separately

Raw retryable failures continue to be counted. Additional snapshot fields distinguish congestion episodes, coalesced failures, recovery probes, window statistics, last failure class, and controller state. This prevents operators from interpreting an effective limit as the provider's measured hard capacity.

## Risks / Trade-offs

- [Failure coalescing can temporarily retain too much concurrency during a genuine outage] -> Hard 429 remains immediate, cooldown still applies to every signal, and repeated episodes after the window can reduce again.
- [Soft thresholds can hide isolated but important transport failures] -> The request still retries and reports its own failure; only global concurrency decrease is deferred.
- [Fast recovery can oscillate near capacity] -> Require quiet time and successful completions between proportional probes, and restart the quiet period on a new episode.
- [A request-count controller ignores token weight] -> Keep token-weighted admission as a future enhancement; expose workload and latency metrics so the need can be measured first.
- [Global provider state affects unrelated profiles] -> This is intentional for one shared account, while failure class and workload diagnostics remain visible.

## Migration Plan

1. Add backward-compatible provider-resource settings and snapshot fields.
2. Implement episode coalescing, classified decrease, sliding-window evaluation, and proportional recovery behind the existing adaptive enable flag.
3. Add deterministic unit tests for correlated failure bursts, isolated faults, hard throttles, and `6 -> 8 -> 11 -> 15` recovery.
4. Update common LLM documentation and production configuration.
5. Restart the application after the current long-running task completes; existing in-flight tasks keep the old controller until restart.

Rollback disables adaptive concurrency or restores the previous configuration values. The hard provider ceiling and profile-local limits remain enforced.

## Open Questions

- Token-weighted admission may be useful for workloads with very large structured outputs, but it should be introduced only after request-token and latency evidence demonstrates that request-count control is insufficient.
- Production exploration above 15 should use a bounded pressure test before changing business defaults.
