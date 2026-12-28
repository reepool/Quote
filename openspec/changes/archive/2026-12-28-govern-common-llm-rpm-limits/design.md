## Context

The gateway has two existing admission mechanisms: a profile-local limiter for concurrency and optional RPM, and a provider-resource coordinator shared by profiles for fair concurrency and adaptive congestion control. The configured Grok profiles share one API key and one upstream quota of 60 requests per rolling minute, but both profiles currently set RPM to zero and the provider coordinator has no RPM concept. Enabling 58 RPM independently on each profile would still permit an aggregate 116 RPM burst.

The provider quota applies to HTTP attempts, not logical business events. Extraction, verification, schema repair, and retries therefore all consume the same upstream budget. All limiter waits must continue to consume the caller's total deadline.

## Goals / Non-Goals

**Goals:**

- Enforce one rolling-minute RPM budget across every profile and workload mapped to a provider resource/quota bucket.
- Use 58 RPM as the default provider-resource limit, leaving two requests per minute below the known Grok 4.5 quota.
- Preserve independent concurrency governance and adaptive recovery.
- Allow profiles and individual business requests to impose lower RPM limits without bypassing the provider-resource ceiling.
- Make effective limits and RPM queue pressure observable without exposing secrets.

**Non-Goals:**

- Discover provider quotas automatically.
- Coordinate quotas across separate OS processes or hosts; the existing gateway remains process-local.
- Permit a business override to raise a provider-resource quota.
- Replace provider 429/503 retry and adaptive-concurrency handling.

## Decisions

### Provider resources are quota buckets

`ProviderResourceConfig.requests_per_minute` will represent the hard rolling-minute budget shared by all profiles mapped to that resource. Its default is 58. Deployments with model-specific quotas should define separate named provider resources for those quota buckets, even when they use the same API-key environment variable.

This is preferred over keying only by profile because aggregate traffic is what the provider limits. It is also preferred over automatically keying by model because providers may define quotas by account, model, endpoint, or commercial plan; explicit resource mapping preserves that operational knowledge.

### RPM admission lives in the provider coordinator

The coordinator will maintain a deque of provider-attempt admission timestamps. Before dispatching a queued waiter it will prune timestamps outside the rolling 60-second window and refuse additional dispatch when the configured budget is exhausted. A timer will wake the coordinator when the oldest timestamp expires.

Placing the gate in the coordinator preserves workload fairness and prevents a request from consuming an RPM token long before it obtains a provider concurrency lease. Every HTTP attempt, including retries and schema repair calls made through `complete`, must reacquire the coordinator and consume one token.

### Lower-level overrides are monotonic

`LlmProfile.requests_per_minute=0` means no additional profile-local cap and inherits the provider-resource limit. A positive profile value adds a lower profile-local rolling limit and must not exceed the provider-resource limit.

`LlmRequest.requests_per_minute` is an optional business-level override. `None` or `0` inherits the profile/resource result; a positive value creates a lower limiter and must not exceed the effective parent limit. `LlmRequest.rate_limit_scope` names the business quota bucket so extraction, verification, and other stages of one business can share one override while unrelated businesses using the same profile remain isolated. When no explicit scope is supplied, the workload identifier is used.

The precedence is therefore:

1. Provider resource: mandatory hard ceiling, default 58 RPM.
2. Profile: optional lower ceiling.
3. Business request/workload: optional lower ceiling.

Configuration that attempts to raise a child ceiling above its parent fails closed instead of silently clamping.

### Concurrency and RPM remain independent

The configured and adaptive concurrency values continue to determine simultaneous in-flight calls. RPM determines admission rate. A high concurrency value is valid when responses are slow, provided the rolling-minute admission budget is respected. A 429 still triggers cooldown and hard adaptive reduction; a 503 continues to influence adaptive concurrency independently of RPM.

### Observability is cumulative and safe

Provider snapshots will include configured RPM, requests currently counted in the rolling window, RPM-blocked state/waiters, and cumulative RPM admission wait. Request-preparation logs will record effective resource/profile/business RPM values. No API key, prompt body, or authorization data is added.

## Risks / Trade-offs

- [Risk] A process-local limiter cannot coordinate multiple application workers using the same upstream quota. -> Keep the single-worker deployment assumption explicit; assign distinct quota resources or add a distributed limiter in a future change before scaling workers.
- [Risk] A default 58 RPM may throttle providers with higher quotas. -> Provider resources can explicitly override the default; business/profile limits can only tighten it.
- [Risk] Existing profiles that used `requests_per_minute=0` to disable all RPM limits will now inherit the provider ceiling. -> Document the migration and allow a provider resource to set `requests_per_minute=0` only as an explicit operational opt-out for providers without an RPM quota.
- [Risk] RPM waiting can consume most of a short request deadline. -> Preserve deadline-aware queue waiting and return `deadline_exceeded` before network I/O.

## Migration Plan

1. Add the provider-resource RPM field and coordinator admission logic with offline tests.
2. Change the built-in profile default to inherit (`0`) and validate positive profile limits against the resource ceiling.
3. Add the optional request/workload override and tests for bounded precedence.
4. Configure the Grok provider resource at 58 RPM while leaving its profiles inheriting the shared ceiling.
5. Update documentation and restart the application so the coordinator is reconstructed from the new configuration.

Rollback consists of reverting the code/configuration and restarting the application; no database migration or stored-data rewrite is involved.

## Open Questions

None for the current single-process deployment. A distributed quota coordinator is deferred until multiple workers or hosts share one provider quota.
