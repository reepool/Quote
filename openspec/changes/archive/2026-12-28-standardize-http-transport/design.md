## Context

The project has multiple self-managed HTTP/HTTPS request paths across `research/providers`, `research`, and `data_sources`. They currently construct `requests.Session`, `requests.get`, `urllib.request.urlopen`, and a small number of `aiohttp` sessions directly. The SWS Research certificate-chain incident exposed two weaknesses:

- TLS policy is source-local rather than centrally governed.
- One SWS index-analysis compatibility provider disables certificate verification with `verify=False`.

Most non-SWS sources currently pass normal CA verification, but the operational risk is cross-cutting: future upstream certificate-chain changes or local working-directory changes can break sync jobs or encourage unsafe per-provider workarounds.

## Goals / Non-Goals

**Goals:**

- Provide a shared transport helper for project-owned HTTP/HTTPS requests.
- Keep TLS verification enabled by default.
- Support configured extra CA certificates with project-relative path resolution.
- Support both `requests` and `urllib` production paths in the first implementation stage.
- Preserve existing provider-level timeout, retry, throttling, headers, parsing, source policy, and diagnostics behavior.
- Remove production `verify=False` from self-managed provider code.
- Add tests that guard against future unsafe TLS bypasses.
- Update engineering and requirement documentation with source boundaries and migration status.

**Non-Goals:**

- Do not intercept AkShare, yfinance, BaoStock, PyTDX, Tushare, or other third-party library internals.
- Do not redesign provider source routing or source priority.
- Do not introduce a new HTTP client dependency.
- Do not centralize anti-crawl behavior, cookies, endpoint-specific headers, or provider-specific pagination.
- Do not change storage schemas, API response schemas, or scheduler timing.

## Decisions

### Introduce `utils.http_transport`

Add a small shared module that owns TLS policy and adapter helpers:

- `HttpTlsConfig`
- `build_ca_bundle_with_extra_certificate(...)`
- `resolve_requests_verify(...)`
- `create_requests_session(...)`
- `request_get(...)` / `request_post(...)` thin wrappers when direct calls are simpler than session ownership
- `urlopen_bytes(...)` for `urllib` paths such as HKEX official sources

The module lives under `utils` because both `research` and `data_sources` need it. `research.providers.tls_support` remains as a compatibility wrapper during migration to avoid unnecessary churn.

Alternative considered: keep helper under `research/providers`. Rejected because `data_sources/hkex_instrument_master.py` should not depend on the research package.

### Keep provider-owned retry and pacing

The shared transport will not implement broad retry, sleep, or pagination logic in this change. Providers already encode source-specific request cadence, retry counters, and payload validation. Centralizing those behaviors now would risk changing data-source semantics while the intended fix is TLS and request-policy consistency.

Alternative considered: build a full HTTP client abstraction with retry and circuit-breaking. Rejected as too broad for the current incident-driven hardening.

### Resolve TLS policy from explicit source config or existing provider config

For SWS, existing endpoint-level `extra_ca_cert_path` settings remain valid. The new helper also supports source-level TLS config, so future sources can use:

```json
"tls": {
  "extra_ca_cert_path": "config/certs/example.crt",
  "allow_insecure": false
}
```

Resolution priority:

1. Runtime or provider-local `extra_ca_cert_path`
2. `sources.<source>.tls.extra_ca_cert_path`
3. Source-known extra CA fallback for documented upstream chain issues, currently SWS Research
4. Default CA verification

`allow_insecure` is not enabled by default and is not expected in production provider code for this change.

### Add a production `verify=False` guard

Add a test that scans production Python files for `verify=False` and fails unless the occurrence is in an explicit allowlist for tests or documented probes. This prevents recurrence of the SWS index-analysis compatibility path bypassing TLS verification.

### Migration boundaries

First-stage migration includes project-owned direct requests:

- SWS classification and index-analysis providers
- SWS index-analysis compatibility provider currently named `akshare_swsresearch_index_analysis`
- direct Legulegu constituent requests in the Shenwan provider
- CNInfo announcement and shareholder data20 providers
- official financial filing provider
- Eastmoney and Sina industry supplement providers
- broker risk-control CNInfo attachment download
- HKEX official master-data `urllib` fetches

AkShare/yfinance internals remain untouched. Project-owned Yahoo fallback requests may be evaluated later, but are not required for this change's acceptance.

## Risks / Trade-offs

- Transport helper becomes too generic -> Keep it small and TLS-focused; leave retries and parsing in providers.
- Hidden behavior changes in source providers -> Migrate one provider family at a time with focused unit tests and existing provider tests.
- Config compatibility regressions -> Keep current provider constructor parameters and wrap existing `tls_support` imports.
- `urllib` SSL behavior differs from `requests` -> Add a focused test that verifies a custom SSL context is passed when an extra CA path is configured.
- Third-party library requests still have independent TLS behavior -> Document the boundary and do not claim full-project HTTP governance for external internals.

## Migration Plan

1. Create `utils/http_transport.py` and move CA bundle construction into it.
2. Keep `research/providers/tls_support.py` as a wrapper around the shared helper.
3. Replace SWS `requests` verify handling with the shared helper and remove `verify=False`.
4. Migrate remaining self-managed `requests` providers to shared sessions or request helpers.
5. Migrate HKEX `urllib` byte fetches to shared `urlopen_bytes`.
6. Add production-code TLS guard tests and focused provider tests.
7. Update development and DCF requirement documentation.
8. Run focused unit tests and OpenSpec validation.

Rollback: individual providers can be switched back to direct `requests` calls if needed without storage changes. The transport helper is additive and does not alter persisted data formats.

## Open Questions

- Whether to migrate project-owned Yahoo fallback requests in `data_sources/yfinance_source.py` in a follow-up change after confirming the boundary with yfinance internals.
- Whether to expose source-level TLS status in scheduler reports beyond provider diagnostics for SWS-like incidents.
