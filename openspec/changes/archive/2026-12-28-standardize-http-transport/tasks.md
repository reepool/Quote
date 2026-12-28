## 1. Documentation And Inventory

- [x] 1.1 Update the Research Data Engine execution document with the self-managed HTTP/HTTPS source inventory, migration boundary, TLS policy, and rollout status.
- [x] 1.2 Update the professional DCF requirements document to require DCF-related assumption and external-data refresh adapters to use the shared transport rather than ad hoc remote calls.
- [x] 1.3 Confirm OpenSpec proposal, design, and spec delta validate before implementation.

## 2. Shared Transport Layer

- [x] 2.1 Add `utils/http_transport.py` with TLS config, project-relative extra CA bundle construction, `requests` verify resolution, request session creation, and `urllib` SSL context helpers.
- [x] 2.2 Keep `research/providers/tls_support.py` as a compatibility wrapper around the shared transport helper.
- [x] 2.3 Add unit tests for default verification, extra CA path resolution from non-project cwd, combined CA bundle creation, and `urllib` SSL context construction.

## 3. Provider Migration

- [x] 3.1 Migrate SWS classification and SWS direct index-analysis providers to the shared transport without changing source manifest or parser semantics.
- [x] 3.2 Migrate the SWS index-analysis compatibility provider and remove production `verify=False`.
- [x] 3.3 Migrate direct Legulegu, CNInfo announcements, CNInfo shareholders, official financial filings, Eastmoney supplement, Sina supplement, broker risk-control attachment download, and HKEX official fetch helpers.
- [x] 3.4 Preserve provider-specific timeout, retry, backoff, request interval, headers, payload validation, and diagnostics behavior during migration.

## 4. Guardrails And Tests

- [x] 4.1 Add a production-code guard test that rejects `verify=False` outside tests or explicitly documented non-production probes.
- [x] 4.2 Add focused tests proving migrated providers pass shared `verify` or SSL context policy into their HTTP client calls.
- [x] 4.3 Run existing focused provider tests for SWS, CNInfo, official financial filings, HKEX, and scheduler report formatting.

## 5. Validation And OpenSpec Closure

- [x] 5.1 Run `py_compile` for changed production modules.
- [x] 5.2 Run focused unit tests for the transport layer and migrated providers.
- [x] 5.3 Run `openspec validate --changes` and record non-blocking telemetry noise separately from validation results.
- [x] 5.4 Mark completed OpenSpec tasks and report remaining migration risks.
