## ADDED Requirements

### Requirement: Self-Managed Provider HTTP Transport
The Research Data Engine SHALL route project-owned HTTP and HTTPS requests through a shared transport layer for TLS policy, certificate verification, source diagnostics, and request construction.

#### Scenario: Provider uses shared transport
- **WHEN** a project-owned provider directly calls an upstream HTTP or HTTPS endpoint with `requests`, `urllib`, or an equivalent client
- **THEN** the provider SHALL use the shared transport helper for TLS verification and request construction instead of hard-coding certificate behavior locally

#### Scenario: Third-party library internals are out of scope
- **WHEN** AkShare, yfinance, BaoStock, PyTDX, Tushare, or another external library performs its own network requests internally
- **THEN** the shared transport layer SHALL NOT be required to intercept those internal requests
- **AND** any project-owned direct fallback request around those libraries SHALL remain subject to the shared transport requirement

### Requirement: HTTPS Verification Defaults To Secure
The Research Data Engine SHALL keep HTTPS certificate verification enabled by default for all project-owned production provider requests.

#### Scenario: Extra CA certificate is configured
- **WHEN** a source or provider config declares an `extra_ca_cert_path`
- **THEN** the transport layer SHALL combine the default CA bundle with that extra certificate and use the combined bundle for HTTPS verification
- **AND** relative certificate paths SHALL resolve correctly when the process current working directory is not the project root

#### Scenario: No extra CA certificate is configured
- **WHEN** a provider has no extra CA certificate configuration
- **THEN** the transport layer SHALL use default certificate verification rather than disabling verification

#### Scenario: Insecure verification bypass is attempted
- **WHEN** production provider code attempts to use `verify=False` or equivalent insecure TLS bypass
- **THEN** tests SHALL fail unless the occurrence is explicitly limited to a test fixture or documented non-production probe

### Requirement: Source Request Semantics Are Preserved
The shared transport layer SHALL NOT change source-specific pagination, retry, pacing, headers, payload validation, or parsing semantics unless a provider explicitly opts into such behavior.

#### Scenario: Provider has source-specific retry logic
- **WHEN** a provider already implements retry attempts, backoff, request intervals, or source-specific payload validation
- **THEN** migrating to the shared transport layer SHALL preserve that behavior

#### Scenario: Provider reports upstream failure
- **WHEN** a shared-transport request fails due to TLS, connection, timeout, HTTP status, or payload parsing
- **THEN** the provider SHALL continue to expose source, source mode, URL or endpoint family, and failure reason in existing diagnostics or scheduler reports

### Requirement: Official Source Fetches Remain Auditable
Official-source provider requests SHALL preserve existing source lineage and manifest semantics when migrated to the shared transport layer.

#### Scenario: Official filing artifact is downloaded
- **WHEN** an official financial, industry, shareholder, or HKEX source artifact is downloaded through the shared transport layer
- **THEN** existing source manifest, content hash, parser diagnostics, source mode, and ingestion run metadata SHALL remain unchanged

#### Scenario: Transport migration does not imply data refresh
- **WHEN** a provider is migrated to the shared transport layer
- **THEN** the migration SHALL NOT force a rewrite of cached data, source files, financial facts, industry memberships, or HKEX lifecycle rows unless the upstream content actually changes
