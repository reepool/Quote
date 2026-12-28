## 1. Configuration Contract

- [x] 1.1 Add provider-resource shared RPM configuration with a default of 58 and safe serialization.
- [x] 1.2 Change profile RPM zero to inheritance/no additional cap and validate positive profile limits against the provider resource.
- [x] 1.3 Add an optional business-scoped request RPM override that can only tighten inherited limits.

## 2. Shared Admission

- [x] 2.1 Add rolling-window RPM admission to the provider coordinator so all profiles, workloads, retries, and repair attempts share one quota bucket.
- [x] 2.2 Add cancellation-safe RPM wake scheduling, deadline handling, and coordinator registry conflict checks.
- [x] 2.3 Expose provider RPM usage, blocked waiters, and cumulative RPM wait in orchestration snapshots and request logs.

## 3. Runtime Configuration

- [x] 3.1 Configure the Grok quota resource at 58 RPM and keep corporate-action profiles inheriting the shared limit.
- [x] 3.2 Preserve business-level configuration hooks so individual adapters/tasks can pass lower RPM overrides without changing global defaults.

## 4. Verification and Documentation

- [x] 4.1 Add model/config tests for defaults, inheritance, invalid upward overrides, and explicit provider opt-out.
- [x] 4.2 Add coordinator/client tests proving aggregate cross-profile enforcement, retry accounting, workload overrides, deadlines, and observability.
- [x] 4.3 Update the common LLM architecture and configuration documentation with quota-bucket semantics, precedence, and deployment limitations.
- [x] 4.4 Run focused LLM gateway, orchestration, CNInfo scheduler, and configuration tests.
