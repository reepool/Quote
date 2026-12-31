# native-runtime-supervision-and-deployment-topology Specification

## Purpose
TBD - created by archiving change harden-native-runtime-dependencies-and-storage-lifecycle. Update Purpose after archive.
## Requirements
### Requirement: `NativeRuntimeSupervisor` SHALL govern concurrency, timeouts, zombie cleanup, and `QuoteBak` temp profiles across Chrome, Xvfb, PDFium, and GPU OCR
Building directly on `research/document_processing/pdf/native_worker.py` and `research/providers/nodriver_session.py`, a shared `NativeRuntimeSupervisor` MUST enforce typed-config concurrency semaphores, bounded execution timeouts with process-group termination, zombie reaping, and automatic cleanup of temporary browser profiles/workdirs created strictly under `data/QuoteBak` across all `nodriver` browser sessions, `pyvirtualdisplay`/Xvfb displays, PDFium workers, and GPU `PaddleOCR` executions.

#### Scenario: Timed-out or crashed browser/Xvfb session leaves zero zombie processes or `/tmp` profiles
- **WHEN** a supervised `nodriver` + Xvfb session exceeds its configured timeout or terminates abnormally
- **THEN** `NativeRuntimeSupervisor` terminates the entire child process group, releases the concurrency slot, deletes its temporary profile under `data/QuoteBak`, and leaves zero orphaned Chrome/Xvfb processes

#### Scenario: Concurrent native workloads respect configured slot limits
- **WHEN** multiple callers concurrently request GPU OCR or headed browser sessions beyond configured concurrency caps
- **THEN** excess callers wait cleanly on the supervisor semaphore (or fail fast when bounded wait expires) without exhausting GPU VRAM or system memory

### Requirement: Deployment startup SHALL enforce official single-process and dual-process topology invariants
The system MUST formally support two deployment topologies: (1) single-process `main.py full` and (2) dual-process split (`main.py api` read-only + `main.py scheduler` background writer/scheduler), with distinct PID/lock semantics from `config/00_sys.json`. Startup validation MUST fail fast and refuse to launch if `workers > 1` is configured for `full` or `scheduler` modes; multi-worker execution MAY only be enabled for stateless read-only `api` mode.

#### Scenario: Starting `full` or `scheduler` mode with `workers > 1` is rejected fail-fast
- **WHEN** an operator attempts to launch `main.py full` or `main.py scheduler` with `api_config.workers > 1` (via JSON or `QUOTE_API_WORKERS`)
- **THEN** startup aborts immediately with a clear configuration error explaining the duplicate-scheduler hazard and pointing to the dual-process deployment runbook

