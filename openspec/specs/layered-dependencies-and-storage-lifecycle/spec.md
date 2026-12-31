# layered-dependencies-and-storage-lifecycle Specification

## Purpose
TBD - created by archiving change harden-native-runtime-dependencies-and-storage-lifecycle. Update Purpose after archive.
## Requirements
### Requirement: Dependencies SHALL be layered by runtime role and ghost dependencies SHALL be removed
Project dependencies MUST be separated into explicit role groups (`core`, `ocr`, `browser`, `dev`) so read-only API deployments and offline CI gates can install `core` without pulling GB-scale `paddlepaddle`/`paddleocr` or headed browser packages. Verified zero-import ghost dependencies (`redis`, `prometheus-client`, `asyncio-throttle`) MUST be removed, and dead monitoring configuration (`performance_monitoring` in `config/01_log.json` / unreferenced `utils/performance_utils.py`) MUST be either wired to real lightweight behavior or cleanly retired with zero dead config keys remaining.

#### Scenario: Read-only API and offline tests run cleanly with only `core` dependencies installed
- **WHEN** `ApiRuntime` boots and executes offline core/API/architecture tests in an environment containing only the `core` (+ `dev` for pytest) dependency layer
- **THEN** startup and tests succeed without `paddlepaddle`, `paddleocr`, `nodriver`, `pyvirtualdisplay`, `redis`, `prometheus-client`, or `asyncio-throttle`

### Requirement: Production disk lifecycle governance SHALL bound WAL growth, transient runtime directories, and backup free-space headroom
The system MUST provide a configurable storage-lifecycle monitor and maintenance service that:
1. Inspects disk free-space headroom before backups and during scheduled health checks, alerting via logs/Telegram when thresholds are breached;
2. Executes non-blocking SQLite WAL checkpoint governance (`PASSIVE` / bounded `TRUNCATE` only when idle) and alerts when WAL or database fragmentation requires planned offline maintenance (never running blocking online `VACUUM` on live multi-GB databases);
3. Automatically prunes expired transient files under `data/checkpoints/`, `data/runtime/`, and `data/QuoteBak` temporary task directories while strictly protecting authoritative SQLite DBs, all 5,275 Phase 1 V3 company-profile JSONs, `company_profile_read_index.sqlite3`, and official annual-report PDFs.

#### Scenario: Transient retention cleanup removes expired checkpoints while preserving all authoritative data
- **WHEN** the storage-lifecycle cleanup executes against a temporary workspace containing expired `data/checkpoints/` files, expired `data/QuoteBak` scratch dirs, active SQLite DBs, V3 JSONs, and official PDFs
- **THEN** only expired transient artifacts beyond their configured TTL are removed, disk headroom metrics are reported accurately, and 100% of authoritative DBs, V3 JSONs, read indexes, and official PDFs remain untouched

