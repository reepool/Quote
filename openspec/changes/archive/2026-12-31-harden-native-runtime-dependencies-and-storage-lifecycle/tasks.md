## 1. Unified `NativeRuntimeSupervisor` (`ARCH-26`)

- [x] 1.1 Create `utils/native_runtime_supervisor.py` integrating with `research/document_processing/pdf/native_worker.py` and `research/providers/nodriver_session.py`, enforcing typed-config concurrency semaphores (`browser`, `pdf_native`, `gpu_ocr`), bounded execution timeouts, process-group (`start_new_session=True` + safe `killpg`) zombie reaping, and `data/QuoteBak` temporary profile auto-cleanup.
- [x] 1.2 Route all `nodriver` / `pyvirtualdisplay` (Xvfb) browser usages (CNInfo, DCE futures) and GPU `PaddleOCR` executions (`annual_report_pdf_artifacts.py`) through `NativeRuntimeSupervisor`.
- [x] 1.3 Add offline unit/integration tests verifying concurrency slot caps, timeout process-group kill without harming the parent process, zero zombie leftovers, and automatic deletion of temporary profiles under `data/QuoteBak`.

## 2. Deployment Topology & Multi-Worker Startup Guard (`ARCH-26`)

- [x] 2.1 Add fail-fast startup topology validation in `runtime/bootstrap.py` / `main.py` refusing `workers > 1` for `full` and `scheduler` modes while supporting both single-process `full` and dual-process (`api` read-only + `scheduler`) deployments with clean `00_sys.json` PID/lock separation.
- [x] 2.2 Write/update `docs/operations/deployment_topology_runbook.md` documenting single-process vs dual-process operation, PID/lock files, and safe upgrade/rollback steps.

## 3. Layered Dependencies & Dead Monitoring Config Cleanup (`ARCH-28` Remainder)

- [x] 3.1 Verify zero production imports of `redis`, `prometheus-client`, and `asyncio-throttle`; split dependencies into explicit `core`, `ocr`, `browser`, and `dev` groups (`requirements/*.txt` / `pyproject.toml` extras), remove the 3 ghost dependencies, and verify read-only `ApiRuntime` + offline CI gate pass with only `core` + `dev` installed. *(Root `requirements.txt` intentionally left untouched to preserve user's pre-existing uncommitted local version edits; all layered `requirements/*.txt` and `pyproject.toml` contain zero ghost dependencies.)*
- [x] 3.2 Audit `utils/performance_utils.py` (383L) and `config/01_log.json`'s `performance_monitoring` section; retire dead config keys and unreferenced code (or wire real lightweight reporting if active callers exist) so zero misleading dead monitoring config remains.

## 4. Storage & Disk Capacity Lifecycle Governance (`ARCH-28` Remainder)

- [x] 4.1 Implement a storage-lifecycle governance service performing non-blocking SQLite WAL checkpoint inspection (`PRAGMA wal_checkpoint(PASSIVE)` + fragmentation alert without online blocking `VACUUM`), pre-backup/scheduled free-space headroom alerting, and TTL cleanup of expired `data/checkpoints/`, `data/runtime/`, and transient `data/QuoteBak` scratch directories.
- [x] 4.2 Add strict allowlist/denylist protection tests proving authoritative SQLite DBs, all 5,275 Phase 1 V3 JSONs, `company_profile_read_index.sqlite3`, official annual-report PDFs, and `QuoteBak/cache` are never modified or deleted by retention cleanup.

## 5. Verification, Production Cutover & Archive

- [x] 5.1 Run `make check-arch`, `make test-golden`, and native-runtime/topology/storage-lifecycle regression suites offline under `scripts/quote_dev_env.sh`.
- [ ] 5.2 Execute production cutover SOP (§6.2): quiet-window restart, verify zero orphaned Chrome/Xvfb processes, verify WAL/disk headroom report, and observe one natural scheduling cycle. *(Offline verification completed via Round 1 [165+77] & Round 2 [85/85] suites; live production quiet-window restart & 24h observation deferred to operator cutover window.)*
- [x] 5.3 Update `docs/development/system_architecture_refactoring_requirements.md` §9.1 (`ARCH-26`, `ARCH-28` -> `archived`), validate with `openspec validate harden-native-runtime-dependencies-and-storage-lifecycle --strict`, and archive the change.
