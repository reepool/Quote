## 1. Host Probe Contract

- [x] 1.1 Add a shared parseable-bar helper (date plus finite OHLC) and use it for refresh probes, `_is_connection_healthy`, `_sync_test_connection`, and `health_check`; empty or unparseable `600000` MUST try `000001`, and Shenzhen-only success MUST be treated as healthy.
- [x] 1.2 Probe with `TdxHq_API(raise_exception=True, auto_retry=False, heartbeat=False)` and classify selectable / empty-bar / unparseable / transport-failed / unreachable; never treat swallowed `None` as empty-bar.
- [x] 1.3 Build the default candidate set as the unique `ip:port` union of `DEFAULT_HQ_HOSTS` dicts and `pytdx.config.hosts.hq_hosts` tuples.
- [x] 1.4 Rank only selectable hosts in `get_ip`; zero selectable hosts raises builtin `ConnectionError` containing `无法连接任何服务器`; remove the `180.153.18.170` success fallback.
- [x] 1.5 Limit blacklist reset to hosts that were selectable in the latest refresh; keep delisted-instrument empty results from blacklisting a host that still passes the shared health probe.

## 2. Refresh Budget And Live Ranking

- [x] 2.1 Run refresh on a dedicated probe pool with monotonic `host_refresh_deadline_sec` (default 8) that includes cleanup; cancel unstarted work, ignore late results, and return without `shutdown(wait=True)`.
- [x] 2.2 Close in-flight probe sockets with a local per-socket closer (`shutdown` then `close`, each in its own try); do not rely on pytdx `disconnect()`; cleanup exceptions must not rewrite results or abort refresh.
- [x] 2.3 Add `_refresh_mutex` beside the existing ranking `_lock`; `refresh()` is the only scan; `force=True` from init/`_reconnect` and `force=False` from `get_connection` share that mutex; never hold `_lock` across I/O or around `refresh()`.
- [x] 2.4 After refresh or on each get, drop thread-local connections whose `ip:port` is no longer selectable, using the same best-effort closer.
- [x] 2.5 Log selectable, empty-bar, unparseable, transport-failed, unreachable, and unfinished counts separately, plus chosen host and monotonic duration.
- [x] 2.6 Pass optional `host_probe_workers`, `host_probe_timeout_sec`, and `host_refresh_deadline_sec` from existing pytdx source config, with defaults 16 / 0.7 / 8.
- [x] 2.7 Stop probe wait before the hard deadline so cleanup fits the same budget; tracker `stop` / `install_socket` share one lock so a socket created after register cannot outlive deadline cleanup.
- [x] 2.8 Create pytdx `TrafficStatSocket` for probes so real `setup()` / `BaseParser` can run; do not substitute a plain `socket.socket` or a locally invented stats wrapper.

## 3. Tests And Docs

- [x] 3.1 Unit-test ranking (faster empty-bar loses to slower selectable), Shenzhen-only success, non-empty malformed bars, transport exception vs empty-bar, duplicate `ip:port`, zero-host `ConnectionError`, and stale thread-local eviction.
- [x] 3.2 Unit-test refresh deadline: TCP-reachable but slow protocol read is unfinished; connect still in progress at deadline is unfinished; refresh including cleanup completes within the deadline; tests may allow ~200 ms scheduling slack and MUST NOT add a separate operational grace; late results do not mutate ranking; unfinished is not counted as unreachable.
- [x] 3.3 Unit-test that `shutdown` raising during cleanup still attempts `close`, does not rewrite a completed probe result, and does not prevent remaining sockets or refresh return.
- [x] 3.4 Unit-test that expired `get_connection` refresh overlapping `refresh(force=True)` from init/`_reconnect` does not deadlock and does not scan in parallel.
- [x] 3.5 Add a no-network factory test: zero selectable pytdx hosts → pytdx initialize fails with `ConnectionError` → BaoStock still initializes and can serve the A-share stock daily route.
- [x] 3.6 Update `docs/configuration/config_file.md` to describe daily-bar selection, the refresh-only 8 second budget vs initialization, and the optional knobs.
- [x] 3.7 Run the focused tdx/factory tests and `openspec validate select-tdx-hosts-by-daily-bar-probe --strict`.
- [x] 3.8 Unit-test that slow per-socket cleanup stays inside the refresh budget, and that a socket created after API register / after refresh return is closed and never connected.
- [x] 3.9 Unit-test real `TdxHq_API.setup()` plus the security-bars parser against a probe socket whose only test double is send/recv; a socket without TrafficStat fields MUST NOT be classified as a successful empty-bar host.
