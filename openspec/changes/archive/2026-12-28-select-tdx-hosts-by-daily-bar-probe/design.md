## Context

`TdxSource` is still the A-share stock daily primary in `config/03_data.json`. Host picking lives in `TdxIPManager.refresh` / `get_ip` / `report_failure`, used by `TdxConnectionPool`.

Current probe (`_probe_single`) connects with `probe_timeout=0.7s` and succeeds if `get_security_list(0, 1)` is non-empty. `refresh()` then sorts by that latency. The file comment says probes are concurrent; the code is a serial `for` loop over about 36 `DEFAULT_HQ_HOSTS`. `TdxSource` never passes `pytdx.config.hosts.hq_hosts` into the manager, despite the comment that the default list already merged them.

`needs_refresh()` exists and is unit-tested, but production code never calls it. The only refresh entries today are `_initialize_impl` and `_reconnect`. `get_connection()` returns a thread-local `TdxHq_API` whenever it is set, without checking whether that `ip:port` is still selectable.

Installed pytdx 1.72 details that this change must follow:

- `connect(time_out=…)` sets `socket.settimeout` and then runs `SetupCmd1/2/3`. The timeout is per blocking syscall, not a probe-wide deadline.
- Default `TdxHq_API(raise_exception=False, auto_retry=False)` converts request exceptions into `None` and sets `last_transaction_failed`.
- Built-in HQ rows are `(name, ip, port)` tuples; Quote `DEFAULT_HQ_HOSTS` rows are dicts.

2026-09-09 live evidence still stands: empty daily bars on fast telecom HQ nodes; parseable `600000` bars on pytdx built-in 国泰君安 / 安信 nodes, using the already installed pytdx 1.72.

Factory already swallows per-source `initialize()` exceptions and continues; daily unavailable detection already treats builtin `ConnectionError` and the text `无法连接任何服务器` as breaker signals.

## Goals / Non-Goals

**Goals:**

- Select only HQ hosts that return parseable daily bars for a liquid A-share probe.
- Use one parseable-bar contract for refresh, initialization verification, and `health_check`.
- Include pytdx’s own HQ list so broker nodes are candidates.
- Bound **refresh** with an 8 second monotonic deadline whose implementation cannot be defeated by per-recv socket timeouts or `shutdown(wait=True)`.
- Give the 24 hour interval a real call path, coalesce concurrent refreshes, and drop cached connections that left the selectable set.
- Classify empty, unparseable, transport-failed, unreachable, and unfinished separately.
- Fail pytdx with `ConnectionError` when no selectable host exists, so BaoStock/AkShare fallback can run.

**Non-Goals:**

- Replacing pytdx with mootdx / tdxpy / xmtdx / eltdx.
- Importing those libraries’ extra cloud IP lists.
- Persisting host ranks across process restarts.
- Changing daily routing order, canonical watermarks, XDXR semantics, or BaoStock quotas.
- Building a generic multi-source host-discovery platform or quote-freshness governor.
- Probing every stock; the daily-bar check is a host-refresh probe, not a per-instrument gate.
- Bounding entire `TdxSource.initialize()` to 8 seconds.
- Using five-level quotes as the sole eligibility signal.

## Decisions

### One parseable-bar helper for probe, init, and health

A bar is parseable only when `_parse_bar_datetime` succeeds and `open`, `high`, `low`, and `close` all convert to finite floats. Volume may be zero (halted day). A non-empty malformed bar is not success.

Probe order stays `(SSE, 600000)` then `(SZSE, 000001)`. Empty **or** unparseable on the first symbol MUST try the second. Transport failure on the first symbol does not continue on that socket; classify transport-failed.

`_is_connection_healthy` MUST use this helper, not `if bars`. `_sync_test_connection` MUST return the successful fallback bars when only Shenzhen works, and MUST NOT ignore a healthy fallback and re-request `600000` as the health payload. `health_check` stays “parseable bars present”, not “600000 specifically present”.

Delisted-instrument empty results during `get_daily_data` still use this health probe and still MUST NOT blacklist a host that remains parseable on a liquid symbol.

Alternative considered: keep today’s `if bars` health check and only tighten refresh. Rejected because a Shenzhen-only selectable host would then fail `_sync_test_connection` / `health_check` and bounce through `_reconnect`.

### Probe APIs must not swallow failures as empty bars

Refresh probes construct `TdxHq_API(heartbeat=False, auto_retry=False, raise_exception=True)` so connect/setup/request errors surface. Map:

| Outcome | Status | Selectable |
|---|---|---|
| Parseable bar on either symbol | `active` | yes |
| Both symbols return successful empty lists | `empty_bars` | no |
| Responses received, none parseable | `unparseable` | no |
| TCP/connect/setup failure | `unreachable` | no |
| Connect succeeded, request/protocol exception | `transport_failed` | no |
| Deadline reached first | `unfinished` | no |

Do not infer empty-bar from `None` under `raise_exception=False`.

### Candidate set is Quote defaults ∪ pytdx built-in HQ hosts

Union `DEFAULT_HQ_HOSTS` dicts with `pytdx.config.hosts.hq_hosts` tuples, unique on `ip:port`. About 100–110 endpoints. Do not read mootdx / xmtdx / eltdx lists.

### Refresh deadline is a monotonic budget, not socket timeout math

`host_refresh_deadline_sec` default 8 applies only to `TdxIPManager.refresh()`, **including in-flight socket cleanup**. There is no extra operational grace after the deadline. Timing tests MAY allow a small scheduling slack (about 200 ms) for thread wakeup noise; that slack is not additional production budget.

Implementation constraints:

1. Start `t0 = time.monotonic()`. Refresh including cleanup MUST complete by `t0 + deadline`.
2. Use a **dedicated** probe pool (default 16 workers), not `TdxSource._executor` (size 3).
3. After the deadline, do not schedule remaining candidates. Cancel futures that have not started (`shutdown(wait=False, cancel_futures=True)` on Python 3.11, or equivalent skip of unstarted work).
4. Results arriving after the deadline MUST be ignored. No rank mutation from late callbacks.
5. Refresh MUST NOT call `shutdown(wait=True)` as the way to leave `refresh()`. Waiting for every hung recv would break the budget.
6. Do **not** use pytdx `disconnect()` as the deadline closer. Installed 1.72 wraps `shutdown()` and `close()` in one `try`; `shutdown` on a not-yet-connected socket can skip `close`, and `raise_exception=True` raises `TdxConnectionError("disconnect err")`. Provide a local closer: per socket, `shutdown` in its own try, then `close` in its own try, swallow both, never raise. One socket's failure MUST NOT skip the rest. Cleanup exceptions MUST NOT overwrite probe classification or abort `refresh()` return. Each probe `finally` uses the same closer.
7. Per-call `socket.settimeout` stays `host_probe_timeout_sec` (0.7) as a backstop, not as the proof that 8 seconds is enough.
8. Logs: selectable / empty_bar / unparseable / transport_failed / unreachable / unfinished counts, chosen host, monotonic duration.
9. Do not spend the full deadline in `wait_futures`. Stop waiting ~50ms early so cancel, socket close, and rank publish still fit in the same budget. Close in-flight sockets concurrently; do not serially wait out every closer after the deadline.
10. The socket tracker has an explicit stopped state. `register` / `install_socket` share that lock. A socket created after stop is closed by the creating thread and is never left open for a later scan. Checking the clock once before `connect()` is not sufficient.
11. Probe sockets MUST be pytdx `TrafficStatSocket`, not a plain `socket.socket`. Installed 1.72 `BaseParser._call_api()` increments `send_pkg_num` / `send_pkg_bytes` after the first handshake send. A bare socket raises `AttributeError` in real `TdxHq_API.setup()` and would classify every reachable host as unreachable. Do not reimplement those counters locally.

`TdxSource._initialize_impl` is refresh (≤8 s including cleanup) + pool connect (`connection_timeout_sec`, default 10 s) + shared health probe. Init MAY exceed 8 s. Tests MUST assert refresh duration, not whole initialize duration, against the 8 second budget plus the test-only scheduling slack.

`ceil(110/16)*0.7` is illustrative only for unreachable TCP and is not an acceptance bound.

Alternative considered: shrink socket timeout until 16×N×timeout < 8 s. Rejected because setup plus two bar reads are extra blocking calls; only a refresh-level deadline is honest.

Alternative considered: allow deadline plus a separate cleanup window. Rejected; cleanup is part of the same 8 second budget.

### Refresh mutex is not the ranking state lock

Keep two locks. Do not rename today's ranking lock:

- `_refresh_mutex` (new): one scan at a time. Held for the whole probe round. Never acquired while holding `_lock`.
- `_lock` (existing): ranking, blacklist, `_last_refresh`. Held only for short reads and the publish of a completed scan. Never held across connect, setup, or `get_security_bars`.

`refresh()` is the only scan entry. It always takes `_refresh_mutex` first. Initialization and `_reconnect()` call `refresh(force=True)`. `get_connection()` calls `refresh(force=False)` when `needs_refresh()` is true, **after releasing `_lock` and the pool lock**. Inside `refresh(force=False)`, re-check expiry after acquiring `_refresh_mutex` so waiters do not scan again. `force=True` still serializes on the same mutex so it cannot overlap an in-flight expiry scan.

Do not wrap `refresh()` with today's non-reentrant `_lock`. `refresh()` already publishes under `_lock`; holding that same lock across `refresh()` would deadlock. An `RLock` on `_lock` would hide the deadlock while keeping ranking locked during 8 seconds of I/O; reject that.

`get_ip` / `report_failure` / `needs_refresh` use only `_lock`.

After a refresh, and on every `get_connection()`, if thread-local `(ip, port)` is missing from the current selectable set, close that client with the same best-effort closer and clear `_local` before opening a new selectable host.

Do not add a scheduler job. Do not persist ranks.

Alternative considered: one RLock around refresh and state. Rejected because it would again hold ranking lock during network I/O and hide the deadlock instead of removing it.

Alternative considered: only refresh inside `_reconnect`. Rejected because `system_health_check` is not the daily quote path, and a 24 hour process would otherwise keep the first ranking forever.

### Fail closed with builtin `ConnectionError`

`get_ip()` with zero selectable hosts raises `ConnectionError` whose message includes `无法连接任何服务器`. `_initialize_impl` raises that after a zero-host refresh, before registering a useless pool. Remove the `180.153.18.170` success fallback.

Factory already continues after initialize failure; `_is_daily_source_unavailable_error` already matches this exception type and phrase. Runtime fetch then trips the existing per-source breaker if a later refresh goes empty.

A no-network test MUST cover: mocked zero selectable hosts → pytdx initialize fails → BaoStock still initializes → daily route can use BaoStock.

### Keep config surface small

Optional pytdx keys: `host_probe_workers` (16), `host_probe_timeout_sec` (0.7), `host_refresh_deadline_sec` (8). Probe symbols stay code constants shared with the health helper. Leave the per-source daily breaker unchanged.

## Risks / Trade-offs

- [Deadline drops a slow but valid broker host] → Acceptable; next refresh or `_reconnect` can pick it up. Prefer returning on time over waiting for hung HQ nodes.
- [Closing in-flight sockets at deadline is racy] → Stop the tracker before snapshotting; attaching a socket uses the same lock. A late-created socket is closed by the creator and cannot outlive refresh as an open connection.
- [pytdx `disconnect()` skips `close` after `shutdown` failure] → Per-socket shutdown then close, both swallowed; one failure does not stop other sockets or rewrite probe status.
- [Holding today's `_lock` across `refresh()` deadlocks] → Separate `_refresh_mutex`; `_lock` is never held during I/O; `get_connection` releases `_lock` before `refresh()`.
- [initialize/`_reconnect` overlap expiry refresh] → All entries call `refresh()` and share `_refresh_mutex`; only one scan publishes.
- [Abandoned probe threads until socket close] → Dedicated pool + best-effort close at deadline; workers are not the request executor.
- [Refresh finds no selectable host] → `ConnectionError`; BaoStock takes the route. Do not pretend a telecom HQ node works.
- [Broker HQ rate-limits Quote’s IP] → `report_failure` walks remaining selectable hosts; expired `get_connection` refresh re-ranks. No new quota platform.
- [Tests currently mock `_probe_single` as a latency float] → Probe results carry status + latency; add deadline, slow-read, Shenzhen-only, malformed-bar, and unfinished-count tests.

## Migration Plan

1. Ship code, unit tests (including no-network factory fallback), and pytdx config/doc notes.
2. Restart the Quote process that runs `daily_data_update`.
3. Confirm init logs: refresh duration ≤ 8 s (tests may allow ~200 ms scheduling slack), unfinished counted separately, chosen host selectable, `health_check` agrees with that host (including Shenzhen-only).
4. Rollback is revert + restart; no schema or cache format to unwind.

## Open Questions

- None remaining from this review round. 16 workers and 8 second **refresh** deadline stay the defaults. The 8 seconds include cleanup; tests use a small scheduling slack, not a second operational window.
