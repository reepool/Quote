## ADDED Requirements

### Requirement: Daily Bar Probe Determines Host Eligibility
The pytdx host selector SHALL treat a HQ host as selectable for A-share daily quotes only when a daily-bar probe returns at least one K-line whose date and four OHLC price fields are all parseable.

#### Scenario: Host returns empty daily bars but a non-empty security list
- **WHEN** a HQ host accepts a TCP connection and `get_security_list` returns rows
- **AND** both probe symbols return a successful empty daily-bar response
- **THEN** the host MUST NOT be marked selectable
- **AND** the host MUST be classified as empty-bar rather than unreachable or unfinished

#### Scenario: Host returns a parseable daily bar
- **WHEN** `get_security_bars` for a probe symbol returns at least one bar whose date and open, high, low, and close are parseable
- **THEN** the host MUST be marked selectable
- **AND** the probe elapsed time MUST be recorded as that host's ranking latency

#### Scenario: Primary symbol is empty and the fallback symbol is parseable
- **WHEN** the SSE probe symbol returns a successful empty daily-bar response
- **AND** the SZSE probe symbol returns at least one parseable daily bar
- **THEN** the host MUST be marked selectable

#### Scenario: Primary symbol is unparseable and the fallback symbol is parseable
- **WHEN** the SSE probe symbol returns a non-empty response that has no parseable date or OHLC
- **AND** the SZSE probe symbol returns at least one parseable daily bar
- **THEN** the host MUST be marked selectable

### Requirement: Probe Classification Follows Pytdx Return Semantics
The selector SHALL classify each candidate as selectable, empty-bar, unparseable, transport-failed, unreachable, or unfinished, and MUST NOT treat a swallowed pytdx exception as an empty-bar success.

#### Scenario: Default pytdx API converts a request exception to None
- **WHEN** a probe `get_security_bars` call fails with a transport or protocol exception
- **THEN** the host MUST be classified as transport-failed
- **AND** it MUST NOT be classified as empty-bar

#### Scenario: Successful empty response
- **WHEN** both probe symbols complete without transport failure and return no bars
- **THEN** the host MUST be classified as empty-bar

#### Scenario: Successful unparseable response
- **WHEN** both probe symbols complete without transport failure
- **AND** every returned bar fails date or OHLC parsing
- **THEN** the host MUST be classified as unparseable
- **AND** the host MUST NOT be selectable

#### Scenario: Connect or setup fails
- **WHEN** TCP connect or pytdx setup fails before a daily-bar response is received
- **THEN** the host MUST be classified as unreachable

#### Scenario: Refresh deadline cuts off remaining candidates
- **WHEN** the refresh deadline elapses before a candidate finishes
- **THEN** that candidate MUST be classified as unfinished
- **AND** unfinished MUST be counted separately from unreachable

### Requirement: Candidate Hosts Include Pytdx Built-In HQ List
The selector SHALL build the probe candidate set as the unique union of the project default HQ host list and the installed `pytdx` built-in HQ host list, keyed by `ip:port`.

#### Scenario: Broker HQ hosts are missing from the project shortlist
- **WHEN** `pytdx.config.hosts.hq_hosts` contains a host that is not in the project default list
- **THEN** that host MUST be included in the probe candidate set

#### Scenario: Duplicate addresses appear in both lists
- **WHEN** the same `ip:port` appears in both lists
- **THEN** the selector MUST probe it once

#### Scenario: Third-party library host lists are available
- **WHEN** mootdx, xmtdx, or eltdx host lists exist in the environment
- **THEN** the selector MUST NOT add those hosts solely because those libraries are installed

### Requirement: Concurrent Refresh Stays Within A Wall-Clock Budget
Host refresh MUST probe candidates concurrently, MUST bound its own wall-clock with a monotonic clock, and MUST finish in-flight socket cleanup inside that same budget. The configured deadline is the operational cap for scan plus cleanup; it is not an extra grace period after probing stops.

#### Scenario: Refresh uses concurrent probes
- **WHEN** host refresh starts
- **THEN** candidates MUST be probed concurrently rather than strictly serially
- **AND** the refresh MUST record monotonic wall-clock duration

#### Scenario: Refresh deadline elapses
- **WHEN** the refresh deadline elapses before every candidate has finished
- **THEN** the selector MUST keep selectable hosts whose results arrived before the deadline
- **AND** it MUST cancel probes that have not started
- **AND** results that arrive after the deadline MUST NOT update ranking or status
- **AND** refresh MUST return without waiting for the remaining probe threads to drain via `shutdown(wait=True)`
- **AND** in-flight probe sockets MUST be closed inside the same deadline
- **AND** refresh including that cleanup MUST complete within the configured deadline

#### Scenario: TCP is reachable but protocol reads are slow
- **WHEN** a candidate completes TCP connect inside the socket timeout
- **AND** subsequent setup or daily-bar reads remain outstanding when the refresh deadline elapses
- **THEN** that candidate MUST be unfinished rather than selectable
- **AND** refresh including cleanup MUST still complete within the configured deadline

#### Scenario: Connect is still in progress at the deadline
- **WHEN** a candidate has not finished TCP connect when the refresh deadline elapses
- **THEN** that candidate MUST be unfinished
- **AND** its socket MUST still be closed by the best-effort cleaner
- **AND** already-finished selectable hosts MUST remain published

#### Scenario: Refresh budget is distinct from source initialization
- **WHEN** `TdxSource` initialization runs host refresh, then opens a pool connection, then runs the shared health probe
- **THEN** the 8 second budget MUST apply only to host refresh including its cleanup
- **AND** pool connect and initialization health probe MAY use the configured connection timeout and MAY make total initialization longer than 8 seconds

### Requirement: Deadline Socket Cleanup Is Best-Effort Per Socket
Deadline cleanup MUST close each in-flight probe socket independently and MUST NOT call pytdx `disconnect()` as the sole closer. Installed pytdx 1.72 puts `shutdown()` and `close()` in one `try`; a `shutdown` failure skips `close`, and `raise_exception=True` can turn that into `TdxConnectionError`.

#### Scenario: Shutdown raises during deadline cleanup
- **WHEN** deadline cleanup calls `shutdown` on a probe socket and that call raises
- **THEN** cleanup MUST still attempt `close` on that socket
- **AND** cleanup MUST continue with remaining in-flight sockets
- **AND** the exception MUST NOT replace a completed probe result
- **AND** refresh MUST still return

#### Scenario: Probe result is already classified when cleanup fails
- **WHEN** a probe has already recorded a selectable or empty-bar result
- **AND** later socket cleanup raises
- **THEN** the recorded classification MUST stay unchanged

### Requirement: Refresh Mutex Is Separate From Ranking State
The selector SHALL use one refresh mutex for scans and keep the existing ranking lock for reads and publishes. The ranking lock MUST NOT surround network I/O. The refresh mutex MUST be acquired by every refresh entry, including initialization, `_reconnect()`, and expired `get_connection` refreshes. The existing non-reentrant manager `_lock` MUST NOT be held across `refresh()`.

#### Scenario: Refresh publishes ranks without scanning under the ranking lock
- **WHEN** a host refresh is scanning candidates
- **THEN** the ranking lock MUST NOT be held during connect or daily-bar I/O
- **AND** the ranking lock MUST be taken only to read or publish ranking fields

#### Scenario: Expired refresh overlaps a direct refresh
- **WHEN** one thread enters `refresh()` because `needs_refresh()` is true
- **AND** another thread enters `refresh()` from initialization or `_reconnect()` at the same time
- **THEN** the two calls MUST share the same refresh mutex
- **AND** they MUST NOT deadlock
- **AND** they MUST NOT scan the candidate set in parallel
- **AND** the published ranking MUST come from exactly one completed scan

### Requirement: Connection Pool Uses Only The Latest Selectable Hosts
The pytdx connection pool SHALL take hosts only from the selectable set produced by the latest completed refresh, ranked by probe latency, and SHALL NOT keep serving a thread-local host after that host leaves the selectable set.

#### Scenario: Fast empty-bar host and slower selectable host both exist
- **WHEN** refresh completes with one low-latency empty-bar host and one higher-latency selectable host
- **THEN** the first `get_ip` result MUST be the selectable host

#### Scenario: Runtime failover among selectable hosts
- **WHEN** the current selectable host is reported failed
- **THEN** the pool MUST switch to the next selectable host
- **AND** it MUST NOT switch to an empty-bar, unparseable, unreachable, transport-failed, or unfinished host

#### Scenario: All selectable hosts are blacklisted
- **WHEN** every currently selectable host has been blacklisted
- **THEN** the selector MAY clear blacklist only for hosts that were selectable in the latest refresh
- **AND** it MUST NOT revive empty-bar hosts as selectable without a new successful daily-bar probe

#### Scenario: No selectable host exists after refresh
- **WHEN** refresh finds zero selectable hosts
- **THEN** pytdx initialization and later connection requests MUST fail with builtin `ConnectionError`
- **AND** the error text MUST include `无法连接任何服务器`
- **AND** the selector MUST NOT succeed by returning a hard-coded host such as `180.153.18.170`

#### Scenario: Zero selectable hosts let backup sources take over
- **WHEN** factory initialization runs with pytdx refresh returning zero selectable hosts and BaoStock enabled
- **THEN** pytdx MUST NOT be registered as an initialized source
- **AND** BaoStock MUST still initialize
- **AND** A-share stock daily routing MUST be able to use BaoStock without a live pytdx instance

#### Scenario: Cached connection is no longer selectable
- **WHEN** a thread already holds a connection to a host
- **AND** the latest refresh no longer marks that host selectable
- **THEN** the next `get_connection` call MUST discard that cached connection before use
- **AND** it MUST open a connection to a currently selectable host, or fail if none exist

### Requirement: Expired Rankings Are Refreshed Through An Explicit Entry
The 24 hour refresh interval SHALL be enforced by a production call path that invokes `needs_refresh()` and coalesces concurrent refresh requests into one scan.

#### Scenario: Refresh interval expires during a live process
- **WHEN** the configured refresh interval has elapsed since the last completed refresh
- **AND** a connection is requested
- **THEN** the selector MUST run exactly one host refresh before serving that request

#### Scenario: Concurrent requests observe an expired ranking
- **WHEN** multiple threads request a connection while `needs_refresh()` is true
- **THEN** the candidate set MUST be scanned once
- **AND** the other threads MUST wait for that refresh instead of starting additional full scans

#### Scenario: Direct refresh is the same mutex as expired refresh
- **WHEN** `_initialize_impl` or `_reconnect` calls `refresh()` while `get_connection` is also refreshing
- **THEN** both entries MUST wait on the same refresh mutex
- **AND** ranking publication MUST occur only after that mutex holder finishes one scan

### Requirement: Health Check Uses The Same Parseable-Bar Contract
Host refresh probes, initialization verification, and `health_check` SHALL share one parseable daily-bar success contract, including fallback to the second liquid symbol.

#### Scenario: Initialization verification follows a Shenzhen-only selectable host
- **WHEN** refresh marked a host selectable because only `000001` on SZSE returned a parseable daily bar
- **THEN** initialization verification and `health_check` MUST treat that host as healthy
- **AND** they MUST NOT fail solely because a follow-up request for `600000` on SSE is empty

#### Scenario: Health check sees a non-empty malformed bar
- **WHEN** the only daily-bar response is non-empty but date or an OHLC field is not parseable
- **THEN** health check MUST NOT treat the connection as healthy unless the fallback symbol yields a parseable bar

#### Scenario: Delisted stock returns empty bars on a healthy host
- **WHEN** a fetch for one instrument returns empty daily bars
- **AND** the shared health probe still finds a parseable bar for a liquid symbol on that same connection
- **THEN** the host MUST NOT be blacklisted solely because of that empty instrument result

### Requirement: Refresh Diagnostics Distinguish Probe Outcomes
Refresh logging MUST report counts of selectable, empty-bar, unparseable, transport-failed, unreachable, and unfinished hosts, the chosen host when one exists, and monotonic refresh duration, without logging bar payloads.

#### Scenario: Mixed probe outcomes including unfinished hosts
- **WHEN** refresh finishes with selectable, empty-bar, and unfinished hosts
- **THEN** the log MUST include each of those counts
- **AND** unfinished MUST NOT be added into the unreachable count
- **AND** it MUST include the selected `ip:port` when at least one host is selectable
- **AND** it MUST include refresh duration
