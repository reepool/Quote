## 1. Mux Contract And Mode Switch

- [x] 1.1 Extend `attach_cninfo_access` into the only production mux. Resolve mode as attach argument, then non-empty `QUOTE_CNINFO_ACCESS_MODE`, then `research_config.sources.cninfo.access.preferred_mode`, then `headed_chrome`; raise on an invalid mode; accept explicit `preferred_mode` / headed / TLS / proxy injections so tests do not start Chrome.
- [x] 1.2 Route by host/path: allowlisted first-party www (including any `/data20/` path) uses the preferred mode; unallowlisted www, `webapi`, and `http` never enter headed Chrome and use the chrome_tls stack; HTTPS `static.cninfo.com.cn` headed-first is owned by `cninfo-headed-static-pdf-access`; exact `/` is not a prefix; AkShare `*_cninfo` stay outside the mux.
- [x] 1.3 Stop disabling Chrome TLS / headed policy when a caller injects a session; keep inner-session `__getattr__` forwarding; do not leave `wrap_cninfo_proxy_fallback` as a second production factory.

## 2. Split Fallback And Shared Runtime

- [x] 2.1 Make the headed hop report `success` / `chrome_blocked` / `chrome_unavailable` only. The mux applies production fallback; do not call the standalone headed-to-proxy `request()` as the production hop.
- [x] 2.2 When Chrome is connected but blocked, retry through `akshare_proxy_patch` only, sticky-prefer that choice on the shared runtime for later first-party www from every attach session, stop headed Chrome, and do not force static/webapi onto that sticky or follow with Chrome TLS / Python `requests` TLS.
- [x] 2.3 When Chrome never starts or is unusable after the one dead-session restart, use the full `chrome_tls` stack and sticky-prefer that stack on the same runtime. Treat HTTP 200 data20 logical 429 as transport success. Keep mux proxy independent of `supports_proxy_patch` / `allow_paid_proxy`. Accept JSON and `/new/disclosure/` HTML on www proxy fallback.
- [x] 2.4 Lazily share at most one headed Chrome runtime across attach sessions, serialize in-page requests, hop off a running loop before taking the lock, reuse an existing `DISPLAY`, and provide a test reset/inject hook that does not stop a DCE display.

## 3. Compatibility And Existing Callers

- [x] 3.1 Keep drop-in response fields current callers already read, including `reason`; `access_mode` is an added attribute, not a thinner replacement object.
- [x] 3.2 Leave announcement, shareholder, and official-filing parse/write owners and the `cninfo` adaptive throttle unchanged; do not import `DceOfficialBrowserClient`, rewrite announcement scan to `to_thread`, migrate operator raw-`requests` scripts, or grow `data_manager.py` / `scheduler/tasks.py` / `research/storage.py` / `api/routes.py`.
- [x] 3.3 Add `research_config.sources.cninfo.access` and document `chrome_tls` plus the env override as the rollback / standby switch.

## 4. Tests And Verification

- [x] 4.1 Add mux unit tests for preferred-mode selection, invalid mode, argument/env/config precedence, `/data20/` admission, unallowlisted www → TLS, static/webapi never headed, injected-session policy, blocked-Chrome → runtime-wide www proxy-only, unavailable-Chrome → runtime-wide TLS+proxy, logical 429 is not blocked, proxy HTML accept, shared runtime + serialization, loop-safe `request()`, `headless=true` refuse, response `reason`, and `access_mode`.
- [x] 4.2 Move `test_cninfo_http.py` off production `wrap()` if needed, invert or replace `test_attach_cninfo_access_does_not_construct_headed_chrome`, and keep headed-Chrome hop tests plus announcement 403 tests passing.
- [x] 4.3 Run the focused unit tests. If a display/Chrome environment is available, exercise `attach_cninfo_access()` against one data20 URL, one announcement POST, and one static URL without writing research snapshots.

## 5. Direct Hop Preferred; Backup Providers Stay

- [x] 5.1 Document on `attach_cninfo_access` that it is the preferred first-party hop and a reusable module, not a replacement for existing backup providers or parse/write owners.
- [x] 5.2 Add simulated shareholder incremental tests: cninfo success does not call akshare; cninfo raise or empty/incomplete scope continues to akshare on the existing resolver/registry.
- [x] 5.3 Add a simulated financial repair test: cninfo_data20 source/transport failure leaves the target unready and the existing router attempts THS/Sina. Do not add a second repair owner.
- [x] 5.4 Add a mux unit test that exhausted hops (headed blocked + proxy raise, and chrome_tls 403 + proxy raise) return HTTP 403 or raise instead of a covered HTTP 200 empty body.
- [x] 5.5 Re-run the write-free `attach_cninfo_access()` probe for one data20 GET, one announcement POST, and one static URL when a display/Chrome environment is available. Do not add a default-CI live network test. Observed 2026-09-15: data20 and announcement `headed_chrome` HTTP 200 JSON; static stayed on `chrome_tls` (sample PDF URL 404, hop correct).

## 6. Later: First Job And Official Data20 Gate

- [x] 6.1 Surface a per-job `cninfo_access` snapshot (preferred mode, seen hops, sticky, request count) on shareholder incremental and financial disclosure results and Telegram reports so an operator can observe the new hop when running those two daily jobs. Do not run the production jobs in this slice. Rollback remains `QUOTE_CNINFO_ACCESS_MODE=chrome_tls`.
- [x] 6.2 （生产观察结项，2026-12-28）2026-09-16 上线后已稳定运行 3+ 个月；近期日志实测 `financial_disclosure_incremental_sync`（2026-12-27：6/6 `headed_chrome`、`sticky=none`）与 `shareholder_incremental_sync`（2026-12-28：244/244 `headed_chrome`、`sticky=none`）全部健康。决策维持现状：21:45 披露增量已通过 `attach_cninfo_access` 优先走 `cninfo_data20` 且保留 THS/Sina 备用，`official_structured_sources` / `sources.cninfo.financial_statements` 保持关闭，后续若启用单独按业务数据口径立项。
- [x] 6.3 （可选后续项关闭，2026-12-28）公告扫描离主循环拆分属非 mux 项，且 2.4 已实现运行中事件循环自动切 worker 线程防阻塞、核心重任务已由 `isolate-long-tasks-from-api-event-loop` 隔离；不再阻塞本接入层 change 归档。

## 7. Attachment Downloads Join The Mux

Superseded for headed-first static PDF by `cninfo-headed-static-pdf-access`. This section only landed attach() + TLS/proxy accept.

- [x] 7.1 Default CNInfo `AnnouncementAttachmentRetriever` sessions call `attach_cninfo_access`. Injected sessions stay unwrapped. Headed-first static PDF moved to `cninfo-headed-static-pdf-access`.
- [x] 7.2 Static proxy accept allows PDF and trusted historical HTML and rejects Wangsu block pages and JSON API payloads. Chrome TLS forwards `allow_redirects`.
- [x] 7.3 Tests: retriever attaches for cninfo and not for other sources; static 403 falls back to a proxy PDF; static proxy rejects Wangsu HTML; existing attachment tests still pass. Observed 2026-09-16: 600629 `1225566315.PDF` and 002523 sample both `proxy_patch` HTTP 200 `%PDF-1.7` through the retriever. Headed-first static tests belong to `cninfo-headed-static-pdf-access`.
