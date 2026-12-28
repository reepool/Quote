## 1. Hop Classification No Longer Finishes On In-Page 403

- [x] 1.1 Change `_static_result_needs_same_chrome_fallback` / `_static_binary_request` so any unusable in-page result (403, Wangsu HTML, CORS, opaque, empty, unreadable 200/206) continues to the same-Chrome native read. Do not report `chrome_blocked` from in-page alone. Rewrite `test_static_wangsu_and_empty_200_are_chrome_blocked` and the 200-status Wangsu HTML case so in-page 403 / empty is not terminal unless the document-level read also fails.
- [x] 1.2 Keep in-page binary `arrayBuffer` as a fast path only when the body is already usable and ≤ 2 MiB. Abort evaluate without a full base64 payload once more than 2 MiB have been seen, then continue to document-level read.
- [x] 1.3 Change mux log text so `chrome_blocked` is not labeled “Wangsu” unless the hop finished a document-level block. Do not change the fallback table (`chrome_blocked` → proxy only, `chrome_unavailable` → TLS then proxy).

## 2. Document-Level Read On The Same Chrome

- [x] 2.1 Add a same-Chrome document-level static read: enable Fetch/Network once per Chrome lifetime for `https://static.cninfo.com.cn/*` only, always continue paused requests, open `new_tab` with `Referer: https://www.cninfo.com.cn/`, take the document response body, close the tab in `finally` on every return (3xx, 413, blocked, unavailable, exception). Honor `allow_redirects=False`: return the first static 3xx as hop `success`; an off-host final body is not a usable attachment and is not `chrome_blocked`. In-page 403 then document 404/410 is hop `success`. Do not navigate the www homepage tab.
- [x] 2.2 If Chrome downloads the PDF instead of rendering it, use `Browser.setDownloadBehavior(allow)` into a hop-scoped temp dir, read up to the size ceiling, and delete the file and directory. Do not call `nodriver.Tab.download_file()`. Do not write `cwd/downloads`.
- [x] 2.3 Treat `Network.loadNetworkResource` from the www frame as optional only. It MUST NOT be the authority and MUST NOT skip the document-level read after an in-page 403.
- [x] 2.4 Dead Chrome during the document-level read reports `chrome_unavailable`. Live Chrome that still returns Wangsu / empty / unreadable after that read reports `chrome_blocked`. 404/410/413 and `allow_redirects=False` 3xx stay hop `success`.

## 3. Size, Timeout, And Volume Guards

- [x] 3.1 Raise the headed static ceiling from 50 MiB to at least 200 MiB (official annual-report storage bound). Oversized above that ceiling is hop `success` with HTTP 413. It MUST NOT be `chrome_blocked` or set `static_sticky=proxy`. In `AnnouncementAttachmentRetriever`, treat HTTP 413 as terminal (same as 404/410); do not retry it.
- [x] 3.2 Use a document-level timeout of at least 120 seconds even if the caller passed 20 seconds. Raise CNInfo attachment `request_timeout_seconds` in `config/10_research.json` to at least 120. Leave www / data20 hop timeouts unchanged. Do not put annual-report timeout back to 20 when overriding `max_attachment_bytes`.
- [x] 3.3 Keep headed static work on the existing Chrome lock. Do not start a second Chrome for annual-report throughput. Do not add a download queue or change `per_source_concurrency` / `source_requests_per_minute`.
- [x] 3.4 Log `path` (`in_page` | `document_fetch` | `document_download`), status, bytes, and elapsed. A successful document-level read after in-page 403 MUST NOT set `static_sticky=proxy`.

## 4. Tests, Probe, And Sibling Comments

- [x] 4.1 Add injected hop tests: in-page 403 → document `%PDF-` success and no proxy sticky; in-page 403 → document 404 success; in-page CORS/empty → document success; document 403 → `chrome_blocked` then mux proxy sticky; 404 not proxied; extra tab closed / homepage kept; body > 2 MiB does not use evaluate; 80 MiB usable PDF is success; oversized is hop `success` with 413 and not `chrome_blocked`; retriever treats 413 as terminal; `allow_redirects=False` off-host is not sticky; `download_file` is not called; `headless=true` still refused.
- [x] 4.2 Add injected mux tests: document-level success after in-page 403 leaves later static GETs on headed Chrome; two overlapping static GETs do not start a second Chrome; www / data20 still succeed after a static document read.
- [x] 4.3 Update comments in `cninfo_headed_chrome.py`, `cninfo_http.py`, and `docs/development/official_announcement_acquisition.md` that still say in-page 403 is terminal or the hop cap is 50 MiB. Keep the `unify-cninfo-access-modes` pointer that document-level classification is owned by this change. Do not rewrite announcement-asset / XDXR / filing parse-write owners. Do not grow `data_manager.py` / `scheduler/tasks.py` / `research/storage.py` / `api/routes.py`.
- [x] 4.4 Run the focused unit tests. If a display/Chrome host is available, write-free `attach_cninfo_access()` GET of the known small PDF after www traffic on the same session, and one >2 MiB static PDF if available. Default CI MUST NOT hit the live CDN. Rollback remains `QUOTE_CNINFO_ACCESS_MODE=chrome_tls`.
