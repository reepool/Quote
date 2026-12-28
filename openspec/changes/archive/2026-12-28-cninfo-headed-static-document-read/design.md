## Context

`attach_cninfo_access` already prefers headed Chrome for `https://static.cninfo.com.cn/`. The hop’s first attempt is still in-page `fetch` from the www homepage. That request is cross-origin. On 2026-09-16 the XDXR job’s `1225566315.PDF` returned hop `chrome_blocked` in ~100 ms, the mux logged “blocked by Wangsu”, set `static_sticky=proxy`, and the proxy then saved the 51 KiB PDF. A clean headed probe of the same URL the same morning succeeded. The hop classified a www-page 403 as terminal and never opened a document tab.

That classification is wrong for every current attach caller:

- XDXR / announcement-only triage (few small PDFs per day)
- Official-filing static GET
- Broker-risk retrieval
- `annual_report_asset_daily_update` / latest backfill, which already inject retriever `max_attachment_bytes = 200 MiB`, `per_source_concurrency = 1`, `source_requests_per_minute.cninfo = 30`, and `download_concurrency = 2`

The headed hop still caps bodies at 50 MiB and will `chrome_blocked` a year-end annual report the announcement-asset module is configured to store. In-page `arrayBuffer` + base64 evaluate of a 50–200 MiB PDF would stall the shared Chrome that www / data20 also use.

`nodriver.Tab.download_file()` is not a solution: it is another in-page `fetch` plus `<a download>`, and it writes `cwd/downloads`.

Sibling change `cninfo-headed-static-pdf-access` remains complete. This change supersedes two of its hop rules: “in-page 403 is `chrome_blocked`” and “cap at 50 MiB”.

## Goals / Non-Goals

**Goals:**

- Same-Chrome **document-level** read is the authority for static attachment bytes.
- In-page `fetch` may return a small usable body quickly; it MUST NOT finish the hop as blocked.
- One Chrome process; www homepage tab stays put; extra tabs close.
- Size ceiling at least the official annual-report bound (200 MiB). Large bodies do not go through evaluate JSON.
- Filing-season volume uses the existing Chrome lock and existing CNInfo acquisition pacing. One false 403 MUST NOT sticky the rest of the job onto proxy.
- Mux fallback table stays: hop `chrome_blocked` → proxy only; `chrome_unavailable` → TLS then proxy.

**Non-Goals:**

- Do not rewrite XDXR, annual-report acquire, official-filing parse/write, or announcement-asset orchestration.
- Do not add a download queue, second Chrome, worker pool, or project-wide download platform.
- Do not use `DceOfficialBrowserClient` or `nodriver.Tab.download_file()`.
- Do not raise `download_concurrency` or change `source_requests_per_minute`.
- Do not send `webapi` / `http` through headed Chrome.
- Do not grow `data_manager.py` / `scheduler/tasks.py` / `research/storage.py` / `api/routes.py`.
- Do not start a second Chrome when www homepage bootstrap is Wangsu (`chrome_unavailable` still uses TLS then proxy).

## Decisions

### 1. In-page success is optional; in-page failure is never terminal

```text
in-page binary fetch
  usable %PDF- / trusted HTML / 404 / 410     → hop success (fast path)
  any other live result (403, CORS, empty, opaque, unreadable, >2 MiB abort)
                                              → document-level read
document-level read
  usable / 404 / 410 / 3xx (allow_redirects=False) → hop success
  over headed ceiling                         → hop success + HTTP 413
  Wangsu / empty / unreadable on a live Chrome → chrome_blocked
  dead Chrome                                 → chrome_unavailable
```

Alternative considered: keep 403 as terminal and only CORS-fallback (current code). Rejected; production already did that and skipped the tab that would have worked.

Alternative considered: skip in-page entirely. Rejected for small XDXR PDFs on a fresh session (~100 ms). Keep it as a cheap first try only.

### 2. Document-level read = new tab + CDP response body, not a second fetch

Authoritative path:

1. Enable Fetch (or Network) **once per Chrome lifetime**, URL pattern `https://static.cninfo.com.cn/*`, stage Response. Always `continue` so www JSON is never paused.
2. Open `browser.get(url, new_tab=True)` with `Referer: https://www.cninfo.com.cn/` on that tab only. When the caller passed `allow_redirects=False`, Fetch SHALL return the first static response as hop `success` with that HTTP 3xx. Chrome’s own follow, or an off-host final body, is not a usable attachment and is not `chrome_blocked`; the retriever keeps approved-host checks.
3. Take the document response body via `Fetch.getResponseBody` / Network body. Classify it with the existing usable-PDF / trusted-HTML / 404 / Wangsu rules. An in-page 403 followed by document-level 404 / 410 is hop `success` with that status.
4. Close the extra tab in `finally`. Never navigate the homepage tab.

If Chrome treats the PDF as a download (no document body):

- `Browser.setDownloadBehavior(allow)` into a **hop-scoped temp dir**
- Wait for the finished file, read up to the size ceiling, delete the file and directory
- Do not write `cwd/downloads` or announcement archive roots

Do not call `nodriver.Tab.download_file()`.

`Network.loadNetworkResource` from the www **frame** stays optional and MUST NOT be treated as authority: it is still a cross-origin frame load.

Alternative considered: only CDP `loadNetworkResource`. Rejected; it shares the www frame’s CORS/403.

Alternative considered: a second headed Chrome per PDF. Rejected; violates one-process and would restart www.

### 3. Size and timeout match official annual-report storage, not the XDXR 50 MiB default

- Headed static ceiling SHALL be at least `official_announcement_assets.storage.max_attachment_bytes` (200 MiB today).
- Caller/retriever `max_attachment_bytes` still applies above the hop (annual-report already overrides the retriever to 200 MiB).
- In-page evaluate SHALL abort without a full base64 payload once it has seen more than 2 MiB (Content-Length is often missing). That abort is an unusable in-page result and MUST continue to document-level read. Do not wait for a complete 80–200 MiB `arrayBuffer`.
- Static document-level timeout SHALL be at least 120 seconds, even if the caller passed 20 seconds. Www / data20 keep their existing timeout.
- The shared CNInfo attachment policy used by `AnnouncementAttachmentRetriever` (`config/10_research.json` announcements `request_timeout_seconds`, currently 20) SHALL be raised to at least 120 seconds so the retriever does not cancel a headed document read. Annual-report already copies that policy when it overrides `max_attachment_bytes`; it SHALL NOT put the timeout back to 20.
- Oversized above the effective ceiling is hop **`success` with HTTP 413** (same “definitive status, do not fail over” pattern as 404/410). The hop still reports only `success` / `chrome_blocked` / `chrome_unavailable`. It SHALL NOT be `chrome_blocked` and SHALL NOT set `static_sticky=proxy`. `AnnouncementAttachmentRetriever` currently retries any HTTP status other than 404/410; it SHALL treat 413 as terminal, same as 404/410, so a 201 MiB year-end PDF is not fetched three times. The retriever already maps size failures to `attachment_size_limit_exceeded` when it sees the body.

Alternative considered: keep 50 MiB and let proxy take year-end PDFs. Rejected; the user required headed-first for the same factory, including annual-report season.

### 4. Volume uses the existing lock; do not add throughput machinery

Annual-report CNInfo downloads are already `per_source_concurrency = 1` and 30 requests/minute. The mux Chrome lock already serializes headed work. Two `download_concurrency` workers will queue on that lock. That is the intended safety property for filing season: one document-level GET at a time per process, www session kept, extra tab closed before the next GET.

Do not start a second Chrome to raise throughput. Do not change acquisition rpm in this change.

`static_sticky=proxy` still means “document-level headed failed; stop probing headed for later static GETs in this process.” A www-page 403 that continues to a successful document read MUST NOT set that sticky.

### 5. Logging names the path; mux wording must not say Wangsu early

Hop logs SHALL include `path` (`in_page` | `document_fetch` | `document_download`), HTTP status, byte length, and elapsed. “Wangsu” only after the document-level body is a 403 / `ws-action` page.

Mux log `headed Chrome blocked by Wangsu on static` SHALL change to a path-aware line that does not claim Wangsu unless the hop said so.

Snapshot `static_sticky` is unchanged.

### 6. Callers stay attach-only

XDXR documents, announcement-asset acquire, broker-risk, and official-filing static GET already call `attach()` or inherit an attached session. This change does not add a second downloader and does not grow announcement-asset service code.

## Risks / Trade-offs

- [New-tab PDF opens Chrome’s viewer and a second `fetch` still 403s] → Authority is the intercepted **document** response, not a second in-page fetch.
- [Chrome downloads the PDF instead of rendering it] → Hop-scoped `setDownloadBehavior` + delete after read.
- [Fetch.enable pauses www/data20] → Pattern is static host only; every paused request is continued; enable once, disable on Chrome close.
- [200 MiB body in evaluate JSON stalls the shared Chrome] → Evaluate capped at 2 MiB; large files use CDP body or temp download.
- [120 s document timeout held during filing season] → Serialized on the existing lock and 30 rpm; one extra tab at a time; close immediately.
- [One real document-level Wangsu 403 stickies the rest of annual-report onto proxy] → Accepted and unchanged mux rule; better than today’s false sticky after the first in-page 403. Proxy remains the backup.
- [One oversized PDF stickies the rest of filing season onto proxy] → Oversized is not `chrome_blocked`; later files still try headed Chrome.
- [Retriever 20 s timeout cancels a 120 s document read] → Raise CNInfo attachment `request_timeout_seconds` to ≥ 120; hop also floors document-level timeout at 120 s.
- [Homepage bootstrap Wangsu blocks all headed static] → Accepted; `chrome_unavailable` → TLS then proxy; no second Chrome.
- [Temp download left on disk] → Hop-scoped directory, delete in `finally`, never `cwd/downloads`.
- [Sibling spec still says in-page 403 is `chrome_blocked`] → This change ships the replacement requirements; implementers MUST follow this change, not the completed sibling’s old hop scenarios.

## Migration Plan

1. Change hop classification: any unusable in-page result continues to document-level read.
2. Add Fetch-intercept + extra-tab (and download fallback) inside `cninfo_headed_chrome.py`. Keep www fetch unchanged.
3. Raise hop size ceiling to ≥ 200 MiB; abort in-page evaluate at 2 MiB; static document timeout ≥ 120 s; raise CNInfo attachment retriever timeout to ≥ 120 s.
4. Fix mux log wording. Do not change the fallback table.
5. Injected unit tests listed in tasks.md. Default CI does not hit the live CDN.
6. Operator/dev write-free `attach().get` of the known small PDF **and** one >2 MiB static PDF if available, after www traffic on the same session.
7. Rollback: `QUOTE_CNINFO_ACCESS_MODE=chrome_tls`.

## Open Questions

- Locked for this change: 2 MiB in-page abort, 120 s document-level and retriever timeout, 200 MiB hop ceiling, oversized is hop `success` with HTTP 413 (retriever treats 413 as terminal). Tune later without a second factory.
- Out of scope: whether `unify-cninfo-access-modes` tasks 6.2 / 6.3 (official L1 flags, announcement-scan asyncio) stay unchecked. This change does not own them.
