## Why

Headed Chrome already reaches `static.cninfo.com.cn`, but the hop treats a www-page `fetch` 403 as a finished Wangsu block. That skips the same-Chrome document read, sets `static_sticky=proxy`, and dumps every later static GET onto the proxy. Daily XDXR only lost one PDF; annual-report season (`annual_report_asset_daily_update`, Jan–May, per-source concurrency 1, up to 200 MiB per file) would lose the whole CNInfo headed path. The hop must take a browser document-level read as the authority, and it must carry year-end PDF size and volume without a second Chrome or a new download platform.

## What Changes

- Keep `attach_cninfo_access` as the only production factory. Headed Chrome stays preferred for HTTPS `static.cninfo.com.cn`; Chrome TLS and `akshare_proxy_patch` stay backups.
- Inside the existing headed hop, stop treating in-page `fetch` 403 / empty / unreadable bodies as terminal `chrome_blocked`. Those results SHALL continue to a same-Chrome **document-level** read (Fetch/Network intercept of a new-tab navigation, or an equivalent Chrome-native body read). Only after that native read is a Wangsu block, empty, or unreadable MAY the hop report `chrome_blocked`. Over the size ceiling is hop `success` with HTTP 413, not `chrome_blocked`. The retriever SHALL treat 413 as terminal (no retry), same as 404/410.
- Do not use `nodriver.Tab.download_file()` (it is another in-page `fetch` and writes `cwd/downloads`).
- Do not navigate the www homepage tab away. Extra tabs MUST close. One Chrome process at a time. Do not start a second browser to raise annual-report throughput.
- Raise the headed static size ceiling to at least the official annual-report storage bound (currently 200 MiB). Do not keep the 50 MiB hop cap that would reject year-end PDFs the announcement-asset retriever already accepts. Large bodies MUST NOT go through in-page `arrayBuffer` + base64 evaluate. An oversized body is hop `success` with HTTP 413, not `chrome_blocked`, so one 201 MiB file MUST NOT sticky the rest of a filing-season job onto proxy and MUST NOT be retried three times.
- Document-level timeout SHALL be at least 120 seconds. The CNInfo attachment retriever timeout (today 20 s in `announcements.request_timeout_seconds`) SHALL also be at least 120 seconds, otherwise the retriever cuts the hop before a year-end PDF can finish. Do not leave hop-120 / retriever-20 as a silent contradiction.
- Static document reads MUST tolerate filing-season volume on the existing serialized Chrome lock and existing CNInfo pacing (`per_source_concurrency=1`, `source_requests_per_minute.cninfo`). Do not add a download queue, worker pool, or second hop.
- Log hop path / status / bytes / elapsed. Do not label a result “Wangsu” until the document-level read failed. Do not grow `data_manager.py` / `scheduler/tasks.py` / `research/storage.py` / `api/routes.py`.

## Capabilities

### New Capabilities

- `cninfo-headed-static-document-read`: Same-Chrome document-level read is the authority for HTTPS static CNInfo attachments. In-page `fetch` may succeed early on a small usable body; it MUST NOT finish the hop as blocked. The hop MUST serve daily XDXR / shareholder / financial / official-filing callers and filing-season annual-report downloads (size up to the official 200 MiB bound, serialized on one Chrome, existing acquisition pacing).

### Modified Capabilities

- `cninfo-headed-static-pdf`: In-page 403 / Wangsu HTML / empty 200 is no longer sufficient for hop `chrome_blocked`. The 50 MiB headed cap is replaced by a ceiling at least the official annual-report attachment bound. CORS-only fallback is replaced by “any unusable in-page body continues to document-level read”.
- `cninfo-unified-access`: Mux `static_sticky=proxy` still applies only after the headed hop reports `chrome_blocked`. Because that outcome now means document-level failure, a single www-page 403 MUST NOT sticky the rest of a filing-season job onto proxy.

## Impact

- Headed hop: `research/providers/cninfo_headed_chrome.py` (document-level static read, size/timeout, logging, extra-tab lifecycle).
- Mux: `research/providers/cninfo_http.py` (only if sticky/log text still claims Wangsu on every `chrome_blocked`; production fallback table unchanged).
- Inherited callers, no new loops: `AnnouncementAttachmentRetriever` (XDXR documents, announcement-asset / annual-report acquire, broker-risk), official-filing `session.get`. Retriever change is limited to timeout ≥ 120 and treating HTTP 413 as terminal (same as 404/410).
- Annual-report already overrides retriever `max_attachment_bytes` to 200 MiB; the hop MUST match that bound. CNInfo attachment `request_timeout_seconds` MUST rise from 20 to ≥ 120. Do not rewrite `research/announcement_assets`.
- Tests: rewrite current hop cases that treat in-page 403 / empty 200 as terminal `chrome_blocked` (`test_static_wangsu_and_empty_200_are_chrome_blocked` and the 200-status Wangsu HTML case). Add in-page 403 → document success; document 403 → proxy and sticky; oversized is 413 success and not sticky; retriever 413 is terminal; large-body path not evaluate; extra tab closed; www session kept; 404 still not proxied.
- Sibling `cninfo-headed-static-pdf-access` stays complete; this change supersedes its “in-page 403 is chrome_blocked” and “50 MiB cap” rules.
- Rollback remains `QUOTE_CNINFO_ACCESS_MODE=chrome_tls`.
