## MODIFIED Requirements

### Requirement: Headed Hop Returns Binary-Safe Attachment Bytes
The headed-Chrome hop SHALL fetch HTTPS static CNInfo attachments using the same hop module that serves www / data20. It SHALL return raw response bytes without a UTF-8 text round-trip. Hop `success` means a definitive HTTP response that is not a Wangsu block **after the hop has finished its static read**, including the document-level read when in-page `fetch` is unusable: a usable attachment body (`%PDF-` or trusted historical HTML), HTTP 404 / 410 / 413, or HTTP 3xx when `allow_redirects=False`. An in-page 403, CORS failure, opaque response, empty body, or unreadable 200 / 206 SHALL continue to a same-Chrome document-level read and SHALL NOT by itself be `chrome_blocked`. A Wangsu block page (`403`, title/body `403 Forbidden`, or `ws-action`) from the **document-level** read SHALL be `chrome_blocked`. An HTTP 200/206 document-level body that is empty or neither PDF nor trusted HTML SHALL be `chrome_blocked` so the mux applies backup hops. A live Chrome that still cannot read the static body after the document-level read SHALL report `chrome_blocked`. A body over the headed ceiling SHALL be hop `success` with HTTP 413 and SHALL NOT be `chrome_blocked`. A dead or unusable Chrome SHALL report `chrome_unavailable`. It SHALL NOT start a second browser product or import `DceOfficialBrowserClient`. It SHALL NOT run two headed Chrome processes at once; a new static runtime MAY replace a Chrome that www already stopped. The headed size ceiling SHALL be at least 200 MiB.

#### Scenario: PDF bytes survive the headed hop
- **WHEN** headed Chrome retrieves a static CNInfo PDF
- **THEN** the response `content` SHALL start with `%PDF-`
- **AND** the hop SHALL NOT decode the body as text and re-encode it as UTF-8

#### Scenario: In-page Wangsu HTML is not a finished hop
- **WHEN** in-page `fetch` receives HTTP 403 or a Wangsu block page for a static URL
- **THEN** the hop SHALL continue to a document-level read
- **AND** it SHALL NOT report `chrome_blocked` from that in-page result alone
- **AND** the mux SHALL NOT treat the in-page page as a successful attachment

#### Scenario: Document-level Wangsu HTML is chrome_blocked
- **WHEN** the document-level read receives HTTP 403 or a Wangsu block page for a static URL
- **THEN** the hop SHALL report `chrome_blocked`
- **AND** the mux SHALL NOT treat that page as a successful attachment

#### Scenario: Unusable in-page body stays in the hop
- **WHEN** in-page `fetch` from the www homepage cannot return a usable static body because of CORS, an opaque response, HTTP 403, an empty body, or an unreadable 200 / 206
- **THEN** the hop SHALL try a same-Chrome document-level read
- **AND** if the document-level read is over the headed ceiling it SHALL report `success` with HTTP 413
- **AND** if that read is a live-Chrome Wangsu / empty / unreadable body it SHALL report `chrome_blocked`
- **AND** if Chrome is dead or unusable it SHALL report `chrome_unavailable`
- **AND** it SHALL NOT open a second Chrome implementation or a second concurrent Chrome process

#### Scenario: Redirect policy stays host-safe
- **WHEN** a caller GETs a static URL with `allow_redirects=False`
- **THEN** the hop SHALL return the first static response as hop `success` with that HTTP 3xx
- **AND** it SHALL NOT treat Chrome’s own redirect follow, or an off-host final body, as a usable attachment
- **AND** if Chrome already left `static.cninfo.com.cn`, the hop SHALL still surface a 3xx (or equivalent first redirect) and SHALL NOT report `chrome_blocked`
- **AND** `AnnouncementAttachmentRetriever` SHALL keep its approved-host check

#### Scenario: Missing document is not a Wangsu block
- **WHEN** headed Chrome receives HTTP 404 or 410 for a static URL
- **THEN** the hop SHALL report `success` with that status code
- **AND** the mux SHALL NOT treat it as `chrome_blocked` and SHALL NOT retry Chrome TLS or proxy
- **AND** `AnnouncementAttachmentRetriever` SHALL keep classifying it as a terminal `attachment_http_404` or `attachment_http_410`

#### Scenario: Trusted HTML matches the retriever signature
- **WHEN** headed Chrome returns historical announcement HTML from static CNInfo
- **THEN** a usable HTML body SHALL match the retriever signature (`<!doctype html`, `<html`, `<head`, or `<body`, or `text/html`)
- **AND** a Wangsu "403 Forbidden" HTML page SHALL NOT be treated as trusted historical HTML

#### Scenario: Annual-report size is not capped at 50 MiB
- **WHEN** headed Chrome returns a usable static PDF larger than 50 MiB and at most 200 MiB
- **THEN** the hop SHALL report `success`
- **AND** it SHALL NOT treat 50 MiB as the headed ceiling

#### Scenario: Oversized static body does not sticky proxy
- **WHEN** the static body exceeds the headed ceiling
- **THEN** the hop SHALL report `success` with HTTP 413
- **AND** it SHALL NOT report `chrome_blocked`
- **AND** the mux SHALL NOT set `static_sticky=proxy`
- **AND** `AnnouncementAttachmentRetriever` SHALL treat 413 as terminal

#### Scenario: Headed hop reports outcomes only
- **WHEN** the mux asks the headed hop for an HTTPS static URL
- **THEN** that hop SHALL report `success`, `chrome_blocked`, or `chrome_unavailable`
- **AND** HTTP 404, 410, 413, and 3xx SHALL be reported as `success` with that status
- **AND** the mux SHALL apply the production fallback only for `chrome_blocked` and `chrome_unavailable`
- **AND** the mux SHALL NOT use the standalone headed factory's headed-to-proxy `request()` as the production hop

### Requirement: Blocked Versus Unavailable Fallback Matches The Www Mux
When preferred mode is `headed_chrome`, a live headed session that is `chrome_blocked` on static **after the document-level read** SHALL fall back to `akshare_proxy_patch` only. An in-page 403 that later succeeds at document-level SHALL NOT set that sticky. Headed Chrome that never started or is unusable SHALL fall back to Chrome TLS then proxy. Those sticky choices SHALL NOT force first-party www onto the static proxy sticky, and a www proxy sticky SHALL NOT force static to skip headed Chrome except when Chrome is unusable for the whole runtime.

#### Scenario: Static headed block goes to proxy and skips TLS
- **WHEN** headed Chrome has started and bootstrapped
- **AND** a static request is `chrome_blocked` after the document-level read
- **THEN** the mux SHALL retry that request through `akshare_proxy_patch`
- **AND** it SHALL NOT send Chrome TLS for that retry
- **AND** later HTTPS `static.cninfo.com.cn` requests in the same process SHALL use proxy without another headed or TLS probe first
- **AND** later first-party www requests SHALL NOT be forced onto that static proxy sticky
- **AND** a successful proxy response SHALL expose `access_mode` as `proxy_patch`

#### Scenario: In-page 403 success does not sticky proxy
- **WHEN** in-page `fetch` returns HTTP 403
- **AND** the document-level read reports hop `success`
- **THEN** the mux SHALL NOT set `static_sticky=proxy`
- **AND** later HTTPS static requests in that process SHALL still try headed Chrome

#### Scenario: Unavailable Chrome uses the TLS stack for static
- **WHEN** headed Chrome cannot start, cannot bootstrap the www homepage, or is unusable after its one dead-session restart
- **AND** a caller GETs an HTTPS static URL
- **THEN** the mux SHALL use Chrome TLS first and `akshare_proxy_patch` on HTTP 403
- **AND** the hop SHALL NOT start a second Chrome only for that PDF
- **AND** later www and static requests in that process SHALL NOT restart headed Chrome

#### Scenario: Static proxy still accepts PDF
- **WHEN** static fallback uses `akshare_proxy_patch`
- **THEN** the acceptor SHALL accept a PDF or trusted historical HTML body
- **AND** it SHALL reject a Wangsu block page and a JSON API payload

#### Scenario: Www proxy sticky does not skip static headed Chrome
- **WHEN** the runtime is already sticky-preferring www proxy after a first-party www block
- **AND** headed Chrome is not marked unusable
- **AND** a caller GETs an HTTPS static URL with preferred mode `headed_chrome`
- **THEN** the mux SHALL still try headed Chrome for that static URL
- **AND** it SHALL NOT reuse the www `_headed_fetch` early-return that skips Chrome whenever `www_sticky=proxy`
- **AND** if www fallback already stopped the shared Chrome process, static MAY start a replacement headed runtime
- **AND** it SHALL NOT keep the stopped www Chrome running in parallel
- **AND** later www requests SHALL stay on the www proxy sticky

#### Scenario: Static block does not stop www Chrome
- **WHEN** a static request is `chrome_blocked`
- **THEN** the mux SHALL set static sticky to proxy
- **AND** it SHALL NOT call `stop_headed()` and SHALL NOT set `www_sticky=proxy`
- **AND** later first-party www requests MAY still use the live headed Chrome

#### Scenario: Chrome-unavailable sticky skips headed Chrome for static
- **WHEN** the runtime has already marked headed Chrome unusable (`chrome_tls` stack)
- **AND** a caller GETs an HTTPS static URL
- **THEN** the mux SHALL skip headed Chrome
- **AND** it SHALL use Chrome TLS first and `akshare_proxy_patch` on HTTP 403

#### Scenario: Exhausted static hops surface the HTTP error
- **WHEN** headed Chrome is `chrome_blocked` and proxy raises or is rejected
- **OR** headed Chrome is unusable and Chrome TLS returns HTTP 403 and proxy raises or is rejected
- **THEN** the mux SHALL return that HTTP 403 or raise
- **AND** it SHALL NOT convert the failure into HTTP 200 with an empty or HTML-error body

#### Scenario: Static headed work stays loop-safe
- **WHEN** mux `request()` for a static URL runs on a live asyncio loop
- **THEN** the mux SHALL hop only the headed-Chrome work to a worker thread before taking the shared Chrome lock
- **AND** it SHALL use the same loop-safe path as www / data20
