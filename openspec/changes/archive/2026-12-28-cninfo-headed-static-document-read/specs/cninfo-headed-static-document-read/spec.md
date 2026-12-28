## ADDED Requirements

### Requirement: Document-Level Read Is The Static Authority
The headed-Chrome hop SHALL treat a same-Chrome document-level read as the authority for `https://static.cninfo.com.cn/` attachment bytes. An in-page `fetch` from the www homepage MAY return hop `success` when the body is already a usable PDF, trusted historical HTML, or HTTP 404 / 410. An in-page 403, CORS failure, opaque response, empty body, or unreadable 200 / 206 SHALL NOT be hop `chrome_blocked`. The hop SHALL continue to a document-level read on the same Chrome process. The hop SHALL NOT call `nodriver.Tab.download_file()`. The hop SHALL NOT start a second browser product or a second concurrent Chrome process. The hop SHALL NOT import `DceOfficialBrowserClient`.

#### Scenario: In-page 403 continues to document-level success
- **WHEN** in-page `fetch` from the www homepage returns HTTP 403 or a Wangsu HTML page for an HTTPS static URL
- **AND** a same-Chrome document-level read then returns a usable `%PDF-` body
- **THEN** the hop SHALL report `success`
- **AND** the response `access_mode` SHALL be `headed_chrome`
- **AND** the mux SHALL NOT set `static_sticky=proxy`
- **AND** the mux SHALL NOT call Chrome TLS or proxy for that request

#### Scenario: In-page CORS or empty body continues to document-level read
- **WHEN** in-page `fetch` returns CORS, an opaque response, status `-1`, or an empty 200 / 206
- **THEN** the hop SHALL perform a document-level read on the same Chrome
- **AND** it SHALL NOT report `chrome_blocked` solely from that in-page result

#### Scenario: Document-level Wangsu is the only static chrome_blocked
- **WHEN** the document-level read on a live Chrome returns HTTP 403 or a Wangsu block page (`403 Forbidden` or `ws-action`)
- **THEN** the hop SHALL report `chrome_blocked`
- **AND** the mux SHALL retry proxy only and SHALL set `static_sticky=proxy`

#### Scenario: In-page 403 then document 404 is missing not blocked
- **WHEN** in-page `fetch` returns HTTP 403
- **AND** the document-level read returns HTTP 404 or 410
- **THEN** the hop SHALL report `success` with that status
- **AND** the mux SHALL NOT set `static_sticky=proxy`
- **AND** the mux SHALL NOT retry Chrome TLS or proxy

#### Scenario: Dead Chrome during document-level read is unavailable
- **WHEN** Chrome dies or becomes unusable during the document-level read
- **THEN** the hop SHALL report `chrome_unavailable`
- **AND** the mux SHALL use Chrome TLS then proxy
- **AND** the hop SHALL NOT start a second Chrome only for that attachment

#### Scenario: Nodriver download_file is not the static path
- **WHEN** the headed hop reads a static attachment
- **THEN** it SHALL NOT call `nodriver.Tab.download_file()`
- **AND** it SHALL NOT write the body to the process `cwd/downloads`

### Requirement: Extra Tab Does Not Displace The Www Session
A document-level static read SHALL keep the www homepage tab on `https://www.cninfo.com.cn/`. If the hop opens another tab, that tab SHALL be closed before the hop returns, including on failure. Fetch or Network interception SHALL match only `https://static.cninfo.com.cn/*` and SHALL continue every paused request so www / data20 work is not stalled.

#### Scenario: Homepage tab stays on www
- **WHEN** the hop performs a document-level static GET
- **THEN** the existing www homepage tab SHALL remain on an allowlisted www URL
- **AND** later www / data20 in-page requests MAY reuse that tab

#### Scenario: Extra tab is always closed
- **WHEN** the hop opens a new tab for a static URL
- **THEN** it SHALL close that tab before the hop returns, including on 3xx, 413, `chrome_blocked`, `chrome_unavailable`, or exception
- **AND** it SHALL NOT leave a second tab open for the next caller

#### Scenario: Fetch intercept does not pause www
- **WHEN** Fetch or Network interception is enabled for static CNInfo
- **THEN** the URL pattern SHALL be limited to `https://static.cninfo.com.cn/*`
- **AND** every intercepted request SHALL be continued
- **AND** a www `/data20/` or announcement POST SHALL NOT remain paused

#### Scenario: Document-level read honors redirect policy
- **WHEN** a caller GETs a static URL with `allow_redirects=False`
- **AND** the hop uses a document-level read
- **THEN** the hop SHALL surface the first static response as hop `success` with that HTTP 3xx
- **AND** it SHALL NOT treat an off-host final body as a usable attachment
- **AND** it SHALL NOT report `chrome_blocked` solely because Chrome followed a redirect
- **AND** `AnnouncementAttachmentRetriever` SHALL keep its approved-host check

### Requirement: Static Size And Timeout Serve Annual-Report Attachments
The headed static hop SHALL accept attachment bodies up to at least the official annual-report storage bound (200 MiB). It SHALL NOT keep a 50 MiB hop-only ceiling that rejects a PDF the announcement-asset retriever already accepts. In-page `arrayBuffer` plus base64 evaluate SHALL abort without a full payload once more than 2 MiB have been seen and SHALL continue to the document-level read. Document-level reads SHALL use a timeout of at least 120 seconds even if the caller passed a shorter timeout. The CNInfo `AnnouncementAttachmentRetriever` policy `request_timeout_seconds` SHALL be at least 120 seconds. Oversized bodies above the effective ceiling SHALL be hop `success` with HTTP 413. They SHALL NOT be `chrome_blocked`. `AnnouncementAttachmentRetriever` SHALL treat HTTP 413 as a terminal attachment error, same as 404 / 410, and SHALL NOT retry it.

#### Scenario: Year-end PDF under 200 MiB is not hop-capped at 50 MiB
- **WHEN** headed Chrome document-level read returns a usable PDF of 80 MiB
- **AND** the caller retriever limit is 200 MiB
- **THEN** the hop SHALL report `success` with those bytes
- **AND** it SHALL NOT classify the body as oversized solely because it exceeds 50 MiB

#### Scenario: Large PDF does not use in-page evaluate
- **WHEN** the in-page read has seen more than 2 MiB, or the expected body is larger than 2 MiB
- **THEN** the hop SHALL abort that evaluate without a full base64 payload
- **AND** it SHALL obtain bytes from the document-level read
- **AND** it SHALL NOT encode an 80–200 MiB body as in-page evaluate JSON

#### Scenario: Oversized body is HTTP 413 success not chrome_blocked
- **WHEN** the static body exceeds the effective headed ceiling (at least 200 MiB)
- **THEN** the hop SHALL report `success` with HTTP 413
- **AND** it SHALL NOT report `chrome_blocked`
- **AND** the mux SHALL NOT set `static_sticky=proxy`
- **AND** the mux SHALL NOT retry Chrome TLS or proxy for that request
- **AND** `AnnouncementAttachmentRetriever` SHALL treat 413 as terminal and SHALL NOT retry it
- **AND** a later static GET in that process SHALL still try headed Chrome

#### Scenario: Retriever timeout does not cancel a document-level year-end PDF
- **WHEN** `AnnouncementAttachmentRetriever` downloads a CNInfo static PDF
- **THEN** its policy `request_timeout_seconds` SHALL be at least 120
- **AND** the hop document-level timeout SHALL be at least 120 seconds even if a caller passed 20 seconds

### Requirement: Filing-Season Volume Stays On One Serialized Chrome
The hop SHALL serve annual-report season and daily XDXR / financial / shareholder / official-filing static downloads through the same mux-owned Chrome lock. It SHALL NOT start a second Chrome to raise throughput. It SHALL NOT add a download queue, worker pool, or second factory. Existing announcement-asset pacing (`per_source_concurrency = 1` for CNInfo) remains the volume control. A successful document-level read after an in-page 403 SHALL leave later static GETs on headed Chrome.

#### Scenario: One in-page 403 does not sticky a filing-season job
- **WHEN** the first annual-report CNInfo PDF in a process gets in-page HTTP 403
- **AND** the document-level read succeeds
- **THEN** the next HTTPS static GET in that process SHALL still try headed Chrome
- **AND** the mux SHALL NOT already be `static_sticky=proxy`

#### Scenario: Concurrent acquire waits on one Chrome
- **WHEN** two announcement-asset workers request static CNInfo PDFs in one process
- **THEN** headed static work SHALL stay serialized on the existing Chrome lock
- **AND** the hop SHALL NOT start a second Chrome process

#### Scenario: Daily XDXR and annual-report share the factory
- **WHEN** XDXR document ingest or `annual_report_asset_daily_update` downloads `https://static.cninfo.com.cn/` through `AnnouncementAttachmentRetriever`
- **THEN** both SHALL use `attach_cninfo_access` and this document-level hop
- **AND** neither SHALL add a second PDF transport

### Requirement: Hop Logs Name The Path
The headed hop SHALL log the static read path (`in_page`, `document_fetch`, or `document_download`), HTTP status, byte length, and elapsed time. It SHALL NOT describe an in-page 403 as a Wangsu block. A mux log line SHALL NOT claim Wangsu on static unless the hop reported `chrome_blocked` after the document-level read.

#### Scenario: Successful document-level PDF is logged as document path
- **WHEN** in-page fetch fails and the document-level read returns a usable PDF
- **THEN** the hop log SHALL name a document path
- **AND** it SHALL include a positive byte length
- **AND** it SHALL NOT say the request was blocked by Wangsu
