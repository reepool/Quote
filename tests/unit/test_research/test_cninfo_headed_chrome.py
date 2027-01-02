"""Unit tests for the CNInfo headed-Chrome access provider."""

from __future__ import annotations

import asyncio
import inspect
import sys
import types

import pytest

from research.providers.cninfo_headed_chrome import (
    CninfoHeadedChromeConfigError,
    CninfoHeadedChromeUrlError,
    _NodriverPageSession,
    create_cninfo_headed_chrome_access,
    is_allowed_cninfo_headed_chrome_url,
    is_allowed_cninfo_headed_static_url,
)


DATA20_URL = "https://www.cninfo.com.cn/data20/stockholderCapital/getTopTenStockholders"
ANNOUNCEMENT_URL = "https://www.cninfo.com.cn/new/hisAnnouncement/query"
TOP_SEARCH_URL = "https://www.cninfo.com.cn/new/information/topSearch/query"
DISCLOSURE_URL = "https://www.cninfo.com.cn/new/disclosure/stock?stockCode=000001"
HOMEPAGE = "https://www.cninfo.com.cn/"
STATIC_PDF_URL = "https://static.cninfo.com.cn/finalpage/report.pdf"
HTTP_STATIC_URL = "http://static.cninfo.com.cn/finalpage/report.pdf"


class _FakeResponse:
    def __init__(self, payload=None, *, status_code=200, text="", headers=None):
        self.payload = payload
        self.status_code = status_code
        self.text = text if text or payload is None else str(payload)
        self.content = self.text.encode("utf-8")
        self.headers = headers or {"Content-Type": "application/json"}

    def json(self):
        if self.payload is None:
            raise ValueError("not json")
        return self.payload


class _FakePageSession:
    def __init__(
        self,
        *,
        bootstrap=None,
        fetches=None,
        document_fetches=None,
        cdp_fetches=None,
        start_error=None,
    ):
        self.started = 0
        self.closed = 0
        self.navigations = []
        self.in_page_calls = []
        self.document_calls = []
        self.cdp_calls = []
        self.closed_tabs = 0
        self.download_file_called = 0
        self.homepage_url = HOMEPAGE
        self.start_error = start_error
        self.bootstrap = bootstrap or {
            "status": 200,
            "title": "巨潮资讯网",
            "text": "<html><title>巨潮资讯网</title></html>",
            "url": HOMEPAGE,
        }
        self.fetches = list(fetches or [])
        self.document_fetches = list(document_fetches or [])
        self.cdp_fetches = list(cdp_fetches or [])

    def start(self, homepage: str):
        if self.start_error is not None:
            raise self.start_error
        self.started += 1
        self.navigations.append(homepage)
        self.homepage_url = homepage
        return dict(self.bootstrap)

    def fetch(self, method, url, **kwargs):
        self.in_page_calls.append({"method": method, "url": url, **kwargs})
        if not self.fetches:
            raise AssertionError("unexpected in-page fetch")
        result = self.fetches.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    def fetch_static_document(self, method, url, **kwargs):
        self.document_calls.append({"method": method, "url": url, **kwargs})
        self.closed_tabs += 1
        if not self.document_fetches:
            raise RuntimeError("document-level static read failed")
        result = self.document_fetches.pop(0)
        if isinstance(result, Exception):
            raise result
        payload = dict(result)
        payload.setdefault("path", payload.get("path") or "document_fetch")
        return payload

    def fetch_binary_same_chrome(self, method, url, **kwargs):
        self.cdp_calls.append({"method": method, "url": url, **kwargs})
        if not self.cdp_fetches:
            raise RuntimeError("Failed to fetch: same-Chrome binary read failed")
        result = self.cdp_fetches.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    def download_file(self, *args, **kwargs):
        self.download_file_called += 1
        raise AssertionError("nodriver.Tab.download_file must not be called")

    def close(self):
        self.closed += 1


class _FakeDisplay:
    def __init__(self):
        self.started = False
        self.stopped = False

    def start(self):
        self.started = True
        return self

    def stop(self):
        self.stopped = True


def _json_fetch(payload, *, status=200, url=DATA20_URL):
    import json

    text = json.dumps(payload, ensure_ascii=False)
    return {
        "status": status,
        "url": url,
        "headers": {"content-type": "application/json"},
        "text": text,
        "body": text.encode("utf-8"),
    }


def test_headless_true_is_hard_error_and_does_not_fall_back_to_proxy():
    proxy_calls = []

    with pytest.raises(CninfoHeadedChromeConfigError, match="headless"):
        create_cninfo_headed_chrome_access(
            headless=True,
            proxy_request=lambda *args, **kwargs: proxy_calls.append(True),
            page_session=_FakePageSession(),
        )

    assert proxy_calls == []


@pytest.mark.parametrize(
    "url",
    [
        "http://www.cninfo.com.cn/data20/stockholderCapital/getTopTenStockholders",
        "https://webapi.cninfo.com.cn/api/stock/p_stock2215",
        "http://static.cninfo.com.cn/finalpage/report.pdf",
        "https://query.sse.com.cn/commonQuery.do",
        "https://www.cninfo.com.cn/foo",
        "https://www.cninfo.com.cn/new/js/app.js",
    ],
)
def test_rejects_disallowed_hosts_and_paths_before_chrome(url):
    page = _FakePageSession(fetches=[AssertionError("Chrome must not start")])
    access = create_cninfo_headed_chrome_access(page_session=page)

    with pytest.raises(CninfoHeadedChromeUrlError):
        access.get(url)

    assert page.started == 0
    assert page.navigations == []


def test_homepage_slash_is_not_a_prefix_allow():
    page = _FakePageSession()
    access = create_cninfo_headed_chrome_access(page_session=page)

    with pytest.raises(CninfoHeadedChromeUrlError):
        access.get("https://www.cninfo.com.cn/anything")

    assert page.started == 0


def test_allows_www_data20_announcement_top_search_and_disclosure(monkeypatch):
    page = _FakePageSession(
        fetches=[
            _json_fetch({"code": 200}, url=DATA20_URL),
            _json_fetch({"announcements": []}, url=ANNOUNCEMENT_URL),
            _json_fetch([], url=TOP_SEARCH_URL),
            {
                "status": 200,
                "url": DISCLOSURE_URL,
                "headers": {"content-type": "text/html"},
                "text": "<html>disclosure</html>",
                "body": b"<html>disclosure</html>",
            },
        ]
    )
    access = create_cninfo_headed_chrome_access(page_session=page)

    assert access.get(DATA20_URL).json()["code"] == 200
    assert access.post(ANNOUNCEMENT_URL, data={"pageNum": "1"}).json()["announcements"] == []
    assert access.post(TOP_SEARCH_URL, data={"keyWord": "000001"}).json() == []
    disclosure = access.get(DISCLOSURE_URL)
    assert disclosure.status_code == 200
    assert "disclosure" in disclosure.text
    assert page.started == 1
    assert page.navigations == [HOMEPAGE]
    assert all(call["url"] != HOMEPAGE or call["method"] != "NAVIGATE" for call in page.in_page_calls)
    assert DATA20_URL not in page.navigations


def test_instances_do_not_share_browser_or_close():
    first_page = _FakePageSession(fetches=[_json_fetch({"n": 1})])
    second_page = _FakePageSession(fetches=[_json_fetch({"n": 2})])
    first = create_cninfo_headed_chrome_access(page_session=first_page)
    second = create_cninfo_headed_chrome_access(page_session=second_page)

    first.get(DATA20_URL)
    second.get(DATA20_URL)
    first.close()

    assert first_page.closed == 1
    assert second_page.closed == 0
    assert second_page.started == 1


def test_later_requests_reuse_one_browser_without_per_url_navigation():
    page = _FakePageSession(
        fetches=[
            _json_fetch({"page": 1}),
            _json_fetch({"page": 2}),
        ]
    )
    access = create_cninfo_headed_chrome_access(page_session=page)

    first = access.get(DATA20_URL, params={"scode": "000001"})
    second = access.get(
        "https://www.cninfo.com.cn/data20/stockholderCapital/getStockholderNum",
        params={"scode": "000001"},
    )

    assert first.json()["page"] == 1
    assert second.json()["page"] == 2
    assert page.started == 1
    assert page.navigations == [HOMEPAGE]
    assert [call["method"] for call in page.in_page_calls] == ["GET", "GET"]


def test_forwards_params_form_data_json_headers_timeout_and_credentials():
    page = _FakePageSession(
        fetches=[
            _json_fetch({"ok": True}, url=ANNOUNCEMENT_URL),
            _json_fetch({"ok": True}, url=DATA20_URL),
        ]
    )
    access = create_cninfo_headed_chrome_access(page_session=page)

    access.post(
        ANNOUNCEMENT_URL,
        data={"pageNum": "1", "pageSize": "1"},
        headers={"Origin": "https://www.cninfo.com.cn"},
        timeout=15,
    )
    access.get(
        DATA20_URL,
        params={"scode": "600000"},
        json=None,
        headers={"Accept": "application/json"},
        timeout=9,
    )

    form_call, json_call = page.in_page_calls
    assert form_call["data"] == {"pageNum": "1", "pageSize": "1"}
    assert form_call["content_type"] == "application/x-www-form-urlencoded"
    assert form_call["credentials"] == "include"
    assert form_call["headers"]["Origin"] == "https://www.cninfo.com.cn"
    assert form_call["timeout"] == 15
    assert json_call["params"] == {"scode": "600000"}
    assert json_call["credentials"] == "include"


def test_json_body_keeps_application_json():
    page = _FakePageSession(fetches=[_json_fetch({"ok": True}, url=DATA20_URL)])
    access = create_cninfo_headed_chrome_access(page_session=page)

    access.request("POST", DATA20_URL, json={"scode": "000001"}, timeout=5)

    assert page.in_page_calls[0]["json"] == {"scode": "000001"}
    assert page.in_page_calls[0]["content_type"] == "application/json"


def test_http_403_falls_back_to_proxy_without_requests_tls_and_stays():
    page = _FakePageSession(
        fetches=[
            {
                "status": 403,
                "url": DATA20_URL,
                "headers": {},
                "text": "<title>403 Forbidden</title>",
                "body": b"<title>403 Forbidden</title>",
            },
            AssertionError("headed Chrome must not be probed again after successful proxy"),
        ]
    )
    proxy_calls = []
    proxy_payloads = [
        _FakeResponse({"path": "first"}),
        _FakeResponse({"path": "second"}),
    ]

    def fake_proxy(method, url, **kwargs):
        proxy_calls.append({"method": method, "url": url, "params": kwargs.get("params")})
        assert kwargs.get("accept_response") is not None
        return proxy_payloads.pop(0)

    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=fake_proxy,
    )
    first = access.get(DATA20_URL, params={"scode": "000001"})
    second = access.get(DATA20_URL, params={"scode": "000002"})

    assert first.access_mode == "proxy_patch"
    assert first.json()["path"] == "first"
    assert second.access_mode == "proxy_patch"
    assert second.json()["path"] == "second"
    assert len(page.in_page_calls) == 1
    assert [call["url"] for call in proxy_calls] == [DATA20_URL, DATA20_URL]


def test_null_evaluate_is_chrome_failure_not_empty_success():
    page = _FakePageSession(fetches=[None])
    proxy_response = _FakeResponse({"code": 200, "data": {}})

    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: proxy_response,
    )
    response = access.get(DATA20_URL)

    assert response.access_mode == "proxy_patch"
    assert response.json()["code"] == 200
    assert response.text != ""


def test_chrome_exception_falls_back_to_proxy():
    page = _FakePageSession(fetches=[TimeoutError("evaluate timed out")])
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: _FakeResponse({"recovered": True}),
    )

    response = access.get(DATA20_URL)

    assert response.access_mode == "proxy_patch"
    assert response.json()["recovered"] is True


def test_chrome_start_failure_falls_back_to_proxy_for_instance():
    page = _FakePageSession(start_error=RuntimeError("xvfb missing"))
    proxy_calls = []

    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: proxy_calls.append(args) or _FakeResponse({"ok": 1}),
    )
    first = access.get(DATA20_URL)
    second = access.get(DATA20_URL)

    assert first.access_mode == "proxy_patch"
    assert second.access_mode == "proxy_patch"
    assert page.started == 0
    assert len(proxy_calls) == 2


def test_bootstrap_block_page_restarts_once_then_prefers_proxy():
    page = _FakePageSession(
        bootstrap={
            "status": 403,
            "title": "403 Forbidden",
            "text": "<html>403 Forbidden</html>",
            "url": HOMEPAGE,
        },
        fetches=[AssertionError("must not fetch APIs from a block page")],
    )
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: _FakeResponse({"via": "proxy"}),
    )

    response = access.get(DATA20_URL)
    second = access.get(DATA20_URL)

    assert response.access_mode == "proxy_patch"
    assert second.access_mode == "proxy_patch"
    assert page.started == 2
    assert page.in_page_calls == []


def test_proxy_accepts_disclosure_html_instead_of_json_only_gate():
    page = _FakePageSession(
        fetches=[
            {
                "status": 403,
                "url": DISCLOSURE_URL,
                "headers": {},
                "text": "403 Forbidden",
                "body": b"403 Forbidden",
            }
        ]
    )
    html = _FakeResponse(
        payload=None,
        text="<!doctype html><html>stock</html>",
        headers={"Content-Type": "text/html; charset=utf-8"},
    )

    def fake_proxy(method, url, **kwargs):
        accept = kwargs["accept_response"]
        assert accept(html) is True
        assert accept(
            _FakeResponse(
                payload=None,
                text="<!doctype html><title>disclosure</title>",
                headers={"Content-Type": "text/html"},
            )
        )
        return html

    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=fake_proxy,
    )
    response = access.get(DISCLOSURE_URL)

    assert response.access_mode == "proxy_patch"
    assert "stock" in response.text


def test_response_exposes_session_fields_and_access_mode():
    page = _FakePageSession(fetches=[_json_fetch({"code": 200}, url=DATA20_URL)])
    access = create_cninfo_headed_chrome_access(page_session=page)

    response = access.get(DATA20_URL)

    assert response.status_code == 200
    assert response.url == DATA20_URL
    assert response.access_mode == "headed_chrome"
    assert response.reason == "OK"
    assert response.json()["code"] == 200
    assert response.content
    response.raise_for_status()


def test_fetch_allowlisted_reports_blocked_without_calling_proxy():
    page = _FakePageSession(
        fetches=[
            {
                "status": 403,
                "url": DATA20_URL,
                "headers": {},
                "text": "<title>403 Forbidden</title>",
                "body": b"<title>403 Forbidden</title>",
            }
        ]
    )
    proxy_calls = []
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: proxy_calls.append(True),
    )

    outcome = access.fetch_allowlisted("GET", DATA20_URL)

    assert outcome.status == "chrome_blocked"
    assert outcome.response is not None
    assert outcome.response.status_code == 403
    assert outcome.response.reason == "Forbidden"
    assert proxy_calls == []


def test_fetch_allowlisted_reports_unavailable_on_start_failure():
    page = _FakePageSession(start_error=RuntimeError("xvfb missing"))
    proxy_calls = []
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: proxy_calls.append(True),
    )

    outcome = access.fetch_allowlisted("GET", DATA20_URL)

    assert outcome.status == "chrome_unavailable"
    assert outcome.response is None
    assert proxy_calls == []


def test_fetch_allowlisted_dead_session_after_restart_is_unavailable():
    page = _FakePageSession(
        fetches=[
            RuntimeError("Target closed"),
            RuntimeError("session closed"),
        ]
    )
    proxy_calls = []
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: proxy_calls.append(True),
    )

    outcome = access.fetch_allowlisted("GET", DATA20_URL)

    assert outcome.status == "chrome_unavailable"
    assert outcome.response is None
    assert proxy_calls == []
    assert page.started == 2


def test_fetch_allowlisted_timeout_after_dead_restart_stays_blocked():
    page = _FakePageSession(
        fetches=[
            RuntimeError("Target closed"),
            TimeoutError("evaluate timed out"),
        ]
    )
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("hop must not choose proxy")
        ),
    )

    outcome = access.fetch_allowlisted("GET", DATA20_URL)

    assert outcome.status == "chrome_blocked"
    assert page.started == 2


def test_fetch_allowlisted_treats_logical_429_as_success():
    page = _FakePageSession(
        fetches=[
            _json_fetch(
                {"data": {"resultCode": 429, "resultMsg": "too many requests"}},
                url=DATA20_URL,
            )
        ]
    )
    proxy_calls = []
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        proxy_request=lambda *args, **kwargs: proxy_calls.append(True),
    )

    outcome = access.fetch_allowlisted("GET", DATA20_URL)

    assert outcome.status == "success"
    assert outcome.response.access_mode == "headed_chrome"
    assert outcome.response.json()["data"]["resultCode"] == 429
    assert proxy_calls == []


def test_reuses_existing_display_and_close_stops_only_started_xvfb():
    existing_display = _FakeDisplay()
    created = []

    def factory():
        display = _FakeDisplay()
        created.append(display)
        return display

    page = _FakePageSession(fetches=[_json_fetch({"ok": True})])
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        environ={"DISPLAY": ":99"},
        display_factory=factory,
    )
    access.get(DATA20_URL)
    access.close()

    assert created == []
    assert existing_display.stopped is False
    assert page.closed == 1


def test_starts_xvfb_only_when_display_unset_and_stops_it_on_close():
    created = []

    def factory():
        display = _FakeDisplay()
        created.append(display)
        return display

    page = _FakePageSession(fetches=[_json_fetch({"ok": True})])
    access = create_cninfo_headed_chrome_access(
        page_session=page,
        environ={},
        display_factory=factory,
    )
    access.get(DATA20_URL)
    assert created[0].started is True
    access.close()
    assert created[0].stopped is True


def test_nodriver_close_accepts_sync_stop():
    session = _NodriverPageSession()
    session._loop = asyncio.new_event_loop()

    class _Browser:
        def stop(self):
            return None

    session._browser = _Browser()
    session.close()


def test_nodriver_start_failure_reclaims_and_retries(monkeypatch):
    state = {"start_calls": 0, "kill_calls": []}

    async def fake_start(**kwargs):
        state["start_calls"] += 1
        if state["start_calls"] <= 2:
            raise Exception("Failed to connect to browser")
        return _FakeStartBrowser()

    def fake_kill(user_data_dir):
        state["kill_calls"].append(user_data_dir)
        return 3

    monkeypatch.setitem(
        sys.modules, "nodriver", types.SimpleNamespace(start=fake_start)
    )
    monkeypatch.setattr(
        "research.providers.nodriver_session.kill_browser_processes_for_user_data_dir",
        fake_kill,
    )

    session = _NodriverPageSession(
        start_retry_attempts=2,
        start_retry_backoff_seconds=0,
    )
    try:
        bootstrap = session.start(HOMEPAGE)
    finally:
        session.close()

    assert bootstrap["status"] == 200
    assert state["start_calls"] == 3
    assert len(state["kill_calls"]) == 3  # two failures + close-time straggler sweep


def test_nodriver_start_failure_raises_after_retries_exhausted(monkeypatch):
    state = {"start_calls": 0, "kill_calls": []}

    async def fake_start(**kwargs):
        state["start_calls"] += 1
        raise Exception("Failed to connect to browser")

    def fake_kill(user_data_dir):
        state["kill_calls"].append(user_data_dir)
        return 4

    monkeypatch.setitem(
        sys.modules, "nodriver", types.SimpleNamespace(start=fake_start)
    )
    monkeypatch.setattr(
        "research.providers.nodriver_session.kill_browser_processes_for_user_data_dir",
        fake_kill,
    )

    session = _NodriverPageSession(
        start_retry_attempts=1,
        start_retry_backoff_seconds=0,
    )
    try:
        with pytest.raises(Exception, match="Failed to connect to browser"):
            session.start(HOMEPAGE)
    finally:
        session.close()

    assert state["start_calls"] == 2
    assert len(state["kill_calls"]) == 2


def test_nodriver_async_start_passes_background_and_component_update_disable_flags(monkeypatch):
    captured_kwargs = {}

    async def fake_start_with_reclaim(**kwargs):
        captured_kwargs.update(kwargs)
        return _FakeStartBrowser(), None

    monkeypatch.setitem(sys.modules, "nodriver", types.SimpleNamespace(start=lambda **kw: None))
    monkeypatch.setattr(
        "research.providers.cninfo_headed_chrome.start_nodriver_with_reclaim",
        fake_start_with_reclaim,
    )

    session = _NodriverPageSession(start_retry_attempts=0, start_retry_backoff_seconds=0)
    try:
        session.start(HOMEPAGE)
    finally:
        session.close()

    args = captured_kwargs.get("browser_args") or []
    assert "--disable-component-update" in args
    assert "--disable-background-networking" in args


class _FakeStartPage:
    async def evaluate(self, script):
        return "CNInfo"

    async def sleep(self, seconds):
        return None


class _FakeStartBrowser:
    async def get(self, url):
        return _FakeStartPage()

    def stop(self):
        return None


def test_attach_cninfo_access_does_not_construct_headed_chrome_at_factory_time():
    from research.providers.cninfo_http import attach_cninfo_access
    from research.providers import cninfo_http
    from research.providers import cninfo_announcements
    from research.providers import cninfo_shareholders
    from research.providers import official_financial_filings

    session = attach_cninfo_access(
        preferred_mode="chrome_tls",
        headed_hop=None,
        impersonated_request=lambda *args, **kwargs: None,
        environ={},
        sources={"cninfo": {"access": {"preferred_mode": "chrome_tls"}}},
    )
    assert session.__class__.__name__ == "CninfoAccessMux"
    assert session.__class__.__name__ != "CninfoHeadedChromeAccess"
    assert "cninfo_headed_chrome" in inspect.getsource(cninfo_http)
    assert "cninfo_headed_chrome" not in inspect.getsource(cninfo_announcements)
    assert "cninfo_headed_chrome" not in inspect.getsource(cninfo_shareholders)
    assert "cninfo_headed_chrome" not in inspect.getsource(official_financial_filings)
    assert "probe_cninfo_headed_chrome_access" not in inspect.getsource(cninfo_announcements)
    assert "probe_cninfo_headed_chrome_access" not in inspect.getsource(cninfo_shareholders)
    assert "probe_cninfo_headed_chrome_access" not in inspect.getsource(official_financial_filings)


def _pdf_fetch(url=STATIC_PDF_URL, *, status=200, body=b"%PDF-1.7 hop"):
    return {
        "status": status,
        "url": url,
        "headers": {"content-type": "application/pdf"},
        "text": "",
        "body": body,
    }


def test_admits_https_static_and_rejects_http_static():
    assert is_allowed_cninfo_headed_static_url(STATIC_PDF_URL) is True
    assert is_allowed_cninfo_headed_chrome_url(STATIC_PDF_URL) is True
    assert is_allowed_cninfo_headed_static_url(HTTP_STATIC_URL) is False
    assert is_allowed_cninfo_headed_chrome_url(HTTP_STATIC_URL) is False
    assert is_allowed_cninfo_headed_chrome_url(
        "https://webapi.cninfo.com.cn/api/stock/p_stock2215"
    ) is False


def test_static_pdf_bytes_survive_headed_hop_without_utf8_roundtrip():
    page = _FakePageSession(fetches=[_pdf_fetch()])
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL, allow_redirects=False)

    assert outcome.status == "success"
    assert outcome.response is not None
    assert outcome.response.content.startswith(b"%PDF-")
    assert outcome.response.content == b"%PDF-1.7 hop"
    assert page.in_page_calls[0]["binary"] is True
    assert page.in_page_calls[0]["allow_redirects"] is False
    assert page.cdp_calls == []
    from research.providers import cninfo_headed_chrome

    assert "DceOfficialBrowserClient" not in inspect.getsource(cninfo_headed_chrome)


def test_static_404_is_headed_success_not_blocked():
    page = _FakePageSession(
        fetches=[{
            "status": 404,
            "url": STATIC_PDF_URL,
            "headers": {"content-type": "text/html"},
            "text": "missing",
            "body": b"missing",
        }]
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL)
    assert outcome.status == "success"
    assert outcome.response.status_code == 404


def _in_page_blocked(status=403, body=b"403 Forbidden ws-action"):
    return {
        "status": status,
        "url": STATIC_PDF_URL,
        "headers": {"content-type": "text/html"},
        "text": body.decode("utf-8", "replace"),
        "body": body,
    }


def _in_page_cors():
    return {
        "status": -1,
        "url": "",
        "headers": {},
        "text": "TypeError: Failed to fetch",
        "type": "error",
        "body": b"",
    }


def test_static_in_page_403_then_document_pdf_is_success():
    page = _FakePageSession(
        fetches=[_in_page_blocked()],
        document_fetches=[_pdf_fetch(body=b"%PDF-1.7 document")],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL, allow_redirects=False)

    assert outcome.status == "success"
    assert outcome.response.content == b"%PDF-1.7 document"
    assert outcome.response.access_mode == "headed_chrome"
    assert page.document_calls
    assert page.cdp_calls == []
    assert page.closed_tabs == 1
    assert page.homepage_url == HOMEPAGE
    assert page.download_file_called == 0
    assert page.document_calls[0]["timeout"] >= 120


def test_static_in_page_403_then_document_404_is_success():
    page = _FakePageSession(
        fetches=[_in_page_blocked()],
        document_fetches=[{
            "status": 404,
            "url": STATIC_PDF_URL,
            "headers": {"content-type": "text/html"},
            "text": "missing",
            "body": b"missing",
        }],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL)
    assert outcome.status == "success"
    assert outcome.response.status_code == 404


def test_static_document_403_is_chrome_blocked():
    page = _FakePageSession(
        fetches=[_in_page_blocked()],
        document_fetches=[_in_page_blocked()],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    assert access.fetch_allowlisted("GET", STATIC_PDF_URL).status == "chrome_blocked"
    assert page.closed_tabs == 1


def test_static_empty_in_page_then_empty_document_is_chrome_blocked():
    page = _FakePageSession(
        fetches=[{
            "status": 200,
            "url": STATIC_PDF_URL,
            "headers": {"content-type": "application/pdf"},
            "text": "",
            "body": b"",
        }],
        document_fetches=[{
            "status": 200,
            "url": STATIC_PDF_URL,
            "headers": {"content-type": "application/pdf"},
            "text": "",
            "body": b"",
        }],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    assert access.fetch_allowlisted("GET", STATIC_PDF_URL).status == "chrome_blocked"


def test_static_cors_uses_document_then_live_fail_is_blocked():
    ok_page = _FakePageSession(
        fetches=[_in_page_cors()],
        document_fetches=[_pdf_fetch(body=b"%PDF-1.7 document")],
    )
    ok = create_cninfo_headed_chrome_access(page_session=ok_page)
    outcome = ok.fetch_allowlisted("GET", STATIC_PDF_URL, allow_redirects=False)
    assert outcome.status == "success"
    assert outcome.response.content == b"%PDF-1.7 document"
    assert ok_page.document_calls[0]["allow_redirects"] is False
    assert ok_page.cdp_calls == []

    live_fail = _FakePageSession(fetches=[_in_page_cors()])
    blocked = create_cninfo_headed_chrome_access(page_session=live_fail)
    assert blocked.fetch_allowlisted("GET", STATIC_PDF_URL).status == "chrome_blocked"


def test_static_in_page_timeout_continues_to_document():
    page = _FakePageSession(
        fetches=[TimeoutError("evaluate timed out")],
        document_fetches=[_pdf_fetch(body=b"%PDF-1.7 after-timeout")],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL)
    assert outcome.status == "success"
    assert outcome.response.content == b"%PDF-1.7 after-timeout"
    assert page.document_calls


def test_in_page_static_script_aborts_before_full_arraybuffer():
    from research.providers.cninfo_headed_chrome import _NodriverPageSession

    script = _NodriverPageSession()._in_page_fetch_script(
        "GET",
        STATIC_PDF_URL,
        binary=True,
        max_bytes=2 * 1024 * 1024,
    )
    assert "getReader" in script
    assert "content-length" in script
    assert "oversized: true" in script


def test_static_cors_then_dead_chrome_is_unavailable():
    page = _FakePageSession(
        fetches=[_in_page_cors(), _in_page_cors()],
        document_fetches=[
            RuntimeError("Target closed"),
            RuntimeError("session closed"),
        ],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL)
    assert outcome.status == "chrome_unavailable"


def test_static_in_page_over_2mib_uses_document_not_evaluate():
    page = _FakePageSession(
        fetches=[{
            "status": 200,
            "url": STATIC_PDF_URL,
            "headers": {"content-type": "application/pdf"},
            "text": "",
            "body": b"",
            "oversized": True,
        }],
        document_fetches=[_pdf_fetch(body=b"%PDF-1.7 year-end")],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL)
    assert outcome.status == "success"
    assert outcome.response.content == b"%PDF-1.7 year-end"
    assert page.in_page_calls[0]["max_bytes"] == 2 * 1024 * 1024
    assert page.document_calls
    from research.providers.cninfo_headed_chrome import _STATIC_MAX_BYTES

    assert _STATIC_MAX_BYTES >= 200 * 1024 * 1024


def test_static_oversized_is_413_success_not_blocked():
    page = _FakePageSession(
        fetches=[_in_page_blocked()],
        document_fetches=[{
            "status": 413,
            "url": STATIC_PDF_URL,
            "headers": {},
            "text": "",
            "body": b"",
        }],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL)
    assert outcome.status == "success"
    assert outcome.response.status_code == 413
    assert page.closed_tabs == 1


def test_static_off_host_document_is_redirect_success_not_blocked():
    off_host = "https://example.com/stolen.pdf"
    page = _FakePageSession(
        fetches=[_in_page_blocked()],
        document_fetches=[{
            "status": 200,
            "url": off_host,
            "headers": {"content-type": "application/pdf"},
            "text": "",
            "body": b"%PDF-stolen",
        }],
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted("GET", STATIC_PDF_URL, allow_redirects=False)
    assert outcome.status == "success"
    assert outcome.response.status_code == 302
    assert outcome.response.headers.get("Location") == off_host
    assert not outcome.response.content.startswith(b"%PDF-stolen")


def test_static_trusted_html_not_wangsu():
    page = _FakePageSession(
        fetches=[{
            "status": 200,
            "url": "https://static.cninfo.com.cn/finalpage/1993-05-15/12598339.html",
            "headers": {"content-type": "text/html"},
            "text": "",
            "body": b"<!doctype html><html><head></head><body>ann</body></html>",
        }]
    )
    access = create_cninfo_headed_chrome_access(page_session=page)
    outcome = access.fetch_allowlisted(
        "GET",
        "https://static.cninfo.com.cn/finalpage/1993-05-15/12598339.html",
    )
    assert outcome.status == "success"
    assert outcome.response.content.startswith(b"<!doctype html")
    assert page.document_calls == []

    wangsu = _FakePageSession(
        fetches=[{
            "status": 200,
            "url": STATIC_PDF_URL,
            "headers": {"content-type": "text/html"},
            "text": "",
            "body": b"<!doctype html><html><title>403 Forbidden</title></html>",
        }],
        document_fetches=[{
            "status": 200,
            "url": STATIC_PDF_URL,
            "headers": {"content-type": "text/html"},
            "text": "",
            "body": b"<!doctype html><html><title>403 Forbidden</title></html>",
        }],
    )
    blocked = create_cninfo_headed_chrome_access(page_session=wangsu)
    assert blocked.fetch_allowlisted("GET", STATIC_PDF_URL).status == "chrome_blocked"
    from research.providers import cninfo_headed_chrome

    source = inspect.getsource(cninfo_headed_chrome)
    assert "Tab.download_file" not in source
    assert "download_file()" not in source
