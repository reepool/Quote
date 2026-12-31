import json
from datetime import date, datetime
from io import BytesIO
from pathlib import Path
from unittest.mock import AsyncMock

import pandas as pd
import pytest

from data_sources.official_index_source import (
    CNIndexSource,
    CSIndexSource,
    OfficialIndexLifecycleParser,
)


FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "official_index"


def test_official_index_pdf_text_uses_authoritative_shared_router(monkeypatch):
    from types import SimpleNamespace

    calls = []

    class FakeRouter:
        def parse(self, request):
            calls.append(request.profile.name)
            return SimpleNamespace(has_unrecovered_failure=False, pages=(SimpleNamespace(text="公告正文"),))

    monkeypatch.setattr("research.document_processing.pdf.build_router", lambda profile: FakeRouter())
    assert OfficialIndexLifecycleParser.extract_pdf_text(b"%PDF-1.4") == "公告正文"
    assert calls == ["pdfium_native"]


def test_official_index_native_pdf_with_approved_gpu_profile_bypasses_unavailable_worker(monkeypatch, tmp_path):
    from tests.unit.pdf_gpu_caller_test_support import (
        configure_approved_gpu_profile_with_unavailable_worker,
        text_pdf_bytes,
    )

    worker_calls = configure_approved_gpu_profile_with_unavailable_worker(monkeypatch, tmp_path)
    monkeypatch.setenv("QUOTE_PDF_ENGINE_PROFILE", "pdfium_paddleocr_gpu")

    text = OfficialIndexLifecycleParser.extract_pdf_text(
        text_pdf_bytes("Index lifecycle notice", "The index will terminate on 31-Dec-2026.")
    )

    assert "Index lifecycle notice" in text
    assert "31-Dec-2026" in text
    assert worker_calls == []


def test_cnindex_index_list_excel_parses_master_rows():
    frame = pd.DataFrame([
        {
            "指数代码": "980055",
            "指数简称": "规模因子",
            "指数全称": "国证 AlphaFocus 中华规模因子指数",
            "发布日期": "2023-01-03",
            "价格收益": "价格指数",
            "指数系列": "AlphaFocus",
            "指数类别": "风格指数",
            "资产类别": "股票",
        }
    ])
    raw = BytesIO()
    frame.to_excel(raw, index=False)

    snapshot = CNIndexSource.parse_index_list_excel(
        raw.getvalue(),
        source_url="https://example.test/cnindex.xlsx",
    )

    assert snapshot.rows[0]["instrument_id"] == "CNI980055.SZ"
    assert snapshot.rows[0]["type"] == "index"
    assert snapshot.rows[0]["status"] == "metadata_only"
    assert snapshot.rows[0]["is_active"] is False
    assert snapshot.rows[0]["metadata"]["price_return_type"] == "价格指数"
    assert snapshot.diagnostics["row_count"] == 1


def test_cnindex_index_list_uses_szse_quote_code_for_quotable_rows():
    frame = pd.DataFrame([
        {
            "指数代码": "399001",
            "指数简称": "深证成指",
            "指数全称": "深证成份指数",
            "发布日期": "1995-01-23",
            "深交所行情代码": "399001",
            "价格收益": "价格指数",
            "指数系列": "深证系列",
            "指数类别": "规模指数",
            "资产类别": "股票",
        }
    ])
    raw = BytesIO()
    frame.to_excel(raw, index=False)

    snapshot = CNIndexSource.parse_index_list_excel(
        raw.getvalue(),
        source_url="https://example.test/cnindex.xlsx",
    )

    assert snapshot.rows[0]["instrument_id"] == "399001.SZ"
    assert snapshot.rows[0]["symbol"] == "399001"
    assert snapshot.rows[0]["source_symbol"] == "399001"
    assert snapshot.rows[0]["status"] == "active"
    assert snapshot.rows[0]["is_active"] is True


def test_cnindex_index_list_rejects_non_six_digit_szse_quote_code():
    frame = pd.DataFrame([
        {
            "指数代码": "399264",
            "指数简称": "创业软件R",
            "指数全称": "创业板软件与服务全收益指数",
            "发布日期": "2022-09-29",
            "深交所行情代码": "39926401",
            ".CNI": "39926401.CNI",
            "价格收益": "全收益指数",
            "指数系列": "深证系列",
            "指数类别": "行业指数",
            "资产类别": "股票",
        }
    ])
    raw = BytesIO()
    frame.to_excel(raw, index=False)

    snapshot = CNIndexSource.parse_index_list_excel(
        raw.getvalue(),
        source_url="https://example.test/cnindex.xlsx",
    )

    row = snapshot.rows[0]
    assert row["instrument_id"] == "39926401.CNI"
    assert row["symbol"] == "399264"
    assert row["status"] == "metadata_only"
    assert row["is_active"] is False
    assert row["metadata"]["szse_quote_code"] == ""
    assert row["metadata"]["invalid_szse_quote_code"] == "39926401"


def test_cnindex_termination_announcement_parses_direct_codes():
    text = (FIXTURE_DIR / "cnindex_alphafocus_termination.txt").read_text()

    rows = OfficialIndexLifecycleParser.parse_termination_announcement(
        text=text,
        title="关于终止计算发布国证 AlphaFocus 中华规模因子指数等指数的公告",
        announcement_date=date(2026, 4, 14),
        source_url="https://example.test/announcement.pdf",
    )

    assert {row["instrument_id"] for row in rows} == {
        "CNI980055.SZ",
        "CNI980056.SZ",
        "CNI980057.SZ",
    }
    assert {row["confidence"] for row in rows} == {"direct"}
    assert {row["effective_date"] for row in rows} == {date(2026, 5, 14)}


def test_cnindex_daily_response_parses_ohlcv():
    payload = json.loads((FIXTURE_DIR / "cnindex_quote_response.json").read_text())

    rows = CNIndexSource.parse_daily_response(
        payload,
        instrument_id="980055.SZ",
        source_symbol="980055",
    )

    assert rows[0]["instrument_id"] == "980055.SZ"
    assert rows[0]["close"] == 1002.5
    assert rows[0]["amount"] == 123000000.0
    assert rows[0]["volume"] == 456000
    assert rows[0]["source"] == "cnindex"


def test_csindex_basic_info_parses_master_row():
    payload = json.loads((FIXTURE_DIR / "csindex_basic_info_response.json").read_text())

    row = CSIndexSource.parse_basic_info(
        payload,
        source_url="https://example.test/000300",
    )

    assert row["instrument_id"] == "000300.SH"
    assert row["exchange"] == "SSE"
    assert row["type"] == "index"
    assert row["metadata"]["publisher"] == "CSIndex"


def test_csindex_fuzzy_search_response_parses_master_rows():
    payload = json.loads((FIXTURE_DIR / "csindex_fuzzy_search_response.json").read_text())

    snapshot = CSIndexSource.parse_fuzzy_search_response(
        payload,
        source_url="https://example.test/index-fuzzy-search",
    )

    assert [row["instrument_id"] for row in snapshot.rows] == ["000001.SH", "000300.SH"]
    assert snapshot.rows[0]["name"] == "上证指数"
    assert snapshot.rows[1]["metadata"]["english_name"] == "CSI 300"
    assert snapshot.diagnostics["total"] == 2


def test_csindex_daily_response_parses_ohlcv():
    payload = json.loads((FIXTURE_DIR / "csindex_daily_response.json").read_text())

    rows = CSIndexSource.parse_daily_response(
        payload,
        instrument_id="000300.SH",
        source_symbol="000300",
    )

    assert len(rows) == 2
    assert rows[-1]["time"].date().isoformat() == "2026-06-16"
    assert rows[-1]["close"] == 4884.23
    assert rows[-1]["volume"] == 28258474300
    assert rows[-1]["amount"] == pytest.approx(857203000000.0)
    assert rows[-1]["source"] == "csindex"


def test_csindex_daily_response_parses_close_only_rows_as_single_price_quotes():
    payload = json.loads((FIXTURE_DIR / "csindex_daily_close_only_response.json").read_text())

    rows = CSIndexSource.parse_daily_response(
        payload,
        instrument_id="000958.SH",
        source_symbol="000958",
    )

    assert len(rows) == 2
    assert rows[-1]["time"].date() == date(2026, 6, 16)
    assert rows[-1]["open"] == 2220.86
    assert rows[-1]["high"] == 2220.86
    assert rows[-1]["low"] == 2220.86
    assert rows[-1]["close"] == 2220.86
    assert rows[-1]["is_complete"] is True
    assert rows[-1]["quality_score"] == 0.97


@pytest.mark.asyncio
async def test_csindex_daily_data_uses_official_date_format_and_rate_limiter():
    payload = (FIXTURE_DIR / "csindex_daily_response.json").read_bytes()
    source = CSIndexSource("csindex_test")
    source.rate_limiter.acquire = AsyncMock()
    requested_urls = []

    def fake_fetch(url: str) -> bytes:
        requested_urls.append(url)
        return payload

    source._fetch_bytes = fake_fetch

    rows = await source.get_daily_data(
        "000300.SH",
        "000300",
        datetime(2026, 6, 10),
        datetime(2026, 6, 16),
        instrument_type="index",
    )

    assert rows[-1]["time"].date() == date(2026, 6, 16)
    assert "startDate=20260610" in requested_urls[0]
    assert "endDate=20260616" in requested_urls[0]
    source.rate_limiter.acquire.assert_awaited_once()


@pytest.mark.asyncio
async def test_cnindex_lifecycle_ignores_incomplete_termination_pdf(monkeypatch):
    from types import SimpleNamespace

    from research.document_processing.pdf import PdfDocumentResult, PdfPageResult

    text = (FIXTURE_DIR / "cnindex_alphafocus_termination.txt").read_text()
    source = CNIndexSource("cnindex")
    monkeypatch.setattr(source, "discover_lifecycle_announcements", AsyncMock(return_value=[
        {"url": "fixture://termination.pdf", "date": date(2026, 4, 14)},
    ]))
    monkeypatch.setattr(source, "_fetch_bytes", lambda url: b"%PDF-1.4")
    page = PdfPageResult(1, text, "native_text", "usable", "", "")
    pdf = PdfDocumentResult("shared_pdf.v1", "test", "pdfium_native", "", "", 2, (page,), "partial")
    monkeypatch.setattr(
        "research.document_processing.pdf.build_router",
        lambda profile: SimpleNamespace(parse=lambda request: pdf),
    )

    assert await source.get_lifecycle_evidence() == []


@pytest.mark.asyncio
async def test_official_index_sources_use_daily_timeout_sec_for_daily_queries(monkeypatch):
    seen_timeouts = []

    def fake_urlopen_bytes(url, *, timeout_sec, user_agent, tls_config=None):
        seen_timeouts.append((url, timeout_sec))
        if "cnindex" in url:
            return (FIXTURE_DIR / "cnindex_quote_response.json").read_bytes()
        return (FIXTURE_DIR / "csindex_daily_response.json").read_bytes()

    monkeypatch.setattr(
        "data_sources.official_index_source.urlopen_bytes",
        fake_urlopen_bytes,
    )

    cn = CNIndexSource("cnindex_test", config={"timeout_sec": 30, "daily_timeout_sec": 10})
    cn.rate_limiter.acquire = AsyncMock()
    await cn.get_daily_data(
        "980055.SZ",
        "980055",
        datetime(2026, 6, 10),
        datetime(2026, 6, 16),
        instrument_type="index",
    )

    cs = CSIndexSource("csindex_test", config={"timeout_sec": 30, "daily_timeout_sec": 10})
    cs.rate_limiter.acquire = AsyncMock()
    await cs.get_daily_data(
        "000300.SH",
        "000300",
        datetime(2026, 6, 10),
        datetime(2026, 6, 16),
        instrument_type="index",
    )

    # Non-daily fetches continue using the full timeout_sec (30s).
    cn._fetch_bytes("https://www.cnindex.com.cn/master.xlsx")
    cs._fetch_bytes("https://www.csindex.com.cn/master.json")

    assert [timeout for _, timeout in seen_timeouts] == [10.0, 10.0, 30.0, 30.0]

    # When daily_timeout_sec is omitted, it falls back to timeout_sec.
    cn_default = CNIndexSource("cnindex_default", config={"timeout_sec": 25})
    assert cn_default.daily_timeout_sec == 25.0


def test_cnindex_daily_url_uses_www_domain_in_code_and_configs():
    expected = "https://www.cnindex.com.cn/market/market/getIndexDailyDataWithDataFormat"
    assert CNIndexSource.DEFAULT_DAILY_URL == expected

    repo_root = Path(__file__).resolve().parents[2]
    for rel_path in (
        "config/03_data.json",
        "config/config-template.json.example",
    ):
        payload = json.loads((repo_root / rel_path).read_text(encoding="utf-8"))
        assert payload["data_sources_config"]["cnindex"]["daily_url"] == expected

    local_example = repo_root / "config/config.json.example"
    if local_example.exists():
        payload = json.loads(local_example.read_text(encoding="utf-8"))
        assert payload["data_sources_config"]["cnindex"]["daily_url"] == expected
