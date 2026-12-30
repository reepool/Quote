"""Table-driven contract tests for canonical `InstrumentKey` and alias codecs."""

from __future__ import annotations

import pytest

from utils.code_utils import (
    InstrumentKey,
    code_converter,
    convert_to_database_format,
    convert_to_standard_format,
    is_valid_database_format,
    is_valid_standard_format,
    try_parse_instrument_key,
)


@pytest.mark.parametrize(
    ("raw", "kwargs", "expected_symbol", "expected_exchange", "expected_market", "db_key", "std_key"),
    [
        # A-share SSE (including STAR Market 688xxx & index 000300)
        ("600000.SSE", {}, "600000", "SSE", "CN", "600000.SH", "600000.SSE"),
        ("600000.SH", {}, "600000", "SSE", "CN", "600000.SH", "600000.SSE"),
        ("600000.SS", {}, "600000", "SSE", "CN", "600000.SH", "600000.SSE"),
        ("sh.600000", {}, "600000", "SSE", "CN", "600000.SH", "600000.SSE"),
        ("sh600000", {}, "600000", "SSE", "CN", "600000.SH", "600000.SSE"),
        ("688001.SH", {}, "688001", "SSE", "CN", "688001.SH", "688001.SSE"),
        ("000300.SH", {}, "000300", "SSE", "CN", "000300.SH", "000300.SSE"),
        ("600000", {"default_exchange": "SSE"}, "600000", "SSE", "CN", "600000.SH", "600000.SSE"),
        ("1.600000", {}, "600000", "SSE", "CN", "600000.SH", "600000.SSE"),
        # A-share SZSE (including ChiNext 300xxx & indices 399001 / CN2750)
        ("000001.SZSE", {}, "000001", "SZSE", "CN", "000001.SZ", "000001.SZSE"),
        ("000001.SZ", {}, "000001", "SZSE", "CN", "000001.SZ", "000001.SZSE"),
        ("sz.000001", {}, "000001", "SZSE", "CN", "000001.SZ", "000001.SZSE"),
        ("sz000001", {}, "000001", "SZSE", "CN", "000001.SZ", "000001.SZSE"),
        ("300750.SZSE", {}, "300750", "SZSE", "CN", "300750.SZ", "300750.SZSE"),
        ("399001.SZ", {}, "399001", "SZSE", "CN", "399001.SZ", "399001.SZSE"),
        ("CN2750.SZ", {}, "CN2750", "SZSE", "CN", "CN2750.SZ", "CN2750.SZSE"),
        ("98013301.SZ", {}, "98013301", "SZSE", "CN", "98013301.SZ", "98013301.SZSE"),
        ("98013301.SZSE", {}, "98013301", "SZSE", "CN", "98013301.SZ", "98013301.SZSE"),
        ("98703300.SZ", {}, "98703300", "SZSE", "CN", "98703300.SZ", "98703300.SZSE"),
        ("000001", {"default_market": "CN"}, "000001", "SZSE", "CN", "000001.SZ", "000001.SZSE"),
        # A-share BSE (920xxx / 830xxx / 430xxx)
        ("920000.BSE", {}, "920000", "BSE", "CN", "920000.BJ", "920000.BSE"),
        ("920000.BJ", {}, "920000", "BSE", "CN", "920000.BJ", "920000.BSE"),
        ("bj.920000", {}, "920000", "BSE", "CN", "920000.BJ", "920000.BSE"),
        ("bj920000", {}, "920000", "BSE", "CN", "920000.BJ", "920000.BSE"),
        ("830799.BSE", {}, "830799", "BSE", "CN", "830799.BJ", "830799.BSE"),
        ("430047.BJ", {}, "430047", "BSE", "CN", "430047.BJ", "430047.BSE"),
        ("920000", {"default_market": "CN"}, "920000", "BSE", "CN", "920000.BJ", "920000.BSE"),
        # HKEX (zero-padding to 5 digits)
        ("00700.HKEX", {}, "00700", "HKEX", "HK", "00700.HK", "00700.HKEX"),
        ("700.HKEX", {}, "00700", "HKEX", "HK", "00700.HK", "00700.HKEX"),
        ("0700.HK", {}, "00700", "HKEX", "HK", "00700.HK", "00700.HKEX"),
        ("00700.HK", {}, "00700", "HKEX", "HK", "00700.HK", "00700.HKEX"),
        ("hk00700", {}, "00700", "HKEX", "HK", "00700.HK", "00700.HKEX"),
        ("116.00700", {}, "00700", "HKEX", "HK", "00700.HK", "00700.HKEX"),
        ("700", {"default_exchange": "HKEX"}, "00700", "HKEX", "HK", "00700.HK", "00700.HKEX"),
        # US (NASDAQ / NYSE / generic US, incl. dotted share class & USB collision guard)
        ("AAPL.NASDAQ", {}, "AAPL", "NASDAQ", "US", "AAPL.US", "AAPL.NASDAQ"),
        ("105.AAPL", {}, "AAPL", "NASDAQ", "US", "AAPL.US", "AAPL.NASDAQ"),
        ("IBM.NYSE", {}, "IBM", "NYSE", "US", "IBM.US", "IBM.NYSE"),
        ("106.IBM", {}, "IBM", "NYSE", "US", "IBM.US", "IBM.NYSE"),
        ("AAPL.US", {}, "AAPL", "US", "US", "AAPL.US", "AAPL.US"),
        ("usAAPL", {}, "AAPL", "US", "US", "AAPL.US", "AAPL.US"),
        ("BRK.B.US", {}, "BRK.B", "US", "US", "BRK.B.US", "BRK.B.US"),
        ("BRK.B.NYSE", {}, "BRK.B", "NYSE", "US", "BRK.B.US", "BRK.B.NYSE"),
        ("BRK.B", {"default_exchange": "NYSE"}, "BRK.B", "NYSE", "US", "BRK.B.US", "BRK.B.NYSE"),
        ("USB", {"default_exchange": "NYSE"}, "USB", "NYSE", "US", "USB.US", "USB.NYSE"),
        # CNI indices
        ("39936201.CNI", {}, "39936201", "CNI", "CN", "39936201.CNI", "39936201.CNI"),
        ("CNB20015.CNI", {}, "CNB20015", "CNI", "CN", "CNB20015.CNI", "CNB20015.CNI"),
    ],
)
def test_instrument_key_parse_and_canonical_keys(
    raw, kwargs, expected_symbol, expected_exchange, expected_market, db_key, std_key
):
    key = InstrumentKey.parse(raw, **kwargs)
    assert key.symbol == expected_symbol
    assert key.exchange == expected_exchange
    assert key.market == expected_market
    assert key.to_database_key() == db_key
    assert key.to_provider("database") == db_key
    assert key.to_provider("db") == db_key
    assert key.to_standard_key() == std_key
    assert key.to_provider("standard") == std_key

    # Round-trip from rendered canonical DB key keeps identity stable
    reparsed = InstrumentKey.parse(db_key)
    assert reparsed.symbol == expected_symbol
    assert reparsed.to_database_key() == db_key


def test_provider_codec_roundtrips():
    sz = InstrumentKey.parse("000001.SZ")
    assert sz.tdx_market_code == 0
    assert sz.to_tdx_code() == "sz000001"
    assert sz.to_provider("tdx") == "sz000001"
    assert sz.to_baostock_code() == "sz.000001"
    assert sz.to_tencent_code() == "sz000001"
    assert sz.to_akshare_code() == "000001"
    assert sz.to_yahoo_code() == "000001.SZ"
    assert sz.to_cninfo_code() == "000001"
    assert InstrumentKey.parse(sz.to_baostock_code()) == sz
    assert InstrumentKey.parse(sz.to_tencent_code()) == sz
    assert InstrumentKey.parse(sz.to_yahoo_code()) == sz

    sh = InstrumentKey.parse("600000.SH")
    assert sh.tdx_market_code == 1
    assert sh.to_tdx_code() == "sh600000"
    assert sh.to_baostock_code() == "sh.600000"
    assert sh.to_tencent_code() == "sh600000"
    assert sh.to_akshare_code() == "600000"
    assert sh.to_yahoo_code() == "600000.SS"
    assert sh.to_cninfo_code() == "600000"
    assert InstrumentKey.parse(sh.to_yahoo_code()) == sh

    bj = InstrumentKey.parse("920000.BJ")
    assert bj.tdx_market_code == 2
    assert bj.to_tdx_code() == "bj920000"
    assert bj.to_baostock_code() == "bj.920000"
    assert bj.to_tencent_code() == "bj920000"
    assert bj.to_akshare_code() == "920000"
    assert bj.to_yahoo_code() == "920000.BJ"
    assert bj.to_cninfo_code() == "920000"
    assert InstrumentKey.parse(bj.to_baostock_code()) == bj

    hk_700 = InstrumentKey.parse("00700.HK")
    assert hk_700.to_tencent_code() == "hk00700"
    assert hk_700.to_akshare_code() == "00700"
    assert hk_700.to_yahoo_code() == "0700.HK"
    assert InstrumentKey.parse(hk_700.to_yahoo_code()) == hk_700

    hk_9988 = InstrumentKey.parse("09988.HK")
    assert hk_9988.to_yahoo_code() == "9988.HK"
    assert InstrumentKey.parse(hk_9988.to_yahoo_code()) == hk_9988

    hk_80700 = InstrumentKey.parse("80700.HK")
    assert hk_80700.to_yahoo_code() == "80700.HK"
    assert InstrumentKey.parse(hk_80700.to_yahoo_code()) == hk_80700

    aapl = InstrumentKey.parse("AAPL.NASDAQ")
    assert aapl.to_tencent_code() == "usAAPL"
    assert aapl.to_akshare_code() == "AAPL"
    assert aapl.to_yahoo_code() == "AAPL"

    brk = InstrumentKey.parse("BRK.B.US")
    assert brk.to_database_key() == "BRK.B.US"
    assert brk.to_tencent_code() == "usBRK.B"
    assert InstrumentKey.parse(brk.to_tencent_code()) == brk
    assert brk.to_yahoo_code() == "BRK.B"

    with pytest.raises(ValueError):
        aapl.to_baostock_code()
    with pytest.raises(ValueError):
        aapl.to_cninfo_code()
    with pytest.raises(ValueError):
        aapl.to_provider("unknown_provider")
    with pytest.raises(ValueError):
        _ = hk_700.tdx_market_code


@pytest.mark.parametrize(
    "bad_raw",
    [
        "",
        "   ",
        "INVALID",
        "000001",
        "000001.UNKNOWN",
        "000001..SZ",
        "..SH",
        ".SH",
        "000001.",
        "000001.SH.SZ",
        "sh.",
        "123456.HK",
        "00001.SH",
        "1234567.SZ",
        "123456789.SZ",
        "98013301.BJ",
        "00$001.SSE",
        "600000 .SH",
        "user",
        "username",
        "usd",
        "usaapl",
        "us.AAPL",
    ],
)
def test_instrument_key_rejects_malformed_or_unknown_inputs(bad_raw):
    with pytest.raises(ValueError):
        InstrumentKey.parse(bad_raw)
    assert try_parse_instrument_key(bad_raw) is None


def test_code_converter_facade_and_format_validators():
    assert convert_to_database_format("830799.BSE") == "830799.BJ"
    assert convert_to_database_format("00700.HKEX") == "00700.HK"
    assert convert_to_database_format("AAPL.NASDAQ") == "AAPL.US"
    assert convert_to_database_format("UNRECOGNIZED") == "UNRECOGNIZED"

    assert convert_to_standard_format("830799.BJ") == "830799.BSE"
    assert convert_to_standard_format("00700.HK") == "00700.HKEX"
    assert convert_to_standard_format("000001.SZ") == "000001.SZSE"
    assert convert_to_standard_format("600000.SH") == "600000.SSE"

    assert is_valid_standard_format("000001.SZSE") is True
    assert is_valid_standard_format("830799.BSE") is True
    assert is_valid_standard_format("AAPL.NASDAQ") is True
    assert is_valid_standard_format("BRK.B.NYSE") is True
    assert is_valid_standard_format("39936201.CNI") is True
    assert is_valid_standard_format("98013301.SZSE") is True
    assert is_valid_standard_format("000001.SZ") is False
    assert is_valid_standard_format("830799.BJ") is False
    assert is_valid_standard_format("00700.HK") is False
    assert is_valid_standard_format("AAPL.US") is False

    assert is_valid_database_format("000001.SZ") is True
    assert is_valid_database_format("830799.BJ") is True
    assert is_valid_database_format("00700.HK") is True
    assert is_valid_database_format("AAPL.US") is True
    assert is_valid_database_format("BRK.B.US") is True
    assert is_valid_database_format("39936201.CNI") is True
    assert is_valid_database_format("98013301.SZ") is True
    assert is_valid_database_format("98703300.SZ") is True
    assert is_valid_database_format("000001.SZSE") is False
    assert is_valid_database_format("830799.BSE") is False
    assert is_valid_database_format("00700.HKEX") is False

    assert code_converter.extract_symbol("BRK.B.US") == "BRK.B"
    assert code_converter.extract_exchange("BRK.B.US") == "US"
    assert code_converter.extract_symbol("0700.HK") == "00700"
    assert code_converter.extract_exchange("sh.600000") == "SSE"
