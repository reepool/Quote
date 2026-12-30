"""Tests for Stage 1A Slice 3 shared primitives (rate limiter naming, strict date parser)."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pandas as pd
import pytest

import utils
from data_sources.base_source import RateLimiter as DataSourceRateLimiter
from data_sources.corporate_action_validation import parse_date as corp_parse_date
from data_sources.hkex_calendar_source import _parse_iso_date as hkex_parse_iso_date
from utils.date_utils import DateUtils, parse_strict_date, try_parse_date
from utils.security_utils import (
    ApiRequestRateLimiter,
    RateLimiter as SecurityRateLimiterAlias,
    api_rate_limiter,
    data_download_limiter,
)


def test_api_request_rate_limiter_disambiguated_from_data_source_rate_limiter() -> None:
    assert ApiRequestRateLimiter is not DataSourceRateLimiter
    assert ApiRequestRateLimiter.__name__ == "ApiRequestRateLimiter"
    assert DataSourceRateLimiter.__name__ == "RateLimiter"

    # Transitional alias stays backwards compatible.
    assert SecurityRateLimiterAlias is ApiRequestRateLimiter
    assert utils.ApiRequestRateLimiter is ApiRequestRateLimiter
    assert utils.RateLimiter is ApiRequestRateLimiter
    assert "ApiRequestRateLimiter" in utils.__all__
    assert isinstance(api_rate_limiter, ApiRequestRateLimiter)
    assert isinstance(data_download_limiter, ApiRequestRateLimiter)

    limiter = ApiRequestRateLimiter(max_requests=2, window_seconds=60)
    assert limiter.is_allowed("client-a") is True
    assert limiter.is_allowed("client-a") is True
    assert limiter.is_allowed("client-a") is False
    assert limiter.get_remaining_requests("client-a") == 0


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (date(2026, 6, 15), date(2026, 6, 15)),
        (datetime(2026, 6, 15, 10, 30, 0), date(2026, 6, 15)),
        (datetime(2026, 6, 15, 10, 30, 0, tzinfo=timezone.utc), date(2026, 6, 15)),
        (pd.Timestamp("2026-06-15 09:30:00"), date(2026, 6, 15)),
        ("2026-06-15", date(2026, 6, 15)),
        ("  2026/06/15  ", date(2026, 6, 15)),
        ("20260615", date(2026, 6, 15)),
        ("2026年06月15日", date(2026, 6, 15)),
        ("2026年6月5日", date(2026, 6, 5)),
        ("2026-06-15T10:30:00+08:00", date(2026, 6, 15)),
        ("2026-06-15T10:30:00Z", date(2026, 6, 15)),
        ("2026-06-15 10:30:00", date(2026, 6, 15)),
    ],
)
def test_parse_strict_date_accepts_unambiguous_values(raw, expected: date) -> None:
    assert parse_strict_date(raw) == expected
    assert try_parse_date(raw) == expected


@pytest.mark.parametrize(
    "bad",
    [
        None,
        "",
        "   ",
        True,
        float("nan"),
        pd.NaT,
        "2026-02-30",
        "01/02/2026",
        "15-06-2026",
        "2026-06-15garbage",
        "2026-06-15Tnot-a-time",
        "not-a-date",
        20260615,
    ],
)
def test_parse_strict_date_rejects_invalid_and_ambiguous_values(bad) -> None:
    with pytest.raises(ValueError):
        parse_strict_date(bad, field_name="trade_date")
    assert try_parse_date(bad) is None


def test_date_utils_parse_date_string_and_callers_stay_compatible() -> None:
    assert DateUtils.parse_date_string("2026-06-15") == date(2026, 6, 15)
    assert DateUtils.parse_date_string("2026年06月15日") == date(2026, 6, 15)
    assert DateUtils.parse_date_string("15/06/2026") == date(2026, 6, 15)
    assert DateUtils.parse_date_string("invalid") is None

    assert hkex_parse_iso_date("2026-12-25") == date(2026, 12, 25)
    assert hkex_parse_iso_date("2026-12-25T00:00:00+08:00") == date(2026, 12, 25)
    assert hkex_parse_iso_date("2026-12-25garbage") is None

    assert corp_parse_date("2026-06-15T10:30:00Z") == date(2026, 6, 15)
    assert corp_parse_date("20260615") == date(2026, 6, 15)
    assert corp_parse_date(pd.Timestamp("2026-06-15")) == date(2026, 6, 15)
    assert corp_parse_date(float("nan")) is None
    assert corp_parse_date(pd.NaT) is None
    assert corp_parse_date("") is None
    assert corp_parse_date(None) is None
