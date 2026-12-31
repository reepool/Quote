"""BSPI Bohai-Rim thermal coal port price providers and comparison diagnostics."""

from __future__ import annotations

import html as html_lib
import json
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import urljoin
from urllib.parse import parse_qsl, urlsplit

from utils.http_transport import tls_config_from_source_config

from .common import (
    _build_observation,
    _observation_quality_diagnostics,
    _parse_date,
    _request_post_with_retry,
    _request_with_retry,
    _research_role,
    logger,
    resolve_facade_override,
)
from .models import CommodityObservation, CommodityProviderResult, CommoditySeries


class _BspiMetricNotReportedError(ValueError):
    """A public article does not contain a governable BSPI period and value."""

class _CctdaBspiMetricNotReportedError(_BspiMetricNotReportedError):
    """CCTDA alias for a missing governable BSPI period and value."""

_BSPI_PERIOD = re.compile(
    r"本报告期[（(]\s*(?P<start_year>20\d{2})年(?P<start_month>\d{1,2})月"
    r"(?P<start_day>\d{1,2})日\s*至\s*(?:(?P<end_year>20\d{2})年)?"
    r"(?P<end_month>\d{1,2})月(?P<end_day>\d{1,2})日\s*[）)]"
)

_BSPI_BODY_VALUE = re.compile(
    r"环渤海动力煤(?:综合)?价格指数.{0,24}?(?:报收于|为)\s*"
    r"(?P<value>\d+(?:\.\d+)?)\s*元\s*[／/]?\s*吨"
)

_BSPI_TITLE_VALUE = re.compile(
    r"(?:BSPI.*?|环渤海动力煤价格指数)\s*(?P<value>\d+(?:\.\d+)?)"
    r"\s*元\s*[／/]?\s*吨",
    re.IGNORECASE,
)

_ISOLATED_COMPARISON_REASONS = {
    "comparison_source_observation_stale",
    "cctda_bspi_listing_failed",
    "cctda_bspi_parse_failed",
    "cctda_bspi_no_parseable_observations",
    "bspi_compiler_reprint_value_conflict",
    "no_source_observed_dates",
}

def _bspi_plain_text(value: str) -> str:
    text = re.sub(r"<script\b.*?</script>", " ", value, flags=re.I | re.S)
    text = re.sub(r"<style\b.*?</style>", " ", text, flags=re.I | re.S)
    text = re.sub(r"<[^>]+>", " ", text)
    return " ".join(html_lib.unescape(text).replace("\xa0", " ").split())

def parse_bspi_period_and_value(
    html: str,
    *,
    listing_title: str = "",
    price_value_min: float = 100.0,
    price_value_max: float = 3000.0,
    allow_title_value: bool = True,
) -> Dict[str, Any]:
    """Extract report period and unique BSPI value. Publication date is caller-owned."""
    text = _bspi_plain_text(html)
    period_match = _BSPI_PERIOD.search(text)
    if period_match is None:
        raise _BspiMetricNotReportedError(
            "BSPI article missing explicit report period"
        )
    start_year = int(period_match.group("start_year"))
    end_year = int(period_match.group("end_year") or start_year)
    try:
        period_start = date(
            start_year,
            int(period_match.group("start_month")),
            int(period_match.group("start_day")),
        )
        period_end = date(
            end_year,
            int(period_match.group("end_month")),
            int(period_match.group("end_day")),
        )
    except ValueError as exc:
        raise _BspiMetricNotReportedError(
            "BSPI article has invalid report period"
        ) from exc
    if period_end < period_start:
        raise _BspiMetricNotReportedError("BSPI article has reversed report period")

    body_values = sorted(
        {
            float(match.group("value"))
            for match in _BSPI_BODY_VALUE.finditer(text)
            if price_value_min <= float(match.group("value")) <= price_value_max
        }
    )
    if len(body_values) > 1:
        raise ValueError(f"BSPI article has multiple plausible values: {body_values}")
    if body_values:
        return {
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
            "observation_date": period_end.isoformat(),
            "value": body_values[0],
            "source_field_alignment": "article_body",
        }
    title_values = sorted(
        {
            float(match.group("value"))
            for match in _BSPI_TITLE_VALUE.finditer(_bspi_plain_text(listing_title))
            if price_value_min <= float(match.group("value")) <= price_value_max
        }
    )
    if allow_title_value and len(title_values) == 1:
        return {
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
            "observation_date": period_end.isoformat(),
            "value": title_values[0],
            "source_field_alignment": "title_value_with_body_period",
        }
    raise _BspiMetricNotReportedError("BSPI article missing unique index value")

def _annotate_source_diagnostics(
    items: Sequence[Mapping[str, Any]],
    *,
    source_profile: str,
    research_role: str,
) -> List[Dict[str, Any]]:
    annotated: List[Dict[str, Any]] = []
    for item in items:
        row = dict(item)
        row.setdefault("source_profile", source_profile)
        if research_role:
            row.setdefault("research_role", research_role)
        annotated.append(row)
    return annotated

def _is_isolated_comparison_diagnostic(item: Mapping[str, Any]) -> bool:
    reason = str(item.get("reason") or "")
    if reason in {
        "comparison_source_observation_stale",
        "bspi_compiler_reprint_value_conflict",
    }:
        return True
    return (
        str(item.get("research_role") or "") == "comparison"
        and reason in _ISOLATED_COMPARISON_REASONS
    )

def _bspi_overlap_conflict_warnings(
    observations: Sequence[CommodityObservation],
    *,
    sibling_series_id: str,
    stored_values: Mapping[str, float],
) -> List[Dict[str, Any]]:
    warnings: List[Dict[str, Any]] = []
    for observation in observations:
        stored = stored_values.get(observation.observation_date)
        if stored is None or float(stored) == float(observation.value):
            continue
        warnings.append(
            {
                "reason": "bspi_compiler_reprint_value_conflict",
                "series_id": observation.series_id,
                "other_series_id": sibling_series_id,
                "observation_date": observation.observation_date,
                "value": float(observation.value),
                "other_value": float(stored),
            }
        )
    return warnings

class CctdaBspiPortPriceProvider:
    """Weekly Bohai-Rim Steam-Coal Price Index from public CCTDA articles."""

    _LISTING_ROW = re.compile(
        r"<li\b[^>]*>\s*<el-link\b[^>]*href=[\"'](?P<url>[^\"']+)[\"'][^>]*>"
        r"(?P<title>[^<]*)</el-link>\s*<span\b[^>]*>(?P<date>20\d{2}-\d{2}-\d{2})"
        r"</span>\s*</li>",
        re.IGNORECASE,
    )
    _PERIOD = _BSPI_PERIOD
    _PUBLICATION_DATE = re.compile(
        r"(?P<date>20\d{2}-\d{2}-\d{2})\s+\d{2}:\d{2}:\d{2}"
    )
    _BODY_VALUE = _BSPI_BODY_VALUE
    _TITLE_VALUE = _BSPI_TITLE_VALUE

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})
        self.timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        self.listing_urls = [
            str(item)
            for item in self.source_cfg.get("listing_urls", [])
            if str(item).strip()
        ] or ["https://www.cctda.org.cn/list-6-1.html"]
        self.headers = {
            "User-Agent": str(
                self.source_cfg.get("user_agent")
                or "QuoteSystem/SpecialCommodityMarketData"
            ),
            "Referer": self.listing_urls[0],
        }
        self.tls_config = tls_config_from_source_config(
            "cctda_bspi_weekly_port_price", self.source_cfg
        )

    @staticmethod
    def _is_article_url(url: str) -> bool:
        parsed = urlsplit(url)
        path = (parsed.path or "").strip()
        if path in {"", "/"}:
            return False
        query = dict(parse_qsl(parsed.query))
        action = str(query.get("a") or "").lower()
        if action == "lists":
            return False
        return True

    @staticmethod
    def _plain_text(value: str) -> str:
        return _bspi_plain_text(value)

    @classmethod
    def parse_article(
        cls,
        html: str,
        *,
        source_url: str,
        listing_title: str,
        price_value_min: float = 100.0,
        price_value_max: float = 3000.0,
    ) -> Dict[str, Any]:
        parsed = parse_bspi_period_and_value(
            html,
            listing_title=listing_title,
            price_value_min=price_value_min,
            price_value_max=price_value_max,
            allow_title_value=True,
        )
        publication_match = cls._PUBLICATION_DATE.search(_bspi_plain_text(html))
        if publication_match is None:
            raise ValueError("CCTDA BSPI article missing publication date")
        parsed["publication_date"] = publication_match.group("date")
        parsed["source_url"] = source_url
        return parsed

    def _fetch_html(self, url: str, *, context: str) -> str:
        response = resolve_facade_override("_request_with_retry", _request_with_retry)(
            url,
            headers=self.headers,
            timeout=self.timeout,
            tls_config=self.tls_config,
            retry_cfg=self.source_cfg.get("request_retry"),
            log_context=context,
        )
        response.encoding = response.apparent_encoding or response.encoding
        return response.text

    def _discover_articles(
        self, start: Optional[date], end: Optional[date]
    ) -> tuple[List[Dict[str, str]], List[Dict[str, Any]]]:
        discovered: Dict[str, Dict[str, str]] = {}
        warnings: List[Dict[str, Any]] = []
        max_pages = max(1, int(self.source_cfg.get("listing_max_pages") or 38))
        for configured_url in self.listing_urls:
            for page in range(1, max_pages + 1):
                page_url = re.sub(r"-\d+\.html$", f"-{page}.html", configured_url)
                try:
                    listing_html = self._fetch_html(
                        page_url, context=f"cctda_bspi_listing page={page}"
                    )
                except Exception as exc:
                    warnings.append(
                        {
                            "reason": "cctda_bspi_listing_failed",
                            "source_url": page_url,
                            "page": page,
                            "error": str(exc),
                        }
                    )
                    break
                page_dates: List[date] = []
                page_rows = 0
                for match in self._LISTING_ROW.finditer(listing_html):
                    title = self._plain_text(match.group("title"))
                    if "BSPI" not in title.upper() and "环渤海动力煤价格指数" not in title:
                        continue
                    publication_date = date.fromisoformat(match.group("date"))
                    page_dates.append(publication_date)
                    page_rows += 1
                    if start and publication_date < start:
                        continue
                    if end and publication_date > end + timedelta(days=14):
                        continue
                    source_url = urljoin(
                        page_url, html_lib.unescape(match.group("url"))
                    )
                    if not self._is_article_url(source_url):
                        continue
                    discovered[source_url] = {
                        "title": title,
                        "publication_date": publication_date.isoformat(),
                        "source_url": source_url,
                    }
                logger.info(
                    "[CctdaBspiPortPrice] listing progress source=%s page=%s/%s "
                    "page_rows=%s candidates=%s oldest=%s newest=%s",
                    configured_url,
                    page,
                    max_pages,
                    page_rows,
                    len(discovered),
                    min(page_dates).isoformat() if page_dates else None,
                    max(page_dates).isoformat() if page_dates else None,
                )
                if page_rows == 0 or (
                    start and page_dates and min(page_dates) < start
                ):
                    break
        rows = sorted(
            discovered.values(), key=lambda item: item["publication_date"]
        )
        if not start and not end and rows:
            rows = rows[-1:]
        return rows, warnings

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        start = _parse_date(start_date)
        end = _parse_date(end_date)
        if start and end and start > end:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "invalid_cctda_bspi_date_range",
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                ]
            )
        unsupported = [
            item.series_id
            for item in series
            if item.source_symbol.upper() != "BSPI"
        ]
        if unsupported:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "unsupported_cctda_bspi_source_symbol",
                        "series_ids": unsupported,
                    }
                ]
            )
        logger.info(
            "[CctdaBspiPortPrice] fetch start range=%s..%s series=%s",
            start_date,
            end_date,
            len(series),
        )
        articles, warnings = self._discover_articles(start, end)
        observations: List[CommodityObservation] = []
        parse_failures: List[Dict[str, Any]] = []
        reports_without_metric: List[Dict[str, Any]] = []
        parsed_article_count = 0
        price_value_min = float(self.source_cfg.get("price_value_min") or 100.0)
        price_value_max = float(self.source_cfg.get("price_value_max") or 3000.0)
        progress_every = max(
            1, int(self.source_cfg.get("progress_log_every_articles") or 10)
        )
        title_value_recoveries = 0
        out_of_range_articles = 0
        late_published_retained = 0
        period_lag_exceeded = 0
        max_period_lag_days = max(
            1, int(self.source_cfg.get("max_period_lag_days") or 60)
        )
        for index, article in enumerate(articles, start=1):
            try:
                parsed = self.parse_article(
                    self._fetch_html(
                        article["source_url"],
                        context=f"cctda_bspi_article index={index}",
                    ),
                    source_url=article["source_url"],
                    listing_title=article["title"],
                    price_value_min=price_value_min,
                    price_value_max=price_value_max,
                )
            except _BspiMetricNotReportedError as exc:
                reports_without_metric.append(
                    {
                        "publication_date": article["publication_date"],
                        "source_url": article["source_url"],
                        "reason": str(exc),
                    }
                )
            except Exception as exc:
                parse_failures.append(
                    {
                        "reason": "cctda_bspi_parse_failed",
                        "publication_date": article["publication_date"],
                        "source_url": article["source_url"],
                        "error": str(exc),
                    }
                )
            else:
                parsed_article_count += 1
                observed = date.fromisoformat(parsed["observation_date"])
                published = _parse_date(parsed.get("publication_date"))
                if end and observed > end:
                    out_of_range_articles += 1
                    continue
                if published is not None and observed < published - timedelta(
                    days=max_period_lag_days
                ):
                    period_lag_exceeded += 1
                    continue
                if start and observed < start:
                    late_published_retained += 1
                if parsed["source_field_alignment"] == "title_value_with_body_period":
                    title_value_recoveries += 1
                for item in series:
                    observations.append(
                        _build_observation(
                            item=item,
                            source_profile=self.source_profile,
                            source_cfg=self.source_cfg,
                            observation_date=parsed["observation_date"],
                            value=parsed["value"],
                            source_url=parsed["source_url"],
                            source_symbol=item.source_symbol,
                            raw_payload=parsed,
                            metadata={
                                "data_kind": "market_price",
                                "publication_date": parsed["publication_date"],
                                "source_period_start": parsed["period_start"],
                                "source_period_end": parsed["period_end"],
                                "region": "Bohai-Rim six coal ports",
                                "specification": "BSPI weekly composite index",
                                "source_report": "CCTDA public BSPI article",
                                "source_field_alignment": parsed[
                                    "source_field_alignment"
                                ],
                                "not_daily_spot_price": True,
                                "not_long_term_contract_price": True,
                            },
                        )
                    )
            if index % progress_every == 0 or index == len(articles):
                logger.info(
                    "[CctdaBspiPortPrice] article progress processed=%s/%s "
                    "observations=%s metric_absent=%s parse_failures=%s "
                    "out_of_range=%s title_value_recoveries=%s",
                    index,
                    len(articles),
                    len(observations),
                    len(reports_without_metric),
                    len(parse_failures),
                    out_of_range_articles,
                    title_value_recoveries,
                )
        warnings.extend(parse_failures)
        blockers: List[Dict[str, Any]] = []
        if articles and parsed_article_count == 0:
            blockers.append(
                {
                    "reason": "cctda_bspi_no_parseable_observations",
                    "articles": len(articles),
                    "reports_without_metric": len(reports_without_metric),
                    "parse_failures": len(parse_failures),
                }
            )
        logger.info(
            "[CctdaBspiPortPrice] fetch done range=%s..%s articles=%s "
            "observations=%s metric_absent=%s title_value_recoveries=%s "
            "out_of_range=%s late_published=%s period_lag_exceeded=%s "
            "warnings=%s blockers=%s",
            start_date,
            end_date,
            len(articles),
            len(observations),
            len(reports_without_metric),
            title_value_recoveries,
            out_of_range_articles,
            late_published_retained,
            period_lag_exceeded,
            len(warnings),
            len(blockers),
        )
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            blockers=blockers,
            metadata={
                "provider": "China Coal Transportation and Distribution Association",
                "articles_discovered": len(articles),
                "rows": len(observations),
                "source_coverage": {
                    "articles_discovered": len(articles),
                    "metric_observations": len(observations),
                    "reports_without_metric": len(reports_without_metric),
                    "parse_failures": len(parse_failures),
                    "out_of_range_after_period_parse": out_of_range_articles,
                    "late_published_retained": late_published_retained,
                    "period_lag_exceeded": period_lag_exceeded,
                    "title_value_recoveries": title_value_recoveries,
                    "coverage_ratio": (
                        len(observations)
                        / (len(articles) - out_of_range_articles)
                        if len(articles) > out_of_range_articles
                        else None
                    ),
                    "metric_absent_samples": reports_without_metric[:10],
                },
                "quality_diagnostics": {
                    "observations": _observation_quality_diagnostics(observations)
                },
                "date_gap_fill": {
                    "expected_periods": 0 if not articles else len(articles),
                    "unresolved_dates": 0,
                },
            },
        )

class CqcoalBspiPortPriceProvider:
    """Weekly Bohai-Rim Steam-Coal Price Index from 秦皇岛煤炭网 weekly reviews."""

    _TITLE_MARKERS = ("环渤海动力煤价格指数周评",)
    _HOMEPAGE_SNAPSHOT_MARKERS = ("infonew", "indexmark/infonew")

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})
        self.timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        self.base_url = str(
            self.source_cfg.get("base_url") or "http://www.cqcoal.com"
        ).rstrip("/")
        self.listing_endpoint = str(
            self.source_cfg.get("listing_endpoint")
            or f"{self.base_url}/mars-web/indexmark/listPage"
        )
        self.article_endpoint = str(
            self.source_cfg.get("article_endpoint")
            or f"{self.base_url}/mars-web/indexmark/infoById"
        )
        self.article_url_template = str(
            self.source_cfg.get("article_url_template")
            or f"{self.base_url}/exp/checkdet.jsp?id={{id}}"
        )
        self.headers = {
            "User-Agent": str(
                self.source_cfg.get("user_agent")
                or "QuoteSystem/SpecialCommodityMarketData"
            ),
            "Referer": str(
                self.source_cfg.get("catalog_evidence_url")
                or f"{self.base_url}/exp/weeklycheck.jsp"
            ),
            "X-Requested-With": "XMLHttpRequest",
        }
        self.tls_config = tls_config_from_source_config(
            "cqcoal_bspi_weekly_port_price", self.source_cfg
        )

    def _is_homepage_snapshot(self, value: str) -> bool:
        text = str(value or "").lower()
        return any(marker in text for marker in self._HOMEPAGE_SNAPSHOT_MARKERS)

    def _is_weekly_review_title(self, title: str) -> bool:
        return any(marker in title for marker in self._TITLE_MARKERS)

    def _article_url(self, article_id: str) -> str:
        return self.article_url_template.format(id=article_id)

    def _post_json(
        self, url: str, data: Mapping[str, Any], *, context: str
    ) -> Mapping[str, Any]:
        if self._is_homepage_snapshot(url):
            raise ValueError("homepage snapshot endpoint is not a weekly-review catalog")
        response = _request_post_with_retry(
            url,
            data=data,
            headers=self.headers,
            timeout=self.timeout,
            tls_config=self.tls_config,
            retry_cfg=self.source_cfg.get("request_retry"),
            log_context=context,
        )
        payload = response.json()
        if not isinstance(payload, Mapping):
            raise ValueError(f"{context} returned a non-object payload")
        return payload

    def _discover_articles(
        self, start: Optional[date], end: Optional[date]
    ) -> tuple[List[Dict[str, str]], List[Dict[str, Any]]]:
        discovered: Dict[str, Dict[str, str]] = {}
        warnings: List[Dict[str, Any]] = []
        max_pages = max(1, int(self.source_cfg.get("listing_max_pages") or 40))
        page_size = max(1, int(self.source_cfg.get("listing_page_size") or 50))
        for page in range(1, max_pages + 1):
            try:
                payload = self._post_json(
                    self.listing_endpoint,
                    {
                        "page": str(page),
                        "rows": str(page_size),
                        "sidx": "INFO_DTE",
                        "sord": "desc",
                    },
                    context=f"cqcoal_bspi_listing page={page}",
                )
            except Exception as exc:
                warnings.append(
                    {
                        "reason": "cqcoal_bspi_listing_failed",
                        "source_url": self.listing_endpoint,
                        "page": page,
                        "error": str(exc),
                    }
                )
                break
            data = payload.get("data")
            rows = data.get("list") if isinstance(data, Mapping) else None
            if not isinstance(rows, list):
                warnings.append(
                    {
                        "reason": "cqcoal_bspi_listing_failed",
                        "source_url": self.listing_endpoint,
                        "page": page,
                        "error": "listing payload missing list",
                    }
                )
                break
            page_dates: List[date] = []
            page_rows = 0
            for raw in rows:
                if not isinstance(raw, Mapping):
                    continue
                page_rows += 1
                title = _bspi_plain_text(str(raw.get("info_til") or raw.get("title") or ""))
                if not self._is_weekly_review_title(title):
                    continue
                publication_raw = str(raw.get("info_dteStr") or "")[:10]
                publication_date = _parse_date(publication_raw)
                if publication_date is None:
                    continue
                page_dates.append(publication_date)
                if start and publication_date < start:
                    continue
                if end and publication_date > end + timedelta(days=14):
                    continue
                article_id = str(raw.get("id") or "").strip()
                if not article_id:
                    continue
                source_url = self._article_url(article_id)
                if self._is_homepage_snapshot(source_url):
                    continue
                discovered[article_id] = {
                    "id": article_id,
                    "title": title,
                    "publication_date": publication_date.isoformat(),
                    "source_url": source_url,
                }
            logger.info(
                "[CqcoalBspiPortPrice] listing progress page=%s/%s page_rows=%s "
                "candidates=%s oldest=%s newest=%s",
                page,
                max_pages,
                page_rows,
                len(discovered),
                min(page_dates).isoformat() if page_dates else None,
                max(page_dates).isoformat() if page_dates else None,
            )
            if page_rows == 0 or (start and page_dates and min(page_dates) < start):
                break
            if isinstance(data, Mapping) and not data.get("hasNextPage"):
                pages = data.get("pages")
                if pages is not None and page >= int(pages):
                    break
        rows = sorted(discovered.values(), key=lambda item: item["publication_date"])
        if not start and not end and rows:
            rows = rows[-1:]
        return rows, warnings

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        start = _parse_date(start_date)
        end = _parse_date(end_date)
        if start and end and start > end:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "invalid_cqcoal_bspi_date_range",
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                ]
            )
        unsupported = [
            item.series_id
            for item in series
            if item.source_symbol.upper() != "BSPI"
        ]
        if unsupported:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "unsupported_cqcoal_bspi_source_symbol",
                        "series_ids": unsupported,
                    }
                ]
            )
        if self._is_homepage_snapshot(self.listing_endpoint) or self._is_homepage_snapshot(
            self.article_endpoint
        ):
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "cqcoal_bspi_homepage_snapshot_rejected",
                        "listing_endpoint": self.listing_endpoint,
                        "article_endpoint": self.article_endpoint,
                    }
                ]
            )
        logger.info(
            "[CqcoalBspiPortPrice] fetch start range=%s..%s series=%s",
            start_date,
            end_date,
            len(series),
        )
        articles, warnings = self._discover_articles(start, end)
        observations: List[CommodityObservation] = []
        parse_failures: List[Dict[str, Any]] = []
        reports_without_metric: List[Dict[str, Any]] = []
        parsed_article_count = 0
        price_value_min = float(self.source_cfg.get("price_value_min") or 100.0)
        price_value_max = float(self.source_cfg.get("price_value_max") or 3000.0)
        progress_every = max(
            1, int(self.source_cfg.get("progress_log_every_articles") or 10)
        )
        title_value_recoveries = 0
        out_of_range_articles = 0
        late_published_retained = 0
        period_lag_exceeded = 0
        max_period_lag_days = max(
            1, int(self.source_cfg.get("max_period_lag_days") or 60)
        )
        for index, article in enumerate(articles, start=1):
            try:
                payload = self._post_json(
                    self.article_endpoint,
                    {"id": article["id"]},
                    context=f"cqcoal_bspi_article id={article['id']}",
                )
                raw = payload.get("data")
                if not isinstance(raw, Mapping):
                    raise ValueError("article payload missing data object")
                body = str(raw.get("info_cont") or "")
                parsed = parse_bspi_period_and_value(
                    body,
                    listing_title=article["title"],
                    price_value_min=price_value_min,
                    price_value_max=price_value_max,
                    allow_title_value=True,
                )
                parsed["publication_date"] = article["publication_date"]
                parsed["source_url"] = article["source_url"]
            except _BspiMetricNotReportedError as exc:
                reports_without_metric.append(
                    {
                        "publication_date": article["publication_date"],
                        "source_url": article["source_url"],
                        "reason": str(exc),
                    }
                )
            except Exception as exc:
                parse_failures.append(
                    {
                        "reason": "cqcoal_bspi_parse_failed",
                        "publication_date": article["publication_date"],
                        "source_url": article["source_url"],
                        "error": str(exc),
                    }
                )
            else:
                parsed_article_count += 1
                observed = date.fromisoformat(parsed["observation_date"])
                published = _parse_date(parsed.get("publication_date"))
                if end and observed > end:
                    out_of_range_articles += 1
                    continue
                if published is not None and observed < published - timedelta(
                    days=max_period_lag_days
                ):
                    period_lag_exceeded += 1
                    continue
                if start and observed < start:
                    late_published_retained += 1
                if parsed["source_field_alignment"] == "title_value_with_body_period":
                    title_value_recoveries += 1
                for item in series:
                    observations.append(
                        _build_observation(
                            item=item,
                            source_profile=self.source_profile,
                            source_cfg=self.source_cfg,
                            observation_date=parsed["observation_date"],
                            value=parsed["value"],
                            source_url=parsed["source_url"],
                            source_symbol=item.source_symbol,
                            raw_payload=parsed,
                            metadata={
                                "data_kind": "market_price",
                                "publication_date": parsed["publication_date"],
                                "source_period_start": parsed["period_start"],
                                "source_period_end": parsed["period_end"],
                                "region": "Bohai-Rim six coal ports",
                                "specification": "BSPI weekly composite index",
                                "source_report": "Qinhuangdao Coal Net weekly review",
                                "source_field_alignment": parsed[
                                    "source_field_alignment"
                                ],
                                "not_daily_spot_price": True,
                                "not_long_term_contract_price": True,
                            },
                        )
                    )
            if index % progress_every == 0 or index == len(articles):
                logger.info(
                    "[CqcoalBspiPortPrice] article progress processed=%s/%s "
                    "observations=%s metric_absent=%s parse_failures=%s "
                    "out_of_range=%s title_value_recoveries=%s",
                    index,
                    len(articles),
                    len(observations),
                    len(reports_without_metric),
                    len(parse_failures),
                    out_of_range_articles,
                    title_value_recoveries,
                )
        warnings.extend(parse_failures)
        blockers: List[Dict[str, Any]] = []
        if articles and parsed_article_count == 0:
            blockers.append(
                {
                    "reason": "cqcoal_bspi_no_parseable_observations",
                    "articles": len(articles),
                    "reports_without_metric": len(reports_without_metric),
                    "parse_failures": len(parse_failures),
                }
            )
        logger.info(
            "[CqcoalBspiPortPrice] fetch done range=%s..%s articles=%s "
            "observations=%s metric_absent=%s title_value_recoveries=%s "
            "out_of_range=%s late_published=%s period_lag_exceeded=%s "
            "warnings=%s blockers=%s",
            start_date,
            end_date,
            len(articles),
            len(observations),
            len(reports_without_metric),
            title_value_recoveries,
            out_of_range_articles,
            late_published_retained,
            period_lag_exceeded,
            len(warnings),
            len(blockers),
        )
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            blockers=blockers,
            metadata={
                "provider": "Qinhuangdao Coal Net",
                "articles_discovered": len(articles),
                "rows": len(observations),
                "source_coverage": {
                    "articles_discovered": len(articles),
                    "metric_observations": len(observations),
                    "reports_without_metric": len(reports_without_metric),
                    "parse_failures": len(parse_failures),
                    "out_of_range_after_period_parse": out_of_range_articles,
                    "late_published_retained": late_published_retained,
                    "period_lag_exceeded": period_lag_exceeded,
                    "title_value_recoveries": title_value_recoveries,
                    "coverage_ratio": (
                        len(observations)
                        / (len(articles) - out_of_range_articles)
                        if len(articles) > out_of_range_articles
                        else None
                    ),
                    "metric_absent_samples": reports_without_metric[:10],
                },
                "quality_diagnostics": {
                    "observations": _observation_quality_diagnostics(observations)
                },
                "date_gap_fill": {
                    "expected_periods": 0 if not articles else len(articles),
                    "unresolved_dates": 0,
                },
            },
        )
