"""CCTDA TTCI port inventory provider."""

from __future__ import annotations

import re
import html as html_lib
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import urljoin

from utils.http_transport import tls_config_from_source_config

from .common import (
    _build_observation,
    _observation_quality_diagnostics,
    _parse_date,
    _request_with_retry,
    logger,
    resolve_facade_override,
)
from .models import CommodityObservation, CommodityProviderResult, CommoditySeries


class _CctdaInventoryNotReportedError(ValueError):
    """The source report does not disclose the configured inventory metric."""

class _CctdaInventoryAmbiguousError(ValueError):
    """The source report mentions inventory but cannot be normalized safely."""

class CctdaTtciPortInventoryProvider:
    """Weekly Bohai-Rim port coal inventory from CCTDA TTCI reports."""

    _LISTING_LINK = re.compile(
        r"<el-link\b[^>]*href=[\"'](?P<url>[^\"']+)[\"'][^>]*>"
        r"(?P<title>.*?)</el-link>",
        re.IGNORECASE | re.DOTALL,
    )
    _PERIOD = re.compile(
        r"TTCI.*?[（(](?P<start_year>\d{4})年(?P<start_month>\d{1,2})月"
        r"(?P<start_day>\d{1,2})日\s*[-—至]\s*"
        r"(?:(?P<end_year>\d{4})年)?(?:(?P<end_month>\d{1,2})月)?"
        r"(?P<end_day>\d{1,2})日[）)]"
    )
    _PUBLICATION_DATE = re.compile(
        r"(?P<date>20\d{2}-\d{2}-\d{2})\s+\d{2}:\d{2}:\d{2}"
        r"\s*来源[：:]\s*中国煤炭运销协会"
    )
    _PORT_METRIC_CLAUSE = re.compile(
        r"(?:截止|截至).{0,80}?环渤海港口(?P<body>.{0,400}?)(?:环比|[。；])"
    )
    _FOUR_PORT_INVENTORY = re.compile(
        r"(?:截止|截至)(?:到)?\s*[：:]?\s*.{0,80}?"
        r"环渤海四港合计库存\s*(?:为|降至|至)?\s*"
        r"(?P<value>\d+(?:\.\d+)?)\s*万?\s*吨"
    )
    _TON_VALUE = re.compile(
        r"(?P<value>\d+(?:\.\d+)?)\s*万?\s*吨"
    )
    _LABELED_INVENTORY = re.compile(
        r"库\s*存\s*(?P<value>\d+(?:\.\d+)?)\s*万?\s*吨"
    )

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})
        self.timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        self.listing_urls = [
            str(item)
            for item in self.source_cfg.get("listing_urls", [])
            if str(item).strip()
        ] or ["https://www.cctda.org.cn/list-42-1.html"]
        self.headers = {
            "User-Agent": str(
                self.source_cfg.get("user_agent")
                or "QuoteSystem/SpecialCommodityMarketData"
            ),
            "Referer": self.listing_urls[0],
        }
        self.tls_config = tls_config_from_source_config(
            "cctda_ttci_port_inventory", self.source_cfg
        )

    @staticmethod
    def _plain_text(value: str) -> str:
        text = re.sub(r"<script\b.*?</script>", " ", value, flags=re.I | re.S)
        text = re.sub(r"<style\b.*?</style>", " ", text, flags=re.I | re.S)
        text = re.sub(r"<[^>]+>", " ", text)
        return " ".join(html_lib.unescape(text).replace("\xa0", " ").split())

    @classmethod
    def parse_period(cls, title: str) -> Optional[Dict[str, str]]:
        normalized = cls._plain_text(title)
        match = cls._PERIOD.search(normalized)
        if match is None:
            return None
        start_year = int(match.group("start_year"))
        start_month = int(match.group("start_month"))
        start_day = int(match.group("start_day"))
        end_year = int(match.group("end_year") or start_year)
        end_month = int(match.group("end_month") or start_month)
        end_day = int(match.group("end_day"))
        if match.group("end_year") is None and end_month < start_month:
            end_year += 1
        try:
            period_start = date(start_year, start_month, start_day)
            period_end = date(end_year, end_month, end_day)
        except ValueError:
            return None
        if period_end < period_start:
            return None
        return {
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
            "observation_date": period_end.isoformat(),
        }

    @classmethod
    def parse_article(
        cls,
        html: str,
        *,
        source_url: str,
        period: Mapping[str, str],
        inventory_value_min: float = 800.0,
        inventory_value_max: float = 6000.0,
    ) -> Dict[str, Any]:
        text = cls._plain_text(html)
        selected_value: Optional[float] = None
        source_field_alignment = "aligned"
        formal_values = sorted(
            {
                float(match.group("value"))
                for match in cls._FOUR_PORT_INVENTORY.finditer(text)
                if inventory_value_min
                <= float(match.group("value"))
                <= inventory_value_max
            }
        )
        if len(formal_values) > 1:
            raise _CctdaInventoryAmbiguousError(
                "CCTDA TTCI report has multiple formal four-port inventory "
                f"values: {formal_values}"
            )
        if formal_values:
            selected_value = formal_values[0]

        metric_clause_values: List[float] = []
        for clause_match in cls._PORT_METRIC_CLAUSE.finditer(text):
            if selected_value is not None:
                break
            clause = clause_match.group("body")
            values = [
                float(match.group("value"))
                for match in cls._TON_VALUE.finditer(clause)
            ]
            metric_clause_values.extend(values)
            plausible = sorted(
                {
                    value
                    for value in values
                    if inventory_value_min <= value <= inventory_value_max
                }
            )
            if not plausible:
                continue
            if len(plausible) > 1:
                raise _CctdaInventoryAmbiguousError(
                    "CCTDA TTCI report has multiple plausible Bohai-Rim port "
                    f"inventory values: {plausible}"
                )
            selected_value = plausible[0]
            labeled = cls._LABELED_INVENTORY.search(clause)
            labeled_value = float(labeled.group("value")) if labeled else None
            if labeled_value != selected_value:
                source_field_alignment = "reconciled_by_inventory_value_range"
            break
        if selected_value is None:
            if metric_clause_values:
                raise _CctdaInventoryAmbiguousError(
                    "CCTDA TTCI formal Bohai-Rim port clause has no value "
                    "inside the governed range"
                )
            raise _CctdaInventoryNotReportedError(
                "CCTDA TTCI report missing Bohai-Rim port inventory"
            )
        publication = cls._PUBLICATION_DATE.search(text)
        if publication is None:
            raise ValueError("CCTDA TTCI report missing publication date")
        return {
            **dict(period),
            "publication_date": publication.group("date"),
            "value": selected_value,
            "source_field_alignment": source_field_alignment,
            "source_url": source_url,
        }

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

    def _discover_reports(
        self, start: Optional[date], end: Optional[date]
    ) -> tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        discovered: Dict[str, Dict[str, Any]] = {}
        warnings: List[Dict[str, Any]] = []
        max_pages = max(1, int(self.source_cfg.get("listing_max_pages") or 4))
        for configured_url in self.listing_urls:
            for page in range(1, max_pages + 1):
                page_url = re.sub(r"-\d+\.html$", f"-{page}.html", configured_url)
                try:
                    html = self._fetch_html(
                        page_url,
                        context=f"cctda_ttci_listing page={page}",
                    )
                except Exception as exc:
                    warnings.append(
                        {
                            "reason": "cctda_ttci_listing_failed",
                            "source_url": page_url,
                            "page": page,
                            "error": str(exc),
                        }
                    )
                    break
                list_start = html.find('class="news_list"')
                list_end = html.find('id="pages"', list_start + 1)
                listing_html = (
                    html[list_start:list_end]
                    if list_start >= 0 and list_end > list_start
                    else html
                )
                page_rows = 0
                page_dates: List[date] = []
                for match in self._LISTING_LINK.finditer(listing_html):
                    title = self._plain_text(match.group("title"))
                    period = self.parse_period(title)
                    if period is None:
                        continue
                    source_url = urljoin(page_url, html_lib.unescape(match.group("url")))
                    observed = date.fromisoformat(period["observation_date"])
                    page_dates.append(observed)
                    page_rows += 1
                    if start and observed < start:
                        continue
                    if end and observed > end:
                        continue
                    report = discovered.setdefault(
                        period["observation_date"],
                        {
                            **period,
                            "title": title,
                            "source_url": source_url,
                            "source_urls": [],
                        },
                    )
                    if source_url not in report["source_urls"]:
                        report["source_urls"].append(source_url)
                logger.info(
                    "[CctdaTtciPortInventory] listing progress source=%s page=%s/%s "
                    "page_rows=%s candidates=%s oldest=%s newest=%s",
                    configured_url,
                    page,
                    max_pages,
                    page_rows,
                    len(discovered),
                    min(page_dates).isoformat() if page_dates else None,
                    max(page_dates).isoformat() if page_dates else None,
                )
                if page_rows == 0 or (start and page_dates and min(page_dates) < start):
                    break
        rows = sorted(discovered.values(), key=lambda item: item["observation_date"])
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
                        "reason": "invalid_cctda_ttci_date_range",
                        "start_date": start_date,
                        "end_date": end_date,
                    }
                ]
            )
        unsupported = [
            item.series_id
            for item in series
            if item.source_symbol.upper() != "BOHAI_PORT_COAL_INVENTORY"
        ]
        if unsupported:
            return CommodityProviderResult(
                blockers=[
                    {
                        "reason": "unsupported_cctda_ttci_source_symbol",
                        "series_ids": unsupported,
                    }
                ]
            )
        logger.info(
            "[CctdaTtciPortInventory] fetch start range=%s..%s series=%s",
            start_date,
            end_date,
            len(series),
        )
        reports, warnings = self._discover_reports(start, end)
        observations: List[CommodityObservation] = []
        parse_failures: List[Dict[str, Any]] = []
        reports_without_inventory: List[Dict[str, Any]] = []
        alternate_source_recoveries = 0
        field_reconciliations = 0
        inventory_value_min = float(
            self.source_cfg.get("inventory_value_min") or 800.0
        )
        inventory_value_max = float(
            self.source_cfg.get("inventory_value_max") or 6000.0
        )
        progress_every = max(
            1, int(self.source_cfg.get("progress_log_every_articles") or 10)
        )
        for index, report in enumerate(reports, start=1):
            parsed: Optional[Dict[str, Any]] = None
            not_reported_urls: List[str] = []
            source_errors: List[Dict[str, str]] = []
            source_urls = list(report.get("source_urls") or [report["source_url"]])
            for source_index, source_url in enumerate(source_urls):
                try:
                    article_html = self._fetch_html(
                        source_url,
                        context=(
                            "cctda_ttci_article "
                            f"date={report['observation_date']} source={source_index + 1}"
                        ),
                    )
                    parsed = self.parse_article(
                        article_html,
                        source_url=source_url,
                        period=report,
                        inventory_value_min=inventory_value_min,
                        inventory_value_max=inventory_value_max,
                    )
                    if source_index:
                        alternate_source_recoveries += 1
                    break
                except _CctdaInventoryNotReportedError:
                    not_reported_urls.append(source_url)
                except Exception as exc:
                    source_errors.append(
                        {"source_url": source_url, "error": str(exc)}
                    )
            if parsed is None and source_errors:
                parse_failures.append(
                    {
                        "reason": "cctda_ttci_inventory_parse_failed",
                        "observation_date": report["observation_date"],
                        "source_urls": source_urls,
                        "errors": source_errors,
                    }
                )
            elif parsed is None:
                reports_without_inventory.append(
                    {
                        "observation_date": report["observation_date"],
                        "source_urls": not_reported_urls,
                    }
                )
            else:
                if parsed["source_field_alignment"] != "aligned":
                    field_reconciliations += 1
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
                                "data_kind": "industrial_indicator",
                                "publication_date": parsed["publication_date"],
                                "source_period_start": parsed["period_start"],
                                "source_period_end": parsed["period_end"],
                                "region": "Bohai-Rim coal ports",
                                "statistical_scope": "combined Bohai-Rim port coal inventory",
                                "source_report": "CCTDA TTCI weekly report",
                                "source_field_alignment": parsed[
                                    "source_field_alignment"
                                ],
                                "not_port_throughput": True,
                                "not_power_plant_inventory": True,
                            },
                        )
                    )
            if index % progress_every == 0 or index == len(reports):
                logger.info(
                    "[CctdaTtciPortInventory] article progress processed=%s/%s "
                    "observations=%s metric_absent=%s parse_failures=%s "
                    "field_reconciliations=%s",
                    index,
                    len(reports),
                    len(observations),
                    len(reports_without_inventory),
                    len(parse_failures),
                    field_reconciliations,
                )
        warnings.extend(parse_failures)
        blockers: List[Dict[str, Any]] = []
        if reports and not observations:
            blockers.append(
                {
                    "reason": "cctda_ttci_inventory_no_parseable_observations",
                    "reports": len(reports),
                    "parse_failures": len(parse_failures),
                }
            )
        logger.info(
            "[CctdaTtciPortInventory] fetch done range=%s..%s reports=%s "
            "observations=%s metric_absent=%s field_reconciliations=%s "
            "warnings=%s blockers=%s",
            start_date,
            end_date,
            len(reports),
            len(observations),
            len(reports_without_inventory),
            field_reconciliations,
            len(warnings),
            len(blockers),
        )
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            blockers=blockers,
            metadata={
                "provider": "China Coal Transportation and Distribution Association",
                "reports_discovered": len(reports),
                "rows": len(observations),
                "parse_failures": len(parse_failures),
                "source_coverage": {
                    "reports_discovered": len(reports),
                    "metric_observations": len(observations),
                    "reports_without_metric": len(reports_without_inventory),
                    "parse_failures": len(parse_failures),
                    "alternate_source_recoveries": alternate_source_recoveries,
                    "field_reconciliations": field_reconciliations,
                    "coverage_ratio": (
                        len(observations) / len(reports) if reports else None
                    ),
                    "metric_absent_samples": reports_without_inventory[:10],
                },
                "quality_diagnostics": {
                    "observations": _observation_quality_diagnostics(observations)
                },
            },
        )
