"""NBS 10-day production materials market price provider."""

from __future__ import annotations

import re
import io
from calendar import monthrange
from datetime import date, datetime, time as datetime_time, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

from research.temporal_data_availability import (
    AvailabilityEvidence,
    ReleaseException,
    ReleaseExceptionKind,
    ReleaseLifecycleStatus,
    ReleasePlan,
    evaluate_release,
    require_aware,
)
from utils.date_utils import get_shanghai_time
from utils.http_transport import tls_config_from_source_config

from .common import (
    _build_observation,
    _coerce_bool,
    _observation_quality_diagnostics,
    _parse_date,
    logger,
    resolve_facade_override,
)
from .models import CommodityObservation, CommodityProviderResult, CommoditySeries
from .providers_nbs_common import (
    NbsOfficialAccessChallengeError,
    NbsOfficialSearchBlockedError,
    _looks_like_nbs_access_challenge,
    _query_nbs_official_search,
    _request_nbs_official_page,
)


class NbsProductionMaterialsProvider:
    """Official NBS ten-day production-material market-price provider."""

    _MODERN_TITLE = re.compile(
        r"(?P<year>\d{4})\s*年\s*(?P<month>\d{1,2})\s*月\s*"
        r"(?P<period>[上中下])\s*旬.*流通领域重要生产资料市场价格变动情况"
    )
    _LEGACY_TITLE = re.compile(
        r"流通领域重要生产资料市场价格变动情况[（(]\s*"
        r"(?P<year>\d{4})\s*年\s*(?P<month>\d{1,2})\s*月\s*"
        r"(?P<start>\d{1,2})\s*日?\s*[-—至]\s*"
        r"(?P<end>\d{1,2})\s*日\s*[）)]"
    )

    def __init__(self, source_profile: str, source_cfg: Mapping[str, Any]):
        self.source_profile = source_profile
        self.source_cfg = dict(source_cfg or {})
        self.timeout = float(self.source_cfg.get("timeout_seconds") or 30)
        self.headers = {
            "User-Agent": str(
                self.source_cfg.get("user_agent")
                or "QuoteSystem/SpecialCommodityMarketData"
            ),
            "Referer": str(
                self.source_cfg.get("listing_url")
                or "https://www.stats.gov.cn/sj/zxfb/"
            ),
        }
        self.tls_config = tls_config_from_source_config(
            "nbs_production_material_prices", self.source_cfg
        )
        self._page_proxy_forced = False

    @classmethod
    def parse_period(cls, title: str) -> Optional[Dict[str, str]]:
        normalized = " ".join(str(title or "").split())
        match = cls._MODERN_TITLE.search(normalized)
        if match:
            year = int(match.group("year"))
            month = int(match.group("month"))
            period = match.group("period")
            start_day = {"上": 1, "中": 11, "下": 21}[period]
            end_day = {
                "上": 10,
                "中": 20,
                "下": min(30, monthrange(year, month)[1]),
            }[period]
        else:
            match = cls._LEGACY_TITLE.search(normalized)
            if not match:
                return None
            year = int(match.group("year"))
            month = int(match.group("month"))
            start_day = int(match.group("start"))
            end_day = int(match.group("end"))
        try:
            period_start = date(year, month, start_day)
            period_end = date(year, month, end_day)
        except ValueError:
            return None
        return {
            "observation_date": period_end.isoformat(),
            "period_start": period_start.isoformat(),
            "period_end": period_end.isoformat(),
        }

    @staticmethod
    def _clean_title(value: Any) -> str:
        text = re.sub(r"<[^>]+>", "", str(value or ""))
        return " ".join(text.replace("#数据发布#", "").strip(" 【】").split())

    def _search_page(self, *, page: int, sort: str, query: str) -> List[Dict[str, str]]:
        endpoint = str(
            self.source_cfg.get("search_endpoint_url")
            or "https://api.so-gov.cn/query/s"
        )
        documents = _query_nbs_official_search(
            endpoint=endpoint,
            site_code=str(self.source_cfg.get("search_site_code") or "bm36000002"),
            query=query,
            page=page,
            page_size=int(self.source_cfg.get("search_page_size") or 20),
            sort=sort,
            headers=self.headers,
            timeout=self.timeout,
            tls_config=self.tls_config,
            retry_cfg=self.source_cfg.get("search_request_retry"),
        )
        rows: List[Dict[str, str]] = []
        for result in documents:
            source = result.get("data") or {}
            source_url = str(source.get("url") or "")
            title = self._clean_title(source.get("titleO") or source.get("title"))
            period = self.parse_period(title)
            if period is None or "stats.gov.cn/" not in source_url:
                continue
            rows.append(
                {
                    **period,
                    "title": title,
                    "source_url": source_url.replace("http://", "https://", 1),
                    "publication_date": str(source.get("docDate") or "")[:10],
                }
            )
        return rows

    @staticmethod
    def _expected_periods(start: date, end: date) -> List[Dict[str, str]]:
        rows: List[Dict[str, str]] = []
        cursor = date(start.year, start.month, 1)
        while cursor <= end:
            last_day = monthrange(cursor.year, cursor.month)[1]
            lower_period_end = min(30, last_day)
            for start_day, end_day in ((1, 10), (11, 20), (21, lower_period_end)):
                period_end = date(cursor.year, cursor.month, end_day)
                if period_end < start or period_end > end:
                    continue
                rows.append(
                    {
                        "observation_date": period_end.isoformat(),
                        "period_start": date(cursor.year, cursor.month, start_day).isoformat(),
                        "period_end": period_end.isoformat(),
                    }
                )
            cursor = (
                date(cursor.year + 1, 1, 1)
                if cursor.month == 12
                else date(cursor.year, cursor.month + 1, 1)
            )
        return rows

    def _release_policy(self) -> Dict[str, Any]:
        raw = self.source_cfg.get("release_policy") or {}
        if not isinstance(raw, Mapping):
            raise ValueError("NBS release_policy must be an object")
        timezone_name = str(raw.get("timezone") or "Asia/Shanghai")
        try:
            timezone = ZoneInfo(timezone_name)
        except Exception as exc:
            raise ValueError(f"invalid NBS release timezone: {timezone_name}") from exc
        release_time_text = str(raw.get("release_time") or "10:00")
        try:
            release_time = datetime_time.fromisoformat(release_time_text)
        except ValueError as exc:
            raise ValueError(
                f"invalid NBS release_time: {release_time_text}"
            ) from exc
        grace_hours = float(raw.get("grace_hours", 8))
        if grace_hours < 0:
            raise ValueError("NBS release grace_hours must be non-negative")
        release_days = {
            "upper": int(raw.get("upper_period_release_day", 14)),
            "middle": int(raw.get("middle_period_release_day", 24)),
            "lower": int(raw.get("lower_period_release_day", 4)),
        }
        if release_days != {"upper": 14, "middle": 24, "lower": 4}:
            raise ValueError("NBS ten-day release days must follow the 14/24/4 convention")
        return {
            "timezone_name": timezone_name,
            "timezone": timezone,
            "release_time": release_time,
            "grace_hours": grace_hours,
            "release_days": release_days,
        }

    def _release_plan(self, period: Mapping[str, str]) -> ReleasePlan:
        policy = self._release_policy()
        period_start = date.fromisoformat(str(period["period_start"]))
        period_end = date.fromisoformat(str(period["period_end"]))
        if period_end.day == 10:
            release_date = date(period_end.year, period_end.month, 14)
        elif period_end.day == 20:
            release_date = date(period_end.year, period_end.month, 24)
        else:
            release_date = (
                date(period_end.year + 1, 1, 4)
                if period_end.month == 12
                else date(period_end.year, period_end.month + 1, 4)
            )
        expected_release_at = datetime.combine(
            release_date,
            policy["release_time"],
            tzinfo=policy["timezone"],
        )
        return ReleasePlan(
            observation_start=period_start,
            observation_end=period_end,
            expected_release_at=expected_release_at,
            grace_deadline_at=expected_release_at
            + timedelta(hours=policy["grace_hours"]),
        )

    def _publication_datetime(self, value: Any) -> Optional[datetime]:
        published = _parse_date(value)
        if published is None:
            return None
        policy = self._release_policy()
        return datetime.combine(
            published,
            policy["release_time"],
            tzinfo=policy["timezone"],
        )

    def _exact_search_query(self, period: Mapping[str, str]) -> str:
        start = date.fromisoformat(str(period["period_start"]))
        end = date.fromisoformat(str(period["period_end"]))
        if end.year >= 2019:
            marker = "上" if start.day == 1 else ("中" if start.day == 11 else "下")
            return f"{end.year}年{end.month}月{marker}旬流通领域重要生产资料市场价格变动情况"
        return (
            "流通领域重要生产资料市场价格变动情况"
            f"（{end.year}年{end.month}月{start.day}-{end.day}日）"
        )

    def _configured_observation_exceptions(
        self, start: date, end: date
    ) -> Dict[str, ReleaseException]:
        exceptions: Dict[str, ReleaseException] = {}
        for raw in self.source_cfg.get("observation_exceptions", []):
            if not isinstance(raw, Mapping):
                raise ValueError("NBS observation exception must be an object")
            observed = _parse_date(raw.get("observation_date"))
            reason = str(raw.get("reason") or "").strip()
            evidence_url = str(raw.get("evidence_url") or "").strip()
            if observed is None:
                raise ValueError("NBS observation exception requires observation_date")
            valid_period_ends = {
                10,
                20,
                min(30, monthrange(observed.year, observed.month)[1]),
            }
            if observed.day not in valid_period_ends:
                raise ValueError(
                    "NBS observation exception must target a governed ten-day period end"
                )
            kind = ReleaseExceptionKind(
                str(raw.get("kind") or ReleaseExceptionKind.CANCELLED.value)
            )
            replacement = raw.get("replacement_release_at")
            replacement_release_at = None
            if replacement:
                replacement_release_at = datetime.fromisoformat(str(replacement))
            exception = ReleaseException(
                kind=kind,
                reason=reason,
                evidence_url=evidence_url,
                replacement_release_at=replacement_release_at,
            )
            if start <= observed <= end:
                exceptions[observed.isoformat()] = exception
        return exceptions

    @staticmethod
    def _exception_samples(
        exceptions: Mapping[str, ReleaseException],
    ) -> List[Dict[str, Any]]:
        return [
            {
                "observation_date": observation_date,
                "kind": exception.kind.value,
                "reason": exception.reason,
                "evidence_url": exception.evidence_url,
                "replacement_release_at": (
                    exception.replacement_release_at.isoformat()
                    if exception.replacement_release_at
                    else None
                ),
            }
            for observation_date, exception in sorted(exceptions.items())[:20]
        ]

    @staticmethod
    def _grace_period_count(
        release_plans: Mapping[str, tuple[ReleasePlan, Any]],
        evaluated_at: datetime,
    ) -> int:
        return sum(
            decision.expected_release_at <= evaluated_at <= decision.grace_deadline_at
            for _, decision in release_plans.values()
            if decision.status != ReleaseLifecycleStatus.CANCELLED
        )

    @staticmethod
    def _not_due_period_count(
        release_plans: Mapping[str, tuple[ReleasePlan, Any]],
        evaluated_at: datetime,
    ) -> int:
        return sum(
            decision.expected_release_at > evaluated_at
            for _, decision in release_plans.values()
            if decision.status != ReleaseLifecycleStatus.CANCELLED
        )

    @staticmethod
    def _release_plan_rows(
        periods: Sequence[Mapping[str, str]],
        release_plans: Mapping[str, tuple[ReleasePlan, Any]],
        exceptions: Mapping[str, ReleaseException],
    ) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for period in periods:
            observation_date = str(period["observation_date"])
            plan, decision = release_plans[observation_date]
            exception = exceptions.get(observation_date)
            rows.append(
                {
                    **dict(period),
                    "expected_release_at": decision.expected_release_at.isoformat(),
                    "grace_deadline_at": decision.grace_deadline_at.isoformat(),
                    "release_status": decision.status.value,
                    "exception_kind": exception.kind.value if exception else None,
                    "exception_reason": exception.reason if exception else None,
                    "evidence_url": exception.evidence_url if exception else None,
                    "planned_release_at": plan.expected_release_at.isoformat(),
                }
            )
        return rows

    def _discover_articles(
        self, start: date, end: date
    ) -> tuple[List[Dict[str, str]], List[Dict[str, Any]], Dict[str, Any]]:
        query = str(
            self.source_cfg.get("search_query")
            or "流通领域重要生产资料市场价格变动情况 山西优混"
        )
        max_pages = max(1, int(self.source_cfg.get("search_max_pages_per_sort") or 20))
        discovered: Dict[str, Dict[str, str]] = {}
        warnings: List[Dict[str, Any]] = []
        request_count = 0
        search_access_blocked = False
        exact_failure_dates: set[str] = set()
        evaluated_at = resolve_facade_override("get_shanghai_time", get_shanghai_time)()
        all_expected_periods = self._expected_periods(start, end)
        governed_exceptions = self._configured_observation_exceptions(start, end)
        release_plans: Dict[str, tuple[ReleasePlan, Any]] = {}
        for period in all_expected_periods:
            observation_date = period["observation_date"]
            plan = self._release_plan(period)
            release_plans[observation_date] = (
                plan,
                evaluate_release(
                    plan,
                    evaluated_at=evaluated_at,
                    exception=governed_exceptions.get(observation_date),
                ),
            )
        expected_periods = [
            period
            for period in all_expected_periods
            if governed_exceptions.get(period["observation_date"], None) is None
            or governed_exceptions[period["observation_date"]].kind
            != ReleaseExceptionKind.CANCELLED
        ]
        expected_periods = [
            period
            for period in expected_periods
            if release_plans[period["observation_date"]][1].expected_release_at
            <= evaluated_at
        ]
        expected_date_keys = {
            period["observation_date"] for period in expected_periods
        }
        publication_eligible_end = (
            max(expected_date_keys) if expected_date_keys else None
        )
        short_range_limit = max(1, int(self.source_cfg.get("exact_only_max_periods") or 12))
        if len(expected_periods) > short_range_limit:
            for sort in ("dateAsc", "dateDesc"):
                previous_signature: Optional[tuple[str, ...]] = None
                for page in range(1, max_pages + 1):
                    try:
                        rows = self._search_page(page=page, sort=sort, query=query)
                    except NbsOfficialSearchBlockedError as exc:
                        warnings.append(
                            {
                                "reason": "nbs_article_search_access_blocked",
                                "sort": sort,
                                "page": page,
                                "error": str(exc),
                            }
                        )
                        search_access_blocked = True
                        break
                    except Exception as exc:
                        warnings.append(
                            {
                                "reason": "nbs_article_search_failed",
                                "sort": sort,
                                "page": page,
                                "error": str(exc),
                            }
                        )
                        break
                    request_count += 1
                    signature = tuple(sorted(row["source_url"] for row in rows))
                    if page > 1 and signature == previous_signature:
                        break
                    previous_signature = signature
                    for row in rows:
                        observed = date.fromisoformat(row["observation_date"])
                        if (
                            start <= observed <= end
                            and row["observation_date"] in expected_date_keys
                        ):
                            discovered[row["observation_date"]] = row
                    logger.info(
                        "[NbsProductionMaterials] discovery progress sort=%s page=%s/%s candidates=%s range=%s..%s",
                        sort,
                        page,
                        max_pages,
                        len(discovered),
                        start,
                        end,
                    )
                if search_access_blocked:
                    break

            if not discovered:
                warnings.append(
                    {
                        "reason": "nbs_broad_discovery_empty_anomaly",
                        "expected_periods": len(expected_periods),
                        "message": "both official broad-search passes returned no parseable articles",
                    }
                )
                source_failure_periods = [
                    period["observation_date"] for period in expected_periods
                ]
                diagnostics = {
                    "enabled": True,
                    "expected_periods": len(all_expected_periods),
                    "search_expected_periods": len(expected_periods),
                    "discovered_periods": 0,
                    "governed_exception_dates": len(governed_exceptions),
                    "governed_exception_samples": self._exception_samples(
                        governed_exceptions
                    ),
                    "not_due_periods": self._not_due_period_count(
                        release_plans, evaluated_at
                    ),
                    "grace_periods": self._grace_period_count(
                        release_plans, evaluated_at
                    ),
                    "unresolved_dates": 0,
                    "unresolved_samples": [],
                    "source_failure_dates": len(source_failure_periods),
                    "source_failure_samples": source_failure_periods[:50],
                    "publication_eligible_end": publication_eligible_end,
                    "release_plans": self._release_plan_rows(
                        all_expected_periods,
                        release_plans,
                        governed_exceptions,
                    ),
                }
                logger.error(
                    "[NbsProductionMaterials] broad discovery empty; exact discovery aborted expected=%s governed_exceptions=%s range=%s..%s",
                    len(expected_periods),
                    len(governed_exceptions),
                    start,
                    end,
                )
                return [], warnings, diagnostics

        if _coerce_bool(self.source_cfg.get("exact_gap_discovery_enabled"), True):
            for index, period in enumerate(expected_periods, start=1):
                if search_access_blocked:
                    break
                observation_date = period["observation_date"]
                if observation_date in discovered:
                    continue
                match: Optional[Dict[str, str]] = None
                exact_max_pages = max(
                    1, int(self.source_cfg.get("exact_search_max_pages") or 3)
                )
                for page in range(1, exact_max_pages + 1):
                    try:
                        rows = self._search_page(
                            page=page,
                            sort="relevance",
                            query=self._exact_search_query(period),
                        )
                    except NbsOfficialSearchBlockedError as exc:
                        warnings.append(
                            {
                                "reason": "nbs_exact_article_search_access_blocked",
                                "observation_date": observation_date,
                                "page": page,
                                "error": str(exc),
                            }
                        )
                        search_access_blocked = True
                        exact_failure_dates.add(observation_date)
                        break
                    except Exception as exc:
                        warnings.append(
                            {
                                "reason": "nbs_exact_article_search_failed",
                                "observation_date": observation_date,
                                "page": page,
                                "error": str(exc),
                            }
                        )
                        exact_failure_dates.add(observation_date)
                        break
                    request_count += 1
                    match = next(
                        (row for row in rows if row["observation_date"] == observation_date),
                        None,
                    )
                    if match:
                        break
                if match:
                    discovered[observation_date] = match
                if index % 24 == 0:
                    logger.info(
                        "[NbsProductionMaterials] exact discovery progress checked=%s expected=%s candidates=%s range=%s..%s",
                        index,
                        len(expected_periods),
                        len(discovered),
                        start,
                        end,
                    )
        missing_periods = [
            period["observation_date"]
            for period in expected_periods
            if period["observation_date"] not in discovered
        ]
        source_failure_periods = [
            observation_date
            for observation_date in missing_periods
            if search_access_blocked or observation_date in exact_failure_dates
        ]
        unresolved_periods = [
            observation_date
            for observation_date in missing_periods
            if observation_date not in source_failure_periods
            and evaluated_at
            > release_plans[observation_date][1].grace_deadline_at
        ]
        if unresolved_periods:
            warnings.append(
                {
                    "reason": "nbs_unresolved_observation_periods",
                    "expected_periods": len(expected_periods),
                    "discovered_periods": len(discovered),
                    "missing_periods": len(unresolved_periods),
                    "missing_samples": unresolved_periods[:50],
                    "publication_eligible_end": publication_eligible_end,
                }
            )
        logger.info(
            "[NbsProductionMaterials] discovery done search_requests=%s articles=%s expected=%s governed_exceptions=%s unresolved=%s range=%s..%s publication_eligible_end=%s",
            request_count,
            len(discovered),
            len(all_expected_periods),
            len(governed_exceptions),
            len(unresolved_periods),
            start,
            end,
            publication_eligible_end,
        )
        diagnostics = {
            "enabled": True,
            "expected_periods": len(all_expected_periods),
            "search_expected_periods": len(expected_periods),
            "discovered_periods": len(discovered),
            "governed_exception_dates": len(governed_exceptions),
            "governed_exception_samples": self._exception_samples(
                governed_exceptions
            ),
            "not_due_periods": self._not_due_period_count(
                release_plans, evaluated_at
            ),
            "grace_periods": self._grace_period_count(
                release_plans, evaluated_at
            ),
            "unresolved_dates": len(unresolved_periods),
            "unresolved_samples": unresolved_periods[:50],
            "source_failure_dates": len(source_failure_periods),
            "source_failure_samples": source_failure_periods[:50],
            "publication_eligible_end": publication_eligible_end,
            "release_plans": self._release_plan_rows(
                all_expected_periods,
                release_plans,
                governed_exceptions,
            ),
        }
        return (
            sorted(discovered.values(), key=lambda row: row["observation_date"]),
            warnings,
            diagnostics,
        )

    def _parse_article(self, article: Mapping[str, str], item: CommoditySeries) -> CommodityObservation:
        response = resolve_facade_override("_request_nbs_official_page", _request_nbs_official_page)(
            str(article["source_url"]),
            headers=self.headers,
            timeout=self.timeout,
            tls_config=self.tls_config,
            proxy_attempts=int(
                self.source_cfg.get("page_proxy_rotation_attempts") or 3
            ),
            force_proxy=self._page_proxy_forced,
        )
        self._page_proxy_forced = self._page_proxy_forced or bool(
            getattr(response, "_quote_proxy_fallback_used", False)
        )
        response.raise_for_status()
        response.encoding = response.apparent_encoding or response.encoding
        if _looks_like_nbs_access_challenge(response.text):
            raise NbsOfficialAccessChallengeError(
                f"official NBS article access challenge url={article['source_url']}"
            )
        tables = __import__("pandas").read_html(io.StringIO(response.text))
        product_names = {
            re.sub(r"\s+", "", str(value))
            for value in item.metadata.get("source_product_names", [item.source_symbol])
        }
        matched: Optional[Dict[str, Any]] = None
        for table in tables:
            for raw_row in table.astype(object).where(table.notna(), None).values.tolist():
                cells = [str(value).strip() if value is not None else "" for value in raw_row]
                if len(cells) < 3:
                    continue
                normalized_name = re.sub(r"\s+", "", cells[0])
                if not any(name in normalized_name for name in product_names):
                    continue
                try:
                    value = float(str(cells[2]).replace(",", ""))
                except ValueError:
                    continue
                matched = {"product_name": cells[0], "unit": cells[1], "value": value, "row": cells}
                break
            if matched:
                break
        if matched is None:
            raise ValueError(f"NBS product row not found: {item.source_symbol}")
        if matched["unit"] not in set(item.metadata.get("source_units") or ["吨"]):
            raise ValueError(f"NBS product unit mismatch: {matched['unit']}")
        return _build_observation(
            item=item,
            source_profile=self.source_profile,
            source_cfg=self.source_cfg,
            observation_date=str(article["observation_date"]),
            value=float(matched["value"]),
            source_url=str(article["source_url"]),
            source_symbol=item.source_symbol,
            raw_payload={"article": dict(article), "row": matched["row"]},
            metadata={
                "source_label": "nbs_official_production_material_market_price",
                "source_product_name": matched["product_name"],
                "source_unit": matched["unit"],
                "observation_period_start": article["period_start"],
                "observation_period_end": article["period_end"],
                "publication_date": article.get("publication_date"),
                "first_seen_at": resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat(),
                "price_semantics": "wholesale_and_sales_market_price",
            },
        )

    def fetch(
        self,
        series: Sequence[CommoditySeries],
        *,
        start_date: Optional[str],
        end_date: Optional[str],
    ) -> CommodityProviderResult:
        start = _parse_date(start_date)
        end = _parse_date(end_date)
        if start is None or end is None or start > end:
            return CommodityProviderResult(
                blockers=[{"reason": "invalid_nbs_date_range", "start_date": start_date, "end_date": end_date}]
            )
        observations: List[CommodityObservation] = []
        warnings: List[Dict[str, Any]] = []
        blockers: List[Dict[str, Any]] = []
        articles, discovery_warnings, discovery_diagnostics = self._discover_articles(start, end)
        warnings.extend(discovery_warnings)
        article_access_blocked = False
        for index, article in enumerate(articles, start=1):
            for item in series:
                try:
                    observations.append(self._parse_article(article, item))
                except NbsOfficialAccessChallengeError as exc:
                    warnings.append(
                        {
                            "reason": "nbs_article_access_blocked",
                            "series_id": item.series_id,
                            "observation_date": article["observation_date"],
                            "source_url": article["source_url"],
                            "error": str(exc),
                        }
                    )
                    article_access_blocked = True
                    break
                except Exception as exc:
                    warnings.append(
                        {
                            "reason": "nbs_article_parse_failed",
                            "series_id": item.series_id,
                            "observation_date": article["observation_date"],
                            "source_url": article["source_url"],
                            "error": str(exc),
                        }
                    )
            if article_access_blocked:
                break
            if index % 24 == 0 or index == len(articles):
                logger.info(
                    "[NbsProductionMaterials] article progress processed=%s/%s observations=%s warnings=%s",
                    index,
                    len(articles),
                    len(observations),
                    len(warnings),
                )
        if not articles and not (
            discovery_diagnostics.get(
                "search_expected_periods",
                discovery_diagnostics.get("expected_periods"),
            )
            == 0
            and discovery_diagnostics.get("unresolved_dates") == 0
            and discovery_diagnostics.get("source_failure_dates", 0) == 0
        ):
            warnings.append(
                {
                    "reason": "no_nbs_articles_in_requested_range",
                    "start_date": start_date,
                    "end_date": end_date,
                }
            )
        return CommodityProviderResult(
            observations=observations,
            warnings=warnings,
            blockers=blockers,
            metadata={
                "provider": "NBS",
                "articles": len(articles),
                "rows": len(observations),
                "date_gap_fill": discovery_diagnostics,
                "quality_diagnostics": {"observations": _observation_quality_diagnostics(observations)},
            },
        )
