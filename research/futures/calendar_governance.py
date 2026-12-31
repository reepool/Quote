"""Futures calendar query and trading-day governance services."""

from __future__ import annotations

import hashlib

from dataclasses import asdict
from datetime import (
    date,
    datetime,
    timedelta,
)
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
)

from research.futures.constants import (
    FUTURES_CALENDAR_QUALITY_RANK,
    FUTURES_TRADING_DAY_GOVERNANCE_VERSION,
)
from research.futures.models import (
    FuturesCalendarNotice,
    FuturesInstrumentCalendarOverride,
    FuturesManualCalendarReview,
    FuturesTargetDateExpansion,
    FuturesTradingCalendarDay,
)
from research.futures.policies import (
    _date_key,
    _futures_publication_context,
    _hash_payload,
    _load_futures_publication_policy,
    _quality_at_least,
)
from research.futures.registry import _configured_futures_exchanges
from research.futures.repository import FuturesStorageManager
from utils.date_utils import get_shanghai_time


class FuturesCalendarService:
    """Maintain exchange-level futures trading calendars in local storage."""

    def __init__(self, storage: FuturesStorageManager, module_cfg: Optional[Dict[str, Any]] = None):
        self.storage = storage
        self.module_cfg = module_cfg or {}
        master_cfg = self.module_cfg.get("master_data", {})
        calendar_cfg = master_cfg.get("calendar", {}) if isinstance(master_cfg, dict) else {}
        self.default_timezone = str(calendar_cfg.get("default_timezone") or master_cfg.get("default_timezone") or "Asia/Shanghai")
        self.source_profile = str(calendar_cfg.get("source_profile") or "estimated_weekday_calendar")
        self.quality_flag = str(calendar_cfg.get("quality_flag") or "estimated")
        self.lookback_days = int(calendar_cfg.get("seed_lookback_days") or 370)
        self.lookahead_days = int(calendar_cfg.get("seed_lookahead_days") or 30)

    def seed_default_calendar(
        self,
        *,
        exchanges: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        exchange_list = [str(item).upper() for item in (exchanges or self._configured_exchanges()) if item]
        if not exchange_list:
            return {"status": "empty", "calendar_rows": 0, "exchanges": []}
        today = get_shanghai_time().date()
        start = date.fromisoformat(_date_key(start_date)) if start_date else today - timedelta(days=self.lookback_days)
        end = date.fromisoformat(_date_key(end_date)) if end_date else today + timedelta(days=self.lookahead_days)
        existing_by_key: Dict[tuple[str, str], Dict[str, Any]] = {}
        for row in self.storage.list_calendar_days(
            start_date=start.isoformat(),
            end_date=end.isoformat(),
        ):
            key = (str(row.get("exchange") or "").upper(), str(row.get("trade_date") or ""))
            existing_by_key[key] = row
        days: List[FuturesTradingCalendarDay] = []
        current = start
        while current <= end:
            is_weekday = current.weekday() < 5
            for exchange in exchange_list:
                existing = existing_by_key.get((exchange, current.isoformat()))
                if existing and str(existing.get("quality_flag") or "") != self.quality_flag:
                    continue
                days.append(
                    FuturesTradingCalendarDay(
                        exchange=exchange,
                        trade_date=current.isoformat(),
                        is_trading_day=is_weekday,
                        timezone=self.default_timezone,
                        session_type="day_and_night" if is_weekday else "closed",
                        source_profile=self.source_profile,
                        quality_flag=self.quality_flag,
                        metadata={"calendar_rule": "weekday_seed", "generated": True},
                    )
                )
            current += timedelta(days=1)
        written = self.storage.upsert_trading_calendar(days)
        return {"status": "success", "calendar_rows": written, "exchanges": sorted(set(exchange_list))}

    def _configured_exchanges(self) -> List[str]:
        return _configured_futures_exchanges(self.module_cfg)


class FuturesTradingDayGovernanceService:
    """Govern futures exchange calendars before futures provider requests."""

    def __init__(
        self,
        storage: FuturesStorageManager,
        module_cfg: Optional[Dict[str, Any]] = None,
        *,
        now_provider: Callable[[], datetime] = get_shanghai_time,
    ):
        self.storage = storage
        self.module_cfg = module_cfg or {}
        self.now_provider = now_provider
        self.governance_cfg = self.module_cfg.get("trading_day_governance") or {}
        self.repair_lookback_days, self.publication_policy = _load_futures_publication_policy(
            self.module_cfg
        )
        master_cfg = self.module_cfg.get("master_data", {})
        calendar_cfg = master_cfg.get("calendar", {}) if isinstance(master_cfg, dict) else {}
        self.default_timezone = str(
            self.governance_cfg.get("default_timezone")
            or calendar_cfg.get("default_timezone")
            or master_cfg.get("default_timezone")
            or "Asia/Shanghai"
        )
        self.enabled_exchanges = _configured_futures_exchanges(self.module_cfg)
        gates = self.governance_cfg.get("quality_gates") or {}
        self.min_quality_by_mode = {
            "dry_run": str(gates.get("dry_run_min_quality") or "estimated"),
            "production": str(gates.get("production_min_quality") or "backfilled_verified"),
            "backfill": str(
                gates.get("backfill_min_quality")
                or gates.get("production_min_quality")
                or "backfilled_verified"
            ),
        }
        self.allow_manual_override = bool(gates.get("allow_manual_override", True))

    def bootstrap_estimated_calendar(
        self,
        *,
        exchanges: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        return FuturesCalendarService(self.storage, self.module_cfg).seed_default_calendar(
            exchanges=exchanges,
            start_date=start_date,
            end_date=end_date,
        )


    def upsert_official_notice(
        self,
        notice: FuturesCalendarNotice,
        *,
        derived_days: Optional[Sequence[FuturesTradingCalendarDay]] = None,
    ) -> Dict[str, Any]:
        notice_written = self.storage.upsert_calendar_notices([notice])
        days_written = self.storage.upsert_trading_calendar(list(derived_days or []))
        review_written = 0
        if notice.parse_status in {"review_required", "conflict"}:
            review = self.create_review_required(
                exchange=notice.exchange,
                evidence_ref=notice.notice_id,
                reason=f"calendar notice parse_status={notice.parse_status}",
                scope_type="exchange",
                metadata={"notice_title": notice.title, "notice_url": notice.url},
            )
            review_written = 1 if review else 0
        return {
            "status": "success",
            "notice_written": notice_written,
            "calendar_rows_written": days_written,
            "review_required_written": review_written,
        }

    def apply_holiday_notice_text(
        self,
        *,
        exchange: str,
        url: str,
        text: str,
        dry_run: bool = False,
        donor_exchange: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Persist one exchange holiday notice and its non-conflicting calendar rows."""
        from research.providers.official_futures_calendar import parse_holiday_notice_text

        exchange_key = str(exchange or "").upper()
        parsed = parse_holiday_notice_text(text)
        payload_hash = hashlib.sha256(str(text or "").encode("utf-8")).hexdigest()
        notice_id = f"{exchange_key}:holiday_notice:{payload_hash[:20]}"
        relevant_dates = [
            *parsed["closed_dates"],
            *parsed["open_dates"],
            *parsed["night_session_suspensions"],
        ]
        existing_rows = {}
        if relevant_dates:
            existing_rows = {
                str(item.get("trade_date")): item
                for item in self.storage.list_calendar_days(
                    exchange=exchange_key,
                    start_date=min(relevant_dates),
                    end_date=max(relevant_dates),
                )
            }
        review_dates: List[str] = []
        closed_days: List[FuturesTradingCalendarDay] = []
        open_days: List[FuturesTradingCalendarDay] = []
        for trade_date in parsed["closed_dates"]:
            existing = existing_rows.get(trade_date) or {}
            if existing and bool(existing.get("is_trading_day")):
                review_dates.append(trade_date)
                continue
            closed_days.append(
                self._holiday_calendar_day(
                    exchange_key,
                    trade_date,
                    is_trading_day=False,
                    notice_id=notice_id,
                    url=url,
                    metadata={
                        "night_session_suspended": trade_date in parsed["night_session_suspensions"],
                        **({"adopted_from_exchange": donor_exchange} if donor_exchange else {}),
                    },
                )
            )
        for trade_date in parsed["open_dates"]:
            existing = existing_rows.get(trade_date) or {}
            rule = str((existing.get("metadata") or {}).get("classification_rule") or "")
            if existing and not bool(existing.get("is_trading_day")) and rule not in {
                "",
                "deterministic_weekend",
                "official_holiday_notice",
            }:
                review_dates.append(trade_date)
                continue
            open_days.append(
                self._holiday_calendar_day(
                    exchange_key,
                    trade_date,
                    is_trading_day=True,
                    notice_id=notice_id,
                    url=url,
                    metadata={"notice_opened_weekend": True},
                )
            )
        night_only = [
            item for item in parsed["night_session_suspensions"] if item not in parsed["closed_dates"]
        ]
        parse_status = "parsed" if parsed["confident"] else "review_required"
        notice = FuturesCalendarNotice(
            notice_id=notice_id,
            exchange=exchange_key,
            source_profile="exchange_official_holiday_notice",
            notice_type="holiday_notice",
            title=f"{exchange_key} {parsed.get('notice_year') or ''} holiday notice".strip(),
            url=url,
            raw_content_hash=payload_hash,
            raw_payload={"text": text},
            parse_status=parse_status,
            confidence=0.8 if parsed["confident"] else 0.0,
            derived_changes=[
                {"trade_date": item.trade_date, "is_trading_day": item.is_trading_day}
                for item in [*closed_days, *open_days]
            ],
            metadata={
                "notice_year": parsed.get("notice_year"),
                "night_session_suspensions": night_only,
                "review_dates": review_dates,
                **({"adopted_from_exchange": donor_exchange} if donor_exchange else {}),
            },
        )
        if dry_run:
            return {
                "status": parse_status,
                "exchange": exchange_key,
                "notice_id": notice_id,
                "closed_dates": [item.trade_date for item in closed_days],
                "open_dates": [item.trade_date for item in open_days],
                "night_session_suspensions": night_only,
                "review_dates": review_dates,
                "adopted_from_exchange": donor_exchange,
                "calendar_days": [*closed_days, *open_days],
            }
        self.upsert_official_notice(notice, derived_days=[*closed_days, *open_days])
        for trade_date in review_dates:
            self.create_review_required(
                exchange=exchange_key,
                evidence_ref=notice_id,
                reason="holiday notice disagrees with verified calendar row",
                scope_type="exchange",
                scope_id=exchange_key,
                trade_dates=[trade_date],
                metadata={"notice_url": url},
            )
        for trade_date in night_only:
            existing = existing_rows.get(trade_date) or {}
            if not existing or not bool(existing.get("is_trading_day")):
                continue
            metadata = dict(existing.get("metadata") or {})
            metadata["night_session_suspended"] = True
            metadata["night_session_notice_id"] = notice_id
            from research.futures.calendar_backfill import (
                FuturesOfficialCalendarBackfillService,
            )

            self.storage.upsert_trading_calendar([
                FuturesOfficialCalendarBackfillService._calendar_day_from_existing(
                    {**existing, "metadata": metadata}
                )
            ])
        return {
            "status": parse_status,
            "exchange": exchange_key,
            "notice_id": notice_id,
            "closed_dates": [item.trade_date for item in closed_days],
            "open_dates": [item.trade_date for item in open_days],
            "night_session_suspensions": night_only,
            "review_dates": review_dates,
            "adopted_from_exchange": donor_exchange,
            "calendar_days": [*closed_days, *open_days],
        }

    @staticmethod
    def _holiday_calendar_day(
        exchange: str,
        trade_date: str,
        *,
        is_trading_day: bool,
        notice_id: str,
        url: str,
        metadata: Dict[str, Any],
    ) -> FuturesTradingCalendarDay:
        return FuturesTradingCalendarDay(
            exchange=exchange,
            trade_date=trade_date,
            is_trading_day=is_trading_day,
            timezone="Asia/Shanghai",
            session_type="day_and_night" if is_trading_day else "closed",
            source_profile="exchange_official_holiday_notice",
            quality_flag="backfilled_verified",
            evidence_url=url,
            notice_id=notice_id,
            metadata={
                "classification_status": "trading" if is_trading_day else "closed",
                "classification_rule": "official_holiday_notice",
                "verified_by": "official_holiday_notice",
                **metadata,
            },
        )

    def create_review_required(
        self,
        *,
        exchange: str,
        evidence_ref: str,
        reason: str,
        scope_type: str = "exchange",
        scope_id: str = "",
        instrument_id: str = "",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        trade_dates: Optional[Sequence[str]] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> FuturesManualCalendarReview:
        review_payload = {
            "exchange": str(exchange).upper(),
            "evidence_ref": evidence_ref,
            "reason": reason,
            "scope_type": scope_type,
            "scope_id": scope_id,
            "instrument_id": instrument_id,
            "start_date": start_date,
            "end_date": end_date,
            "trade_dates": list(trade_dates or []),
        }
        review_id = f"calendar_review:{_hash_payload(review_payload)[:20]}"
        review = FuturesManualCalendarReview(
            review_id=review_id,
            status="review_required",
            decision="pending",
            reviewer="",
            reason=reason,
            evidence_ref=evidence_ref,
            scope_type=scope_type,
            scope_id=scope_id,
            exchange=str(exchange).upper(),
            instrument_id=instrument_id,
            start_date=start_date,
            end_date=end_date,
            trade_dates=list(trade_dates or []),
            metadata=metadata or {},
        )
        self.storage.upsert_manual_calendar_reviews([review])
        return review

    def apply_manual_review_decision(
        self,
        review: FuturesManualCalendarReview,
        *,
        calendar_days: Optional[Sequence[FuturesTradingCalendarDay]] = None,
        overrides: Optional[Sequence[FuturesInstrumentCalendarOverride]] = None,
    ) -> Dict[str, Any]:
        self.storage.upsert_manual_calendar_reviews([review])
        days_written = self.storage.upsert_trading_calendar(list(calendar_days or []))
        overrides_written = self.storage.upsert_instrument_calendar_overrides(list(overrides or []))
        return {
            "status": "success",
            "review_id": review.review_id,
            "calendar_rows_written": days_written,
            "overrides_written": overrides_written,
        }

    def resolve_instrument_session(self, instrument_id: str) -> Dict[str, Any]:
        instrument = self.storage.get_instrument(instrument_id)
        if not instrument:
            return {"status": "not_found", "instrument_id": instrument_id}
        session = self.storage.get_instrument_session(instrument_id)
        overrides = self.storage.list_instrument_calendar_overrides(instrument_id=instrument_id)
        return {
            "status": "success",
            "instrument": instrument,
            "session": session or self._default_session_for_instrument(instrument),
            "overrides": overrides,
        }

    def expand_target_dates(
        self,
        *,
        exchanges: Optional[Sequence[str]] = None,
        instrument_ids: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        purpose: str = "sync",
        dry_run: bool = False,
        persist: bool = True,
    ) -> Dict[str, Any]:
        exchange_list = self._resolve_exchanges(exchanges=exchanges, instrument_ids=instrument_ids)
        if not exchange_list:
            return {
                "status": "empty",
                "target_dates_by_exchange": {},
                "expansions": [],
                "blockers": ["no_target_exchanges"],
                "warnings": [],
            }
        run_at = self.now_provider()
        requested_start = _date_key(start_date) if start_date else None
        requested_end = _date_key(end_date) if end_date else None
        explicit_range = bool(requested_start or requested_end)
        if explicit_range:
            range_start = requested_start or requested_end
            range_end = requested_end or requested_start
        else:
            contexts = [
                _futures_publication_context(exchange, self.publication_policy, run_at)
                for exchange in exchange_list
            ]
            as_of_dates = [date.fromisoformat(item["publication_as_of_date"]) for item in contexts]
            range_start = min(
                item - timedelta(days=self.repair_lookback_days - 1) for item in as_of_dates
            ).isoformat()
            range_end = max(as_of_dates).isoformat()
        if range_start > range_end:
            raise ValueError("start_date must be earlier than or equal to end_date")
        all_blockers: List[str] = []
        all_warnings: List[str] = []
        expansions: List[Dict[str, Any]] = []
        target_dates_by_exchange: Dict[str, List[str]] = {}
        skipped_dates_by_exchange: Dict[str, List[str]] = {}
        exchange_diagnostics: Dict[str, Dict[str, Any]] = {}
        for exchange in exchange_list:
            publication = _futures_publication_context(
                exchange,
                self.publication_policy,
                run_at,
            )
            if explicit_range:
                exchange_start = range_start
                exchange_end = range_end
                expected_as_of = exchange_end
            else:
                expected_as_of = publication["publication_as_of_date"]
                exchange_end = expected_as_of
                exchange_start = (
                    date.fromisoformat(exchange_end)
                    - timedelta(days=self.repair_lookback_days - 1)
                ).isoformat()
            latest = self.storage.get_latest_expected_trade_date(
                exchange,
                as_of_date=expected_as_of,
            )
            expected_latest = str(latest.get("trade_date")) if latest else None
            expansion = self._expand_exchange_dates(
                exchange,
                start_date=exchange_start,
                end_date=exchange_end,
                purpose=purpose,
                dry_run=dry_run,
            )
            coverage = self.storage.get_exchange_price_coverage(
                exchange,
                start_date=exchange_start,
                end_date=exchange_end,
                publication_timezone=publication["timezone"],
                publication_cutoff=publication["publication_cutoff"],
            )
            covered_dates = set(coverage.get("covered_dates") or [])
            uncovered_dates = [
                item for item in expansion.target_dates if item not in covered_dates
            ]
            repaired_dates = list(expansion.metadata.get("repaired_dates") or [])
            expansion = FuturesTargetDateExpansion(
                **{
                    **asdict(expansion),
                    "metadata": {
                        **expansion.metadata,
                        "requested_start_date": range_start,
                        "requested_end_date": range_end,
                        "explicit_range": explicit_range,
                        "repair_lookback_days": self.repair_lookback_days,
                        **publication,
                        "expected_latest_trading_date": expected_latest,
                        "actual_latest_price_date": coverage.get("actual_latest_price_date"),
                        "recent_uncovered_dates": uncovered_dates,
                    },
                }
            )
            if persist:
                self.storage.save_target_date_expansion(expansion)
            target_dates_by_exchange[exchange] = list(expansion.target_dates)
            skipped_dates_by_exchange[exchange] = list(expansion.skipped_dates)
            all_blockers.extend(expansion.blockers)
            all_warnings.extend(expansion.warnings)
            expansion_payload = asdict(expansion)
            expansion_payload.update(
                {
                    "requested_start_date": range_start,
                    "requested_end_date": range_end,
                    "publication_cutoff": publication["publication_cutoff"],
                    "publication_timezone": publication["timezone"],
                    "publication_as_of_date": publication["publication_as_of_date"],
                    "expected_latest_trading_date": expected_latest,
                    "actual_latest_price_date": coverage.get("actual_latest_price_date"),
                    "recent_uncovered_dates": uncovered_dates,
                    "repaired_dates": repaired_dates,
                }
            )
            expansions.append(expansion_payload)
            exchange_diagnostics[exchange] = {
                "exchange": exchange,
                "requested_start_date": range_start,
                "requested_end_date": range_end,
                "target_start_date": exchange_start,
                "target_end_date": exchange_end,
                "publication_cutoff": publication["publication_cutoff"],
                "publication_timezone": publication["timezone"],
                "publication_as_of_date": publication["publication_as_of_date"],
                "expected_latest_trading_date": expected_latest,
                "actual_latest_price_date": coverage.get("actual_latest_price_date"),
                "governed_target_dates": list(expansion.target_dates),
                "recent_uncovered_dates": uncovered_dates,
                "repaired_dates": repaired_dates,
                "blockers": list(expansion.blockers),
                "warnings": list(expansion.warnings),
            }
        status = "blocked" if all_blockers else ("warning" if all_warnings else "success")
        return {
            "status": status,
            "purpose": purpose,
            "start_date": range_start,
            "end_date": range_end,
            "exchanges": exchange_list,
            "target_dates_by_exchange": target_dates_by_exchange,
            "skipped_dates_by_exchange": skipped_dates_by_exchange,
            "target_date_count": sum(len(items) for items in target_dates_by_exchange.values()),
            "skipped_date_count": sum(len(items) for items in skipped_dates_by_exchange.values()),
            "repair_lookback_days": self.repair_lookback_days,
            "exchange_diagnostics": exchange_diagnostics,
            "blockers": sorted(set(all_blockers)),
            "warnings": sorted(set(all_warnings)),
            "expansions": expansions,
        }

    def validate_quality_gate(
        self,
        expansion_result: Dict[str, Any],
        *,
        dry_run: bool = False,
        purpose: str = "sync",
        minimum_quality_floor: Optional[str] = None,
    ) -> Dict[str, Any]:
        threshold = self._min_quality_for(purpose=purpose, dry_run=dry_run)
        if minimum_quality_floor and not _quality_at_least(threshold, minimum_quality_floor):
            threshold = minimum_quality_floor
        blockers = list(expansion_result.get("blockers") or [])
        warnings = list(expansion_result.get("warnings") or [])
        for expansion in expansion_result.get("expansions") or []:
            summary = expansion.get("quality_summary") or {}
            lowest = str(summary.get("lowest_quality") or "missing")
            if not _quality_at_least(lowest, threshold):
                issue = (
                    f"calendar_quality_below_threshold:"
                    f"{expansion.get('exchange')}:{lowest}<required:{threshold}"
                )
                if dry_run:
                    warnings.append(issue)
                else:
                    blockers.append(issue)
        return {
            **expansion_result,
            "status": "blocked" if blockers else ("warning" if warnings else "success"),
            "minimum_quality": threshold,
            "production_write_eligible": not blockers,
            "blockers": sorted(set(blockers)),
            "warnings": sorted(set(warnings)),
        }

    def readiness(
        self,
        *,
        exchanges: Optional[Sequence[str]] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        exchange_list = self._resolve_exchanges(exchanges=exchanges, instrument_ids=None)
        rows = self.storage.list_calendar_days(
            start_date=start_date,
            end_date=end_date,
        )
        by_exchange: Dict[str, Dict[str, Any]] = {
            exchange: {
                "exchange": exchange,
                "calendar_rows": 0,
                "trading_days": 0,
                "latest_governed_date": None,
                "latest_official_date": None,
                "quality_distribution": {},
                "unresolved_conflicts": 0,
                "review_required_count": 0,
                "production_write_eligible": True,
                "blockers": [],
                "warnings": [],
            }
            for exchange in exchange_list
        }
        for row in rows:
            exchange = str(row.get("exchange") or "").upper()
            if exchange not in by_exchange:
                continue
            item = by_exchange[exchange]
            item["calendar_rows"] += 1
            if row.get("is_trading_day"):
                item["trading_days"] += 1
            trade_date = row.get("trade_date")
            if trade_date and (not item["latest_governed_date"] or trade_date > item["latest_governed_date"]):
                item["latest_governed_date"] = trade_date
            quality = str(row.get("quality_flag") or "missing")
            item["quality_distribution"][quality] = item["quality_distribution"].get(quality, 0) + 1
            if quality in {"official", "official_parsed"} and trade_date:
                if not item["latest_official_date"] or trade_date > item["latest_official_date"]:
                    item["latest_official_date"] = trade_date
            if quality == "conflict":
                item["unresolved_conflicts"] += 1
        reviews = self.storage.list_manual_calendar_reviews(status="review_required")
        for review in reviews:
            exchange = str(review.get("exchange") or "").upper()
            if exchange in by_exchange:
                by_exchange[exchange]["review_required_count"] += 1
        threshold = self._min_quality_for(purpose="sync", dry_run=False)
        for exchange, item in by_exchange.items():
            if item["calendar_rows"] == 0:
                item["blockers"].append(f"missing_calendar:{exchange}")
            if item["unresolved_conflicts"]:
                item["blockers"].append(f"calendar_conflict:{exchange}")
            if item["review_required_count"]:
                item["warnings"].append(f"calendar_review_required:{exchange}")
            qualities = item["quality_distribution"]
            if qualities:
                lowest = min(qualities, key=lambda quality: FUTURES_CALENDAR_QUALITY_RANK.get(quality, 0))
                item["lowest_quality"] = lowest
                if not _quality_at_least(lowest, threshold):
                    item["production_write_eligible"] = False
                    item["warnings"].append(f"calendar_quality_below_production_threshold:{lowest}<required:{threshold}")
            else:
                item["lowest_quality"] = "missing"
                item["production_write_eligible"] = False
            if item["blockers"]:
                item["production_write_eligible"] = False
        blockers = [
            blocker
            for item in by_exchange.values()
            for blocker in item["blockers"]
        ]
        warnings = [
            warning
            for item in by_exchange.values()
            for warning in item["warnings"]
        ]
        return {
            "domain": "futures_trading_day_governance",
            "status": "blocked" if blockers else ("warning" if warnings else "success"),
            "exchanges": list(by_exchange.values()),
            "blockers": sorted(set(blockers)),
            "warnings": sorted(set(warnings)),
            "minimum_production_quality": threshold,
        }

    def _expand_exchange_dates(
        self,
        exchange: str,
        *,
        start_date: str,
        end_date: str,
        purpose: str,
        dry_run: bool,
    ) -> FuturesTargetDateExpansion:
        exchange = exchange.upper()
        rows = self.storage.list_calendar_days(exchange=exchange, start_date=start_date, end_date=end_date)
        row_map = {row["trade_date"]: row for row in rows}
        target_dates: List[str] = []
        skipped_dates: List[str] = []
        warnings: List[str] = []
        blockers: List[str] = []
        qualities: Dict[str, int] = {}
        repaired_dates: List[str] = []
        current = date.fromisoformat(start_date)
        end = date.fromisoformat(end_date)
        while current <= end:
            key = current.isoformat()
            row = row_map.get(key)
            if not row:
                if current.weekday() >= 5:
                    skipped_dates.append(key)
                    qualities["backfilled_verified"] = (
                        qualities.get("backfilled_verified", 0) + 1
                    )
                    current += timedelta(days=1)
                    continue
                blockers.append(f"missing_calendar:{exchange}:{key}")
                current += timedelta(days=1)
                continue
            quality = str(row.get("quality_flag") or "missing")
            row_metadata = row.get("metadata") or {}
            if row_metadata.get("calendar_repair"):
                repaired_dates.append(key)
            qualities[quality] = qualities.get(quality, 0) + 1
            if quality == "conflict":
                blockers.append(f"calendar_conflict:{exchange}:{key}")
            if quality == "estimated":
                warnings.append(f"estimated_calendar:{exchange}:{key}")
            if row.get("is_trading_day"):
                target_dates.append(key)
            else:
                skipped_dates.append(key)
            current += timedelta(days=1)
        lowest_quality = (
            min(qualities, key=lambda item: FUTURES_CALENDAR_QUALITY_RANK.get(item, 0))
            if qualities
            else "missing"
        )
        quality_summary = {
            "quality_distribution": qualities,
            "lowest_quality": lowest_quality,
            "estimated_calendar_used": bool(qualities.get("estimated") or qualities.get("estimated_unverified")),
        }
        expansion_id = _hash_payload(
            {
                "purpose": purpose,
                "exchange": exchange,
                "start_date": start_date,
                "end_date": end_date,
                "targets": target_dates,
                "skips": skipped_dates,
                "dry_run": dry_run,
            }
        )[:24]
        return FuturesTargetDateExpansion(
            expansion_id=expansion_id,
            purpose=purpose,
            exchange=exchange,
            start_date=start_date,
            end_date=end_date,
            target_dates=target_dates,
            skipped_dates=skipped_dates,
            quality_summary=quality_summary,
            blockers=blockers,
            warnings=warnings,
            metadata={
                "dry_run": dry_run,
                "parser_version": FUTURES_TRADING_DAY_GOVERNANCE_VERSION,
                "repaired_dates": repaired_dates,
            },
        )

    def _resolve_exchanges(
        self,
        *,
        exchanges: Optional[Sequence[str]],
        instrument_ids: Optional[Sequence[str]],
    ) -> List[str]:
        result = {str(item).upper() for item in (exchanges or []) if item}
        for instrument_id in instrument_ids or []:
            instrument = self.storage.get_instrument(instrument_id)
            if instrument and instrument.get("exchange"):
                result.add(str(instrument["exchange"]).upper())
        if not result:
            result = set(self.enabled_exchanges)
        return sorted(result)

    def _default_session_for_instrument(self, instrument: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "instrument_id": instrument["instrument_id"],
            "exchange": instrument.get("exchange"),
            "timezone": self.default_timezone,
            "has_night_session": True,
            "session_rules": {
                "day_session": ["09:00-10:15", "10:30-11:30", "13:30-15:00"],
                "night_session": "exchange_or_product_specific",
                "trade_date_attribution": "night_session_belongs_to_next_trade_date",
            },
            "source_profile": "configured_default",
            "quality_flag": "estimated",
            "active": True,
            "metadata": {"fallback": True},
        }

    def _min_quality_for(self, *, purpose: str, dry_run: bool) -> str:
        if dry_run:
            return self.min_quality_by_mode["dry_run"]
        purpose_key = "backfill" if "backfill" in str(purpose or "") else "production"
        return self.min_quality_by_mode.get(purpose_key) or self.min_quality_by_mode["production"]
