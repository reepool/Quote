"""Gap detection, skip-list persistence, HKEX guard, and SQL LEAD() scan mixin."""

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple, Union

from utils.date_utils import get_shanghai_time, normalize_date_range

from .models import DataGapInfo, coerce_date
from .reporting import generate_analysis_report

qm_logger = logging.getLogger("quote_maintenance.gap_detection")


class GapDetectionMixin:
    """Provides gap detection, skip-list governance, and reporting helpers."""

    @staticmethod
    def _merge_consecutive_dates_with_details(
        dates: List[date],
    ) -> List[Tuple[date, date, List[date]]]:
        if not dates:
            return []
        ranges: List[Tuple[date, date, List[date]]] = []
        start = end = dates[0]
        current_dates = [dates[0]]
        for current in dates[1:]:
            if (current - end).days == 1:
                end = current
                current_dates.append(current)
            else:
                ranges.append((start, end, current_dates.copy()))
                start = end = current
                current_dates = [current]
        ranges.append((start, end, current_dates))
        return ranges

    @staticmethod
    def assess_gap_severity(gap_days: int) -> str:
        """Assess gap severity bucket matching legacy ``DataManager`` thresholds."""
        if gap_days <= 1:
            return "low"
        if gap_days <= 5:
            return "medium"
        if gap_days <= 20:
            return "high"
        return "critical"

    @staticmethod
    def get_gap_recommendation(gap_days: int) -> str:
        """Return actionable operator recommendation for one gap duration."""
        if gap_days <= 1:
            return "Monitor in next update"
        if gap_days <= 5:
            return "Schedule immediate fill"
        if gap_days <= 20:
            return "Prioritize for data completion"
        return "Investigate cause - possible delisting or suspension"

    @staticmethod
    def build_gap_skip_key(instrument_id: str, gap_start: date, gap_end: date) -> str:
        """Build canonical skip-list lookup key."""
        return f"{instrument_id}|{gap_start.isoformat()}|{gap_end.isoformat()}"

    @classmethod
    def is_gap_skipped(
        cls,
        skip_set: Set[str],
        instrument_id: str,
        gap_start: date,
        gap_end: date,
    ) -> bool:
        """Check whether ``instrument_id`` + ``[gap_start, gap_end]`` is in ``skip_set``."""
        return cls.build_gap_skip_key(instrument_id, gap_start, gap_end) in skip_set

    async def load_gap_skip_set(self, min_fail_count: int = 1, ttl_days: int = 30) -> Set[str]:
        """Load recent failed gap segments from ``gap_skip_list``."""
        cutoff = (get_shanghai_time() - timedelta(days=ttl_days)).strftime("%Y-%m-%d %H:%M:%S")
        sql = """
        SELECT instrument_id, gap_start, gap_end
        FROM gap_skip_list
        WHERE fail_count >= :min_fail_count
          AND last_attempted > :cutoff
        """
        rows = await self.db_ops.execute_read_query(
            sql, {"min_fail_count": min_fail_count, "cutoff": cutoff}
        )
        return {
            self.build_gap_skip_key(
                row["instrument_id"],
                datetime.strptime(row["gap_start"], "%Y-%m-%d").date(),
                datetime.strptime(row["gap_end"], "%Y-%m-%d").date(),
            )
            for row in rows
        }

    async def record_gap_skip(
        self,
        instrument_id: str,
        gap_start: date,
        gap_end: date,
        reason: str = "no_data",
    ) -> None:
        """Persist or increment one failed gap segment in ``gap_skip_list``."""
        from sqlalchemy.future import select

        from database.models import GapSkipDB

        start_str = gap_start.isoformat()
        end_str = gap_end.isoformat()
        now = get_shanghai_time()
        try:
            async with self.db_ops.get_async_session() as session:
                stmt = select(GapSkipDB).filter(
                    GapSkipDB.instrument_id == instrument_id,
                    GapSkipDB.gap_start == start_str,
                    GapSkipDB.gap_end == end_str,
                )
                result = await session.execute(stmt)
                existing = result.scalar_one_or_none()
                if existing:
                    existing.fail_count += 1
                    existing.reason = reason
                    existing.last_attempted = now
                else:
                    session.add(
                        GapSkipDB(
                            instrument_id=instrument_id,
                            gap_start=start_str,
                            gap_end=end_str,
                            fail_count=1,
                            reason=reason,
                            last_attempted=now,
                            created_at=now,
                        )
                    )
                await session.commit()
        except Exception as exc:
            qm_logger.warning(
                "[GapRepair] Failed to record gap skip %s %s~%s: %s",
                instrument_id,
                start_str,
                end_str,
                exc,
            )

    @staticmethod
    def apply_hkex_gap_guard(
        gaps: List[DataGapInfo],
        max_segments_per_instrument: Optional[int],
        max_missing_days_per_instrument: Optional[int],
    ) -> Tuple[List[DataGapInfo], List[Dict[str, Any]], int]:
        """Guard HKEX automatic repairs against instruments with huge missing history."""
        if not gaps:
            return gaps, [], 0
        grouped: Dict[str, List[DataGapInfo]] = {}
        for gap in gaps:
            grouped.setdefault(gap.instrument_id, []).append(gap)

        filtered: List[DataGapInfo] = []
        skipped_details: List[Dict[str, Any]] = []
        skipped_count = 0
        for instrument_id, instrument_gaps in grouped.items():
            first_gap = instrument_gaps[0]
            if first_gap.exchange != "HKEX":
                filtered.extend(instrument_gaps)
                continue
            segments = len(instrument_gaps)
            missing_days = sum(gap.gap_days for gap in instrument_gaps)
            reasons = []
            if max_segments_per_instrument and segments > max_segments_per_instrument:
                reasons.append(f"segments>{max_segments_per_instrument}")
            if max_missing_days_per_instrument and missing_days > max_missing_days_per_instrument:
                reasons.append(f"missing_days>{max_missing_days_per_instrument}")
            if reasons:
                skipped_count += segments
                skipped_details.append(
                    {
                        "instrument_id": instrument_id,
                        "symbol": first_gap.symbol,
                        "exchange": first_gap.exchange,
                        "gap_segments": segments,
                        "missing_days": missing_days,
                        "reason": ",".join(reasons),
                    }
                )
                continue
            filtered.extend(instrument_gaps)
        return filtered, skipped_details, skipped_count

    @staticmethod
    def get_top_affected_stocks(
        gaps: List[DataGapInfo],
        limit: int = 10,
    ) -> List[Dict[str, Any]]:
        """Rank instruments most affected by detected gaps."""
        gaps_by_stock: Dict[str, List[DataGapInfo]] = defaultdict(list)
        for gap in gaps:
            gaps_by_stock[gap.instrument_id].append(gap)
        scores = []
        for _stock_id, stock_gaps in gaps_by_stock.items():
            total_missing_days = sum(g.gap_days for g in stock_gaps)
            critical_gaps = sum(1 for g in stock_gaps if g.severity == "critical")
            high_gaps = sum(1 for g in stock_gaps if g.severity == "high")
            score = total_missing_days + (critical_gaps * 10) + (high_gaps * 5)
            scores.append(
                {
                    "symbol": stock_gaps[0].symbol,
                    "severity_score": score,
                    "total_missing_days": total_missing_days,
                }
            )
        scores.sort(key=lambda item: item["severity_score"], reverse=True)
        return scores[:limit]

    async def generate_analysis_report(self, gaps: List[DataGapInfo]) -> Optional[str]:
        """Generate and save a post-download gap analysis JSON report."""
        return await generate_analysis_report(gaps, self.progress, self.data_config)

    async def _detect_instrument_gaps(
        self,
        instrument: Dict[str, Any],
        start_date: Optional[date],
        end_date: date,
    ) -> List[DataGapInfo]:
        gaps: List[DataGapInfo] = []
        try:
            listed_date = instrument.get("listed_date")
            if start_date is None:
                start_date = listed_date.date() if isinstance(listed_date, datetime) else listed_date
            elif listed_date:
                listed_val = listed_date.date() if isinstance(listed_date, datetime) else listed_date
                if isinstance(listed_val, date):
                    start_date = max(start_date, listed_val)
            if start_date is None:
                return []

            delisted_date = coerce_date(instrument.get("delisted_date"))
            if delisted_date and end_date > delisted_date:
                end_date = delisted_date
            if start_date > end_date:
                return []

            start_q, end_q = normalize_date_range(start_date, end_date)
            trading_days = await self.source_factory.get_trading_days(
                instrument["exchange"], start_q, end_q
            )
            existing_dates = await self.db_ops.get_existing_data_dates(
                instrument["instrument_id"], start_date, end_date
            )
            missing_dates = set(trading_days) - set(existing_dates)
            if missing_dates:
                for gap_start, gap_end, gap_missing in self._merge_consecutive_dates_with_details(
                    sorted(missing_dates)
                ):
                    gap_days = (gap_end - gap_start).days + 1
                    gaps.append(
                        DataGapInfo(
                            instrument_id=instrument["instrument_id"],
                            symbol=instrument["symbol"],
                            exchange=instrument["exchange"],
                            gap_start=gap_start,
                            gap_end=gap_end,
                            gap_days=gap_days,
                            gap_type="missing_data",
                            severity=self.assess_gap_severity(gap_days),
                            recommendation=self.get_gap_recommendation(gap_days),
                            missing_dates=gap_missing,
                            instrument_type=instrument.get("type"),
                        )
                    )
        except Exception as exc:
            qm_logger.error("Failed to detect gaps for %s: %s", instrument.get("instrument_id"), exc)
        return gaps

    async def detect_data_gaps(
        self,
        exchanges: List[str],
        start_date: Optional[date],
        end_date: date,
        *,
        instrument_types: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        repair_universe_mode: Optional[str] = None,
        override_lifecycle_filter: bool = False,
        repair_universe_limit: Optional[int] = None,
        dry_run: bool = False,
        force_current_master_refresh: bool = False,
        current_master_refresh_scopes: Optional[List[str]] = None,
        include_diagnostics: bool = False,
    ) -> Union[List[DataGapInfo], Dict[str, Any]]:
        """Detect missing daily quote gaps with lifecycle-aware repair-universe governance."""
        self._sync_collaborators()
        gaps: List[DataGapInfo] = []
        mode = self.repair_universe.normalize_repair_universe_mode(
            repair_universe_mode, dry_run=dry_run
        )
        merged_diagnostics = self.repair_universe.build_repair_universe_diagnostics(
            mode=mode,
            start_date=start_date,
            end_date=end_date,
            override_lifecycle_filter=override_lifecycle_filter or mode == "override",
        )
        governance_result: Optional[Dict[str, Any]] = None

        if force_current_master_refresh:
            refresh_types = self.repair_universe.instrument_types_for_governance_scopes(
                current_master_refresh_scopes,
                instrument_types or self.data_config.get("instrument_types", ["stock", "index"]),
            )
            governance_result = await self.repair_universe.run_repair_current_master_refresh(
                job_name="historical_repair_universe",
                exchanges=exchanges,
                instrument_types=refresh_types,
                target_date=end_date,
                scopes=current_master_refresh_scopes,
            )
            scopes = current_master_refresh_scopes or [
                child.get("scope")
                for child in (governance_result.get("children") or [])
                if isinstance(child, dict) and child.get("scope")
            ]
            merged_diagnostics["current_master_refresh"] = {
                "requested": True,
                "status": governance_result.get("status"),
                "scopes": scopes,
                "operator_requested": True,
            }

        for exchange in exchanges:
            try:
                if hasattr(self.db_ops, "get_repair_universe_instruments"):
                    instruments = await self.db_ops.get_repair_universe_instruments(
                        exchange, instrument_types=instrument_types
                    )
                else:
                    instruments = await self.db_ops.get_active_instruments(
                        exchange, instrument_types=instrument_types
                    )
                filtered, diagnostics = await self.repair_universe.filter_repair_universe(
                    instruments,
                    start_date=start_date,
                    end_date=end_date,
                    mode=mode,
                    instrument_ids=instrument_ids,
                    override_lifecycle_filter=override_lifecycle_filter,
                    limit=repair_universe_limit,
                    dry_run=dry_run,
                )
                self.repair_universe.merge_repair_universe_diagnostics(
                    merged_diagnostics, diagnostics
                )
                for instrument in filtered:
                    gaps.extend(
                        await self._detect_instrument_gaps(
                            instrument,
                            instrument.get("_repair_start_date") or start_date,
                            instrument.get("_repair_end_date") or end_date,
                        )
                    )
            except Exception as exc:
                qm_logger.error("Failed to detect gaps for %s: %s", exchange, exc)
                merged_diagnostics["errors"].append(f"{exchange}: {exc}")

        if include_diagnostics:
            return {
                "gaps": gaps,
                "repair_universe": merged_diagnostics,
                "instrument_master_governance": governance_result,
            }
        return gaps


    async def scan_chunked_gaps(
        self,
        *,
        min_gap_days: int = 15,
        exchange: Optional[str] = None,
        exchanges: Optional[List[str]] = None,
        instrument_types: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """SQL ``LEAD()`` window-function scan for large missing-date spans."""
        filters = ["i.is_active = 1"]
        params: Dict[str, Any] = {"min_gap_days": int(min_gap_days)}
        resolved_exchanges = (
            [str(e).strip().upper() for e in exchanges if str(e).strip()]
            if exchanges
            else ([str(exchange).strip().upper()] if exchange else [])
        )
        if resolved_exchanges:
            placeholders = ", ".join(f":ex_{idx}" for idx in range(len(resolved_exchanges)))
            filters.append(f"i.exchange IN ({placeholders})")
            for idx, ex in enumerate(resolved_exchanges):
                params[f"ex_{idx}"] = ex
        if instrument_types:
            types = [str(t).strip() for t in instrument_types if str(t).strip()]
            if types:
                placeholders = ", ".join(f":t_{idx}" for idx in range(len(types)))
                filters.append(f"i.type IN ({placeholders})")
                for idx, t in enumerate(types):
                    params[f"t_{idx}"] = t
        if instrument_ids:
            ids = [str(i).strip() for i in instrument_ids if str(i).strip()]
            if ids:
                placeholders = ", ".join(f":id_{idx}" for idx in range(len(ids)))
                filters.append(f"i.instrument_id IN ({placeholders})")
                for idx, inst_id in enumerate(ids):
                    params[f"id_{idx}"] = inst_id

        where_clause = " AND ".join(filters)
        limit_clause = f"LIMIT {int(limit)}" if limit and int(limit) > 0 else ""
        sql = f"""
        SELECT
            ga.instrument_id,
            i.symbol,
            i.source_symbol,
            i.name,
            i.exchange,
            i.type,
            ga.cur_time AS gap_after_date,
            ga.next_time AS gap_before_date,
            ga.day_diff AS gap_days
        FROM (
            SELECT
                dq.instrument_id,
                dq.time AS cur_time,
                LEAD(dq.time) OVER (PARTITION BY dq.instrument_id ORDER BY dq.time) AS next_time,
                CAST(
                    julianday(LEAD(dq.time) OVER (PARTITION BY dq.instrument_id ORDER BY dq.time))
                    - julianday(dq.time)
                AS INT) AS day_diff
            FROM daily_quotes dq
            JOIN instruments i ON dq.instrument_id = i.instrument_id
            WHERE {where_clause}
        ) ga
        JOIN instruments i ON ga.instrument_id = i.instrument_id
        WHERE ga.day_diff > :min_gap_days
        ORDER BY ga.day_diff DESC, ga.instrument_id
        {limit_clause}
        """
        return await self.db_ops.execute_read_query(sql, params)


__all__ = ["GapDetectionMixin"]
