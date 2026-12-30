"""Support helpers for broker risk-control report backfill workflows.

Covers window/report-period construction, broker instrument selection,
announcement scanning, shared asset projection, existing archive loading,
and standalone supplement gap filtering.
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from research.announcements import (
    AnnouncementAcquisitionService,
    AnnouncementAttachment,
    AnnouncementQuery,
    AnnouncementRecord,
    AnnouncementScope,
    build_announcement_key,
)
from research.broker_risk_control import (
    BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
    is_broker_risk_control_instrument,
    is_broker_risk_control_title,
    is_formal_broker_annual_or_semiannual_report_title,
)
from research.listed_broker_dealer_scope import (
    enrich_instrument_with_broker_scope,
    resolve_listed_broker_dealer_scope,
)


LOGGER = logging.getLogger(__name__)
REPO_ROOT = Path(__file__).resolve().parent.parent


def _announcement_id(record: AnnouncementRecord) -> str:
    return str(record.source_announcement_id or "")


def _announcement_time(record: AnnouncementRecord) -> Optional[str]:
    return record.published_at


def _announcement_url(record: AnnouncementRecord) -> Optional[str]:
    if not record.attachments:
        return None
    attachment = record.attachments[0]
    return attachment.resolved_url or attachment.source_url


def build_default_announcement_window(
    *,
    as_of_date: Optional[str] = None,
    quarters: int = 12,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> Dict[str, str]:
    """Build an inclusive announcement-date window for the last N quarters."""
    resolved_end = (
        _parse_date(end_date or as_of_date)
        if (end_date or as_of_date)
        else date.today()
    )
    if start_date:
        resolved_start = _parse_date(start_date)
    else:
        quarter_index = resolved_end.year * 4 + ((resolved_end.month - 1) // 3)
        start_index = quarter_index - max(1, int(quarters)) + 1
        start_year = start_index // 4
        start_quarter = start_index % 4
        resolved_start = date(start_year, start_quarter * 3 + 1, 1)
    return {
        "start_date": resolved_start.isoformat(),
        "end_date": resolved_end.isoformat(),
    }


def build_candidate_report_periods(
    *,
    as_of_date: Optional[str] = None,
    quarters: int = 12,
    report_period_types: Optional[Sequence[str]] = None,
) -> List[str]:
    """Build the latest completed quarter-end report periods."""
    as_of = _parse_date(as_of_date) if as_of_date else date.today()
    current_quarter = (as_of.month - 1) // 3 + 1
    completed_quarter = current_quarter - 1
    year = as_of.year
    if completed_quarter == 0:
        completed_quarter = 4
        year -= 1
    periods: List[str] = []
    cursor_year = year
    cursor_quarter = completed_quarter
    for _ in range(max(1, int(quarters))):
        periods.append(_quarter_end_period(cursor_year, cursor_quarter))
        cursor_quarter -= 1
        if cursor_quarter == 0:
            cursor_quarter = 4
            cursor_year -= 1
    allowed = {
        str(item).strip().lower()
        for item in (report_period_types or [])
        if str(item).strip()
    }
    if allowed:
        suffix_by_type = {
            "q1": "03-31",
            "quarterly": "",
            "semiannual": "06-30",
            "halfyear": "06-30",
            "annual": "12-31",
            "fy": "12-31",
            "q3": "09-30",
        }
        selected_suffixes = {
            suffix
            for key, suffix in suffix_by_type.items()
            if key in allowed and suffix
        }
        include_all_quarters = "quarterly" in allowed or "all" in allowed
        if not include_all_quarters:
            periods = [period for period in periods if period[-5:] in selected_suffixes]
    return sorted(periods)


def select_broker_instruments(
    db_ops: Any,
    *,
    exchanges: Sequence[str],
    limit: int,
    instrument_ids: Optional[Sequence[str]] = None,
    storage: Optional[Any] = None,
    candidate_symbols: Optional[Sequence[str]] = None,
    require_confirmed_scope: bool = True,
) -> List[Dict[str, Any]]:
    """Select broker instruments from local master data."""
    requested = {
        str(item).strip() for item in (instrument_ids or []) if str(item).strip()
    }
    symbol_scope = {
        str(item).strip() for item in (candidate_symbols or []) if str(item).strip()
    }
    selected: List[Dict[str, Any]] = []
    seen = set()
    for exchange in exchanges:
        rows = db_ops.get_research_target_instruments_by_exchange_sync(exchange)
        for row in rows:
            instrument_id = str(row.get("instrument_id") or "")
            if not instrument_id or instrument_id in seen:
                continue
            if requested and instrument_id not in requested:
                continue
            if symbol_scope and str(row.get("symbol") or "") not in symbol_scope:
                continue
            if not requested and not is_broker_risk_control_instrument(row):
                continue
            enriched = enrich_instrument_with_broker_scope(row)
            if require_confirmed_scope and not _broker_scope_eligible(enriched):
                continue
            selected.append(enriched)
            seen.add(instrument_id)
            if limit and len(selected) >= limit:
                return selected
    if storage is not None:
        for row in _select_broker_instruments_from_industry_memberships(
            storage,
            exchanges=exchanges,
            limit=limit,
            requested=requested,
            symbol_scope=symbol_scope,
            seen=seen,
        ):
            enriched = enrich_instrument_with_broker_scope(row)
            if require_confirmed_scope and not _broker_scope_eligible(enriched):
                continue
            selected.append(enriched)
            seen.add(str(row.get("instrument_id") or ""))
            if limit and len(selected) >= limit:
                return selected
    return selected


def _select_broker_instruments_from_industry_memberships(
    storage: Any,
    *,
    exchanges: Sequence[str],
    limit: int,
    requested: set[str],
    symbol_scope: set[str],
    seen: set[str],
) -> List[Dict[str, Any]]:
    if not hasattr(storage, "get_connection"):
        return []
    placeholders = ",".join("?" for _ in exchanges)
    params: List[Any] = list(exchanges)
    requested_clause = ""
    if requested:
        requested_clause = f"AND instrument_id IN ({','.join('?' for _ in requested)})"
        params.extend(sorted(requested))
    symbol_clause = ""
    if symbol_scope:
        symbol_clause = f"AND symbol IN ({','.join('?' for _ in symbol_scope)})"
        params.extend(sorted(symbol_scope))
    try:
        with storage.get_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT DISTINCT
                    instrument_id,
                    symbol,
                    exchange,
                    industry_name,
                    sw_l1_name,
                    sw_l2_name,
                    sw_l3_name
                FROM industry_memberships
                WHERE exchange IN ({placeholders})
                  AND (
                    industry_name LIKE '%证券%'
                    OR sw_l2_name LIKE '%证券%'
                    OR sw_l3_name LIKE '%证券%'
                  )
                  {requested_clause}
                  {symbol_clause}
                ORDER BY exchange, symbol
                """,
                params,
            ).fetchall()
    except Exception:
        return []
    result: List[Dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        instrument_id = str(item.get("instrument_id") or "")
        if not instrument_id or instrument_id in seen:
            continue
        result.append(
            {
                "instrument_id": instrument_id,
                "symbol": item.get("symbol"),
                "exchange": item.get("exchange"),
                "industry": item.get("industry_name"),
                "industry_name": item.get("industry_name"),
                "sw_l1_name": item.get("sw_l1_name"),
                "sw_l2_name": item.get("sw_l2_name"),
                "sw_l3_name": item.get("sw_l3_name"),
                "selection_source": "industry_memberships",
            }
        )
        if limit and len(result) >= limit:
            break
    return result


def scan_broker_risk_control_announcements(
    announcement_service: AnnouncementAcquisitionService,
    *,
    exchanges: Sequence[str],
    instruments: Optional[Sequence[Dict[str, Any]]] = None,
    start_date: str,
    end_date: str,
    page_size: int,
    max_pages: int,
    per_instrument_scan: bool = True,
    per_instrument_page_size: int = 30,
    per_instrument_max_pages: int = 6,
    title_patterns: Optional[Sequence[str]] = None,
    source_profile: str = BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
) -> Dict[str, Any]:
    """Scan official announcements for broker regulatory report candidates."""
    selected: List[AnnouncementRecord] = []
    seen_announcement_ids: set[str] = set()
    market_scan_results: List[Dict[str, Any]] = []
    per_instrument_results: List[Dict[str, Any]] = []

    def _append_selected(records: Sequence[AnnouncementRecord]) -> int:
        added = 0
        for record in records:
            key = _announcement_id(record)
            if key and key in seen_announcement_ids:
                continue
            if key:
                seen_announcement_ids.add(key)
            selected.append(record)
            added += 1
        return added

    def _filters() -> List[Any]:
        if source_profile == BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE:
            return [
                lambda record: (
                    ["formal_annual_or_semiannual_report"]
                    if is_formal_broker_annual_or_semiannual_report_title(record.title)
                    else []
                )
            ]
        return [
            lambda record: (
                ["broker_risk_control_title"]
                if is_broker_risk_control_title(
                    record.title, title_patterns=title_patterns
                )
                else []
            )
        ]

    search_key = (
        "年度报告"
        if source_profile == BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE
        else "风险控制指标"
    )
    skip_market_scan = (
        source_profile == BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE
        and bool(instruments)
    )
    for exchange in exchanges:
        if exchange not in {"SSE", "SZSE", "BSE"}:
            LOGGER.warning(
                "broker risk-control market scan skipped: exchange=%s reason=market_config_missing",
                exchange,
            )
            market_scan_results.append(
                {"exchange": exchange, "status": "market_config_missing"}
            )
            continue
        if skip_market_scan:
            LOGGER.info(
                "broker risk-control market scan skipped: exchange=%s reason=instrument_scoped_formal_report_source",
                exchange,
            )
            market_scan_results.append(
                {
                    "exchange": exchange,
                    "status": "skipped_for_instrument_scoped_formal_report_source",
                    "reason": "formal annual/semiannual reports must be scanned by confirmed broker instrument",
                }
            )
            continue
        LOGGER.info(
            "broker risk-control market scan start: exchange=%s source_profile=%s window=%s..%s search_key=%s",
            exchange,
            source_profile,
            start_date,
            end_date,
            search_key,
        )
        route_result = announcement_service.acquire(
            AnnouncementQuery(
                purpose_key=source_profile,
                scope=AnnouncementScope(
                    exchange=exchange,
                    market=exchange,
                    keyword=search_key,
                    start_date=start_date,
                    end_date=end_date,
                    page_size=page_size,
                    max_pages=max_pages,
                ),
            ),
            selectors=_filters(),
        )
        result = route_result.scan_result
        if result is None:
            market_scan_results.append(
                {
                    "exchange": exchange,
                    "status": "announcement_route_returned_no_result",
                }
            )
            continue
        added = _append_selected(result.selected_records)
        LOGGER.info(
            "broker risk-control market scan done: exchange=%s pages=%s seen=%s selected=%s added=%s errors=%s",
            exchange,
            result.pages_scanned,
            result.announcements_seen,
            len(result.selected_records),
            added,
            len(result.errors),
        )
        market_scan_results.append(
            {
                "exchange": exchange,
                "market": result.query.scope.market,
                "source": result.source,
                "pages_scanned": result.pages_scanned,
                "announcements_seen": result.announcements_seen,
                "selected_announcements": len(result.selected_records),
                "selected_announcements_added": added,
                "max_announcement_time": result.max_published_at,
                "errors": list(result.errors),
            }
        )
    attempted = 0
    instruments_with_matches = 0
    if per_instrument_scan:
        for instrument in instruments or []:
            exchange = str(instrument.get("exchange") or "").strip()
            if exchange not in exchanges:
                continue
            if exchange not in {"SSE", "SZSE", "BSE"}:
                LOGGER.warning(
                    "broker risk-control instrument scan skipped: instrument_id=%s symbol=%s exchange=%s reason=market_config_missing",
                    instrument.get("instrument_id"),
                    instrument.get("symbol"),
                    exchange,
                )
                per_instrument_results.append(
                    {
                        "instrument_id": instrument.get("instrument_id"),
                        "symbol": instrument.get("symbol"),
                        "exchange": exchange,
                        "status": "market_config_missing",
                    }
                )
                continue
            attempted += 1
            LOGGER.info(
                "broker risk-control instrument scan start: instrument_id=%s symbol=%s exchange=%s source_profile=%s window=%s..%s",
                instrument.get("instrument_id"),
                instrument.get("symbol"),
                exchange,
                source_profile,
                start_date,
                end_date,
            )
            route_result = announcement_service.acquire(
                AnnouncementQuery(
                    purpose_key=source_profile,
                    scope=AnnouncementScope(
                        exchange=exchange,
                        market=exchange,
                        instrument_id=str(instrument.get("instrument_id") or ""),
                        symbol=str(instrument.get("symbol") or ""),
                        keyword=search_key,
                        start_date=start_date,
                        end_date=end_date,
                        page_size=per_instrument_page_size,
                        max_pages=per_instrument_max_pages,
                    ),
                ),
                selectors=_filters(),
            )
            result = route_result.scan_result
            if result is None:
                per_instrument_results.append(
                    {
                        "instrument_id": instrument.get("instrument_id"),
                        "symbol": instrument.get("symbol"),
                        "exchange": exchange,
                        "status": "announcement_route_returned_no_result",
                    }
                )
                continue
            added = _append_selected(result.selected_records)
            if result.selected_records:
                instruments_with_matches += 1
            LOGGER.info(
                "broker risk-control instrument scan done: instrument_id=%s symbol=%s exchange=%s pages=%s seen=%s selected=%s added=%s errors=%s",
                instrument.get("instrument_id"),
                instrument.get("symbol"),
                exchange,
                result.pages_scanned,
                result.announcements_seen,
                len(result.selected_records),
                added,
                len(result.errors),
            )
            per_instrument_results.append(
                {
                    "instrument_id": instrument.get("instrument_id"),
                    "symbol": instrument.get("symbol"),
                    "exchange": exchange,
                    "source": result.source,
                    "pages_scanned": result.pages_scanned,
                    "announcements_seen": result.announcements_seen,
                    "selected_announcements": len(result.selected_records),
                    "selected_announcements_added": added,
                    "max_announcement_time": result.max_published_at,
                    "errors": list(result.errors),
                }
            )
    return {
        "selected_records": selected,
        "scan_results": market_scan_results,
        "market_scan_results": market_scan_results,
        "per_instrument_scan": {
            "enabled": per_instrument_scan,
            "attempted_instruments": attempted,
            "instruments_with_matches": instruments_with_matches,
            "selected_announcements_added": sum(
                int(item.get("selected_announcements_added") or 0)
                for item in per_instrument_results
            ),
            "results": per_instrument_results,
        },
    }


def load_shared_broker_annual_report_records(
    shared_asset_access: Any,
    *,
    instruments: Sequence[Dict[str, Any]],
    report_periods: Sequence[str],
) -> Dict[str, Any]:
    """Project locally valid shared annual assets into the existing parser input."""
    allowed_periods = {str(item) for item in report_periods}
    records: list[AnnouncementRecord] = []
    seen_assets: set[str] = set()
    for instrument in instruments:
        instrument_id = str(instrument.get("instrument_id") or "").strip()
        if not instrument_id:
            continue
        for document_family in ("annual_report", "semiannual_report"):
            projection = shared_asset_access.list_effective_assets(
                instrument_id=instrument_id,
                document_family=document_family,
                availability="local_valid",
                limit=1000,
            )
            for asset in projection.get("items", ()):
                if str(asset.get("report_period") or "") not in allowed_periods:
                    continue
                asset_id = str(asset.get("asset_id") or "")
                if not asset_id or asset_id in seen_assets:
                    continue
                seen_assets.add(asset_id)
                source = str(asset.get("source") or "").strip().lower()
                source_announcement_id = str(
                    asset.get("source_announcement_id") or ""
                ).strip()
                attachment_id = str(asset.get("attachment_id") or asset_id)
                records.append(
                    AnnouncementRecord(
                        source=source,
                        source_announcement_id=source_announcement_id,
                        announcement_key=build_announcement_key(
                            source, source_announcement_id
                        ),
                        title=(
                            f"{str(asset['report_period'])[:4]}年"
                            + (
                                "半年度报告"
                                if document_family == "semiannual_report"
                                else "年度报告"
                            )
                            + ("（修订版）" if asset.get("is_correction") else "")
                        ),
                        published_at=asset.get("published_at"),
                        exchange=str(instrument.get("exchange") or "").upper() or None,
                        market=str(instrument.get("exchange") or "").upper() or None,
                        symbols=(str(instrument.get("symbol") or "").strip(),),
                        attachments=(
                            AnnouncementAttachment(
                                source_url=f"shared-asset://{asset_id}",
                                attachment_id=attachment_id,
                                media_type="application/pdf",
                                file_extension="pdf",
                                raw_metadata={
                                    "shared_asset_id": asset_id,
                                    "observation_version": asset.get(
                                        "observation_version"
                                    ),
                                    "content_hash": asset.get("content_hash"),
                                },
                            ),
                        ),
                        raw_payload={
                            "shared_asset_id": asset_id,
                            "shared_asset_projection": dict(asset),
                            "shared_asset_binding_mode": "exact_observation",
                        },
                        selection_reasons=("shared_report_asset",),
                    )
                )
    records.sort(
        key=lambda item: (
            str(item.published_at or ""),
            item.source,
            item.source_announcement_id,
        )
    )
    return {
        "selected_records": records,
        "scan_results": [],
        "market_scan_results": [],
        "per_instrument_scan": {
            "enabled": False,
            "attempted_instruments": 0,
            "instruments_with_matches": len(
                {symbol for record in records for symbol in record.symbols}
            ),
            "selected_announcements_added": len(records),
            "results": [],
        },
        "source_mode": "shared_announcement_asset",
    }


def _parse_date(raw: str) -> date:
    return datetime.strptime(str(raw), "%Y-%m-%d").date()


def _quarter_end_period(year: int, quarter: int) -> str:
    suffix = {
        1: "03-31",
        2: "06-30",
        3: "09-30",
        4: "12-31",
    }[quarter]
    return f"{year}-{suffix}"


def _broker_scope_eligible(instrument: Dict[str, Any]) -> bool:
    scope = instrument.get("listed_broker_dealer_scope")
    if isinstance(scope, dict):
        return bool(scope.get("eligible"))
    return resolve_listed_broker_dealer_scope(instrument).eligible
