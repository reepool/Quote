"""Broker risk-control report backfill orchestration (dry-run or write)."""

from __future__ import annotations

import json
import logging
from contextlib import nullcontext
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from research.announcements import (
    AnnouncementAcquisitionService,
    AnnouncementAttachment,
    AnnouncementRecord,
    build_announcement_key,
    load_announcement_acquisition_config,
)
from research.broker_risk_control import (
    BROKER_ANNUAL_REPORT_RISK_CONTROL_PARSER_VERSION,
    BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
    BROKER_RISK_CONTROL_PARSER_VERSION,
    BROKER_RISK_CONTROL_SOURCE_PROFILE,
    BrokerRiskControlReportSyncService,
    infer_broker_annual_report_period,
    infer_broker_risk_control_report_period,
    is_formal_broker_annual_or_semiannual_report_title,
)
from research.broker_risk_control_backfill_support import (
    REPO_ROOT,
    _announcement_id,
    _announcement_time,
    _announcement_url,
    _broker_scope_eligible,
    _parse_date,
    _quarter_end_period,
    _select_broker_instruments_from_industry_memberships,
    build_candidate_report_periods,
    build_default_announcement_window,
    load_shared_broker_annual_report_records,
    scan_broker_risk_control_announcements,
    select_broker_instruments,
)
from research.providers.registry import OfficialAnnouncementProviderRegistry


LOGGER = logging.getLogger(__name__)


def _resolve_research_config(research_config: Optional[Any]) -> Any:
    if research_config is not None:
        return research_config
    from data_manager import data_manager

    return data_manager.research_config


def run_broker_risk_control_backfill(
    *,
    db_ops: Any,
    storage: Any,
    exchanges: Sequence[str],
    as_of_date: Optional[str] = None,
    quarters: int = 12,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    limit_instruments: int = 5,
    instrument_ids: Optional[Sequence[str]] = None,
    write: bool = False,
    scan_only: bool = False,
    announcement_service: Optional[AnnouncementAcquisitionService] = None,
    payload_fetcher: Optional[Any] = None,
    page_size: int = 30,
    max_pages: int = 20,
    per_instrument_scan: bool = True,
    per_instrument_page_size: int = 30,
    per_instrument_max_pages: int = 6,
    report_period_types: Optional[Sequence[str]] = None,
    source_profile: str = BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
    include_standalone_supplement: bool = False,
    archive_root: Optional[str | Path] = None,
    tier: str = "history",
    repair_existing: bool = False,
    shared_asset_access: Any | None = None,
    research_config: Optional[Any] = None,
) -> Dict[str, Any]:
    """Run a broker risk-control report dry-run/backfill and return JSON-ready data."""
    window = build_default_announcement_window(
        as_of_date=as_of_date,
        quarters=quarters,
        start_date=start_date,
        end_date=end_date,
    )
    periods = build_candidate_report_periods(
        as_of_date=end_date or as_of_date,
        quarters=quarters,
        report_period_types=report_period_types or ("annual", "semiannual"),
    )
    LOGGER.info(
        "broker risk-control backfill start: mode=%s source_profile=%s exchanges=%s window=%s..%s periods=%s limit_instruments=%s instrument_ids=%s scan_only=%s",
        "write" if write else "dry_run",
        source_profile,
        ",".join(exchanges),
        window["start_date"],
        window["end_date"],
        len(periods),
        limit_instruments,
        ",".join(instrument_ids or []),
        scan_only,
    )
    shared_only_annual = (
        source_profile == BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE
    )
    active_announcement_service = announcement_service
    if not shared_only_annual or include_standalone_supplement:
        resolved_cfg = _resolve_research_config(research_config)
        acquisition_config = load_announcement_acquisition_config(resolved_cfg)
        active_announcement_service = (
            active_announcement_service
            or AnnouncementAcquisitionService(
                registry=OfficialAnnouncementProviderRegistry(
                    research_config=resolved_cfg
                ),
                config=acquisition_config,
            )
        )
    effective_limit = 0 if instrument_ids else limit_instruments
    selected_instruments = select_broker_instruments(
        db_ops,
        exchanges=exchanges,
        limit=effective_limit,
        instrument_ids=instrument_ids,
        storage=storage,
        require_confirmed_scope=True,
    )
    LOGGER.info(
        "broker risk-control instruments selected: count=%s symbols=%s",
        len(selected_instruments),
        ",".join(str(item.get("symbol") or "") for item in selected_instruments[:20]),
    )
    org_resolution = {
        "attempted": 0,
        "resolved": 0,
        "skipped": len(selected_instruments),
        "errors": [],
        "owner": "announcement_provider",
    }
    if shared_only_annual:
        if shared_asset_access is None:
            raise RuntimeError(
                "shared-only broker annual-report backfill requires asset access"
            )
        scan = load_shared_broker_annual_report_records(
            shared_asset_access,
            instruments=selected_instruments,
            report_periods=periods,
        )
        LOGGER.info(
            "broker shared annual-report assets loaded: selected_assets=%s",
            len(scan["selected_records"]),
        )
    elif repair_existing:
        scan = load_existing_broker_risk_control_records(
            storage,
            instruments=selected_instruments,
            report_periods=periods,
            source_profile=source_profile,
        )
        payload_fetcher = payload_fetcher or scan.get("payload_fetcher")
        LOGGER.info(
            "broker risk-control repair records loaded: selected_announcements=%s missing_archives=%s",
            len(scan["selected_records"]),
            (scan.get("repair_existing") or {}).get("missing_archives"),
        )
    else:
        if active_announcement_service is None:
            raise RuntimeError("broker announcement service is unavailable")
        scan = scan_broker_risk_control_announcements(
            active_announcement_service,
            exchanges=exchanges,
            instruments=selected_instruments,
            start_date=window["start_date"],
            end_date=window["end_date"],
            page_size=page_size,
            max_pages=max_pages,
            per_instrument_scan=per_instrument_scan,
            per_instrument_page_size=per_instrument_page_size,
            per_instrument_max_pages=per_instrument_max_pages,
            source_profile=source_profile,
        )
        LOGGER.info(
            "broker risk-control announcement scan done: selected_announcements=%s per_instrument_attempted=%s matched_instruments=%s",
            len(scan["selected_records"]),
            (scan.get("per_instrument_scan") or {}).get("attempted_instruments"),
            (scan.get("per_instrument_scan") or {}).get("instruments_with_matches"),
        )
    standalone_scan: Optional[Dict[str, Any]] = None
    if include_standalone_supplement:
        if active_announcement_service is None:
            raise RuntimeError("supplementary announcement service is unavailable")
        standalone_scan = scan_broker_risk_control_announcements(
            active_announcement_service,
            exchanges=exchanges,
            instruments=selected_instruments,
            start_date=window["start_date"],
            end_date=window["end_date"],
            page_size=page_size,
            max_pages=max_pages,
            per_instrument_scan=per_instrument_scan,
            per_instrument_page_size=per_instrument_page_size,
            per_instrument_max_pages=per_instrument_max_pages,
            source_profile=BROKER_RISK_CONTROL_SOURCE_PROFILE,
        )
    service_result: Dict[str, Any]
    standalone_gap_filter: Optional[Dict[str, Any]] = None
    if scan_only:
        LOGGER.info(
            "broker risk-control scan-only complete: target_instruments=%s reports_discovered=%s",
            len(selected_instruments),
            len(scan["selected_records"]),
        )
        service_result = {
            "status": "scan_only",
            "mode": "dry_run" if not write else "write_skipped_by_scan_only",
            "target_instruments": len(selected_instruments),
            "target_periods": len(periods),
            "reports_discovered": len(scan["selected_records"]),
            "reports_parsed": 0,
            "facts_parsed": 0,
            "facts_written": 0,
        }
    else:
        LOGGER.info(
            "broker risk-control parse stage start: reports=%s dry_run=%s tier=history",
            len(scan["selected_records"]),
            not write,
        )
        service = BrokerRiskControlReportSyncService(
            storage=storage,
            announcement_service=active_announcement_service,
            payload_fetcher=payload_fetcher,
            archive_root=archive_root,
            source_profile=source_profile,
            force_reparse_existing=repair_existing,
            replace_existing_facts=repair_existing,
            shared_asset_access=shared_asset_access,
        )
        with _financial_storage_scope(storage):
            service_result = service.backfill(
                instruments=selected_instruments,
                report_periods=periods,
                announcement_records=scan["selected_records"],
                tier=tier,
                dry_run=not write,
            )
        LOGGER.info(
            "broker risk-control parse stage done: status=%s reports_parsed=%s facts_parsed=%s facts_written=%s parse_failures=%s retryable_pending=%s",
            service_result.get("status"),
            service_result.get("reports_parsed"),
            service_result.get("facts_parsed"),
            service_result.get("facts_written"),
            service_result.get("parse_failures"),
            service_result.get("retryable_pending_reports"),
        )
        if standalone_scan is not None:
            standalone_gap_filter = (
                filter_standalone_supplement_records_for_primary_gaps(
                    standalone_scan["selected_records"],
                    instruments=selected_instruments,
                    report_periods=periods,
                    primary_result=service_result,
                    primary_records=scan["selected_records"],
                    storage=storage,
                )
            )
            LOGGER.info(
                "broker risk-control standalone supplement parse start: candidate_reports=%s gap_fill_reports=%s dry_run=%s tier=history",
                len(standalone_scan["selected_records"]),
                len(standalone_gap_filter["selected_records"]),
                not write,
            )
            supplement_service = BrokerRiskControlReportSyncService(
                storage=storage,
                announcement_service=active_announcement_service,
                payload_fetcher=payload_fetcher,
                archive_root=archive_root,
                source_profile=BROKER_RISK_CONTROL_SOURCE_PROFILE,
            )
            with _financial_storage_scope(storage):
                supplement_result = supplement_service.backfill(
                    instruments=selected_instruments,
                    report_periods=periods,
                    announcement_records=standalone_gap_filter["selected_records"],
                    tier=tier,
                    dry_run=not write,
                )
            LOGGER.info(
                "broker risk-control standalone supplement parse done: status=%s reports_parsed=%s facts_parsed=%s facts_written=%s parse_failures=%s retryable_pending=%s",
                supplement_result.get("status"),
                supplement_result.get("reports_parsed"),
                supplement_result.get("facts_parsed"),
                supplement_result.get("facts_written"),
                supplement_result.get("parse_failures"),
                supplement_result.get("retryable_pending_reports"),
            )
            supplement_result["primary_gap_filter"] = {
                key: value
                for key, value in standalone_gap_filter.items()
                if key != "selected_records"
            }
            service_result["supplementary_standalone"] = supplement_result
            for key in (
                "reports_discovered",
                "reports_parsed",
                "facts_parsed",
                "facts_written",
                "unchanged_reports",
                "parse_failures",
                "retryable_pending_reports",
            ):
                service_result[key] = int(service_result.get(key) or 0) + int(
                    supplement_result.get(key) or 0
                )
            if supplement_result.get("status") == "partial":
                service_result["status"] = "partial"
    return {
        "status": service_result.get("status"),
        "dry_run": not write,
        "scan_only": scan_only,
        "tier": tier,
        "date_window": window,
        "report_periods": periods,
        "exchanges": list(exchanges),
        "target_instruments": [
            {
                "instrument_id": item.get("instrument_id"),
                "symbol": item.get("symbol"),
                "exchange": item.get("exchange"),
                "name": item.get("name") or item.get("short_name"),
                "industry": item.get("industry") or item.get("industry_name"),
                "selection_source": item.get("selection_source") or "instrument_master",
                "listed_broker_dealer_scope": item.get("listed_broker_dealer_scope"),
            }
            for item in selected_instruments
        ],
        "announcement_scan": {
            "source_mode": scan.get("source_mode", "provider_discovery"),
            "cninfo_org_id_resolution": org_resolution,
            "selected_announcements": len(scan["selected_records"]),
            "scan_results": scan["scan_results"],
            "market_scan_results": scan.get(
                "market_scan_results", scan["scan_results"]
            ),
            "per_instrument_scan": scan.get("per_instrument_scan"),
            "selected_preview": [
                {
                    "announcement_id": _announcement_id(record),
                    "title": record.title,
                    "report_period": (
                        infer_broker_annual_report_period(record)
                        if source_profile
                        == BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE
                        and is_formal_broker_annual_or_semiannual_report_title(
                            record.title
                        )
                        else infer_broker_risk_control_report_period(record)
                    ),
                    "announcement_time": _announcement_time(record),
                    "market": record.market,
                    "source": record.source,
                    "symbols": list(record.symbols),
                    "adjunct_url": _announcement_url(record),
                }
                for record in scan["selected_records"][:30]
            ],
            "source_profile": source_profile,
            "repair_existing": scan.get("repair_existing"),
            "standalone_supplement": (
                None
                if standalone_scan is None
                else {
                    "enabled": True,
                    "selected_announcements": len(standalone_scan["selected_records"]),
                    "gap_fill_announcements": (
                        None
                        if standalone_gap_filter is None
                        else len(standalone_gap_filter["selected_records"])
                    ),
                    "fallback_reason": "primary_missing_net_capital_only",
                    "primary_gap_filter": (
                        None
                        if standalone_gap_filter is None
                        else {
                            key: value
                            for key, value in standalone_gap_filter.items()
                            if key != "selected_records"
                        }
                    ),
                    "scan_results": standalone_scan["scan_results"],
                    "per_instrument_scan": standalone_scan.get("per_instrument_scan"),
                }
            ),
        },
        "backfill": service_result,
    }


def filter_standalone_supplement_records_for_primary_gaps(
    records: Sequence[AnnouncementRecord],
    *,
    instruments: Sequence[Dict[str, Any]],
    report_periods: Sequence[str],
    primary_result: Dict[str, Any],
    primary_records: Optional[Sequence[AnnouncementRecord]] = None,
    storage: Optional[Any] = None,
) -> Dict[str, Any]:
    """Select standalone reports only for primary annual/semiannual net-capital gaps."""
    instrument_by_symbol = {
        str(item.get("symbol") or "").strip(): item
        for item in instruments
        if item.get("symbol")
    }
    primary_pairs = {
        (
            str(summary.get("instrument_id") or ""),
            str(summary.get("report_period") or ""),
        )
        for summary in primary_result.get("report_summaries", []) or []
        if summary.get("instrument_id") and summary.get("report_period")
    }
    primary_record_pairs = {
        (str((instrument or {}).get("instrument_id") or ""), str(report_period or ""))
        for record in primary_records or []
        for instrument, report_period in [
            (
                _resolve_record_instrument_by_symbol(record, instrument_by_symbol),
                infer_broker_annual_report_period(record),
            )
        ]
        if instrument is not None and report_period
    }
    all_candidate_pairs = {
        (str(item.get("instrument_id") or ""), str(period))
        for item in instruments
        for period in report_periods
        if item.get("instrument_id") and str(period)
    }
    expected_pairs = primary_pairs or primary_record_pairs or all_candidate_pairs
    covered_pairs = {
        (
            str(summary.get("instrument_id") or ""),
            str(summary.get("report_period") or ""),
        )
        for summary in primary_result.get("report_summaries", []) or []
        if summary.get("net_capital")
        or "net_capital" in (summary.get("matched_canonical_facts") or [])
    }
    covered_pairs.update(
        _load_existing_net_capital_pairs(
            storage,
            instruments=instruments,
            report_periods=[period for _, period in expected_pairs],
        )
    )
    missing_pairs = expected_pairs - covered_pairs
    selected: List[AnnouncementRecord] = []
    ignored: List[Dict[str, Any]] = []
    for record in records:
        instrument = _resolve_record_instrument_by_symbol(record, instrument_by_symbol)
        report_period = infer_broker_risk_control_report_period(record)
        pair = (
            str((instrument or {}).get("instrument_id") or ""),
            str(report_period or ""),
        )
        if instrument is not None and pair in missing_pairs:
            selected.append(record)
            continue
        ignored.append(
            {
                "announcement_id": _announcement_id(record),
                "symbols": list(record.symbols),
                "report_period": report_period,
                "reason": "primary_net_capital_already_present_or_not_target_gap",
            }
        )
    return {
        "selected_records": selected,
        "candidate_records": len(records),
        "selected_records_count": len(selected),
        "ignored_records_count": len(ignored),
        "primary_pairs_count": len(primary_pairs),
        "primary_record_pairs_count": len(primary_record_pairs),
        "covered_net_capital_pairs_count": len(covered_pairs),
        "expected_pairs_source": (
            "primary_report_summaries"
            if primary_pairs
            else (
                "primary_announcement_records"
                if primary_record_pairs
                else "candidate_report_periods"
            )
        ),
        "missing_primary_pairs": [
            {"instrument_id": instrument_id, "report_period": period}
            for instrument_id, period in sorted(missing_pairs)
        ],
        "ignored_preview": ignored[:20],
    }


def _resolve_record_instrument_by_symbol(
    record: AnnouncementRecord,
    instrument_by_symbol: Dict[str, Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    for symbol in record.symbols:
        clean = str(symbol).strip()
        if clean in instrument_by_symbol:
            return instrument_by_symbol[clean]
    return None


def _load_existing_net_capital_pairs(
    storage: Optional[Any],
    *,
    instruments: Sequence[Dict[str, Any]],
    report_periods: Sequence[str],
) -> set[tuple[str, str]]:
    """Read local canonical net_capital coverage for unchanged primary reports."""
    if storage is None or not hasattr(storage, "get_financial_numeric_facts"):
        return set()
    periods = {str(period) for period in report_periods if str(period)}
    pairs: set[tuple[str, str]] = set()
    for instrument in instruments:
        instrument_id = str(instrument.get("instrument_id") or "")
        if not instrument_id:
            continue
        try:
            rows = storage.get_financial_numeric_facts(
                instrument_id,
                include_history=True,
                canonical_fact_name="net_capital",
            )
        except Exception as exc:
            LOGGER.warning(
                "broker risk-control existing net_capital coverage read failed: instrument_id=%s error=%s",
                instrument_id,
                exc,
            )
            continue
        for row in rows:
            period = str(row.get("report_period") or "")
            value = row.get("fact_value")
            if period in periods and value is not None:
                pairs.add((instrument_id, period))
    return pairs


def load_existing_broker_risk_control_records(
    storage: Any,
    *,
    instruments: Sequence[Dict[str, Any]],
    report_periods: Sequence[str],
    source_profile: str,
) -> Dict[str, Any]:
    """Load already archived broker risk-control PDFs for parser repair."""
    parser_version = (
        BROKER_ANNUAL_REPORT_RISK_CONTROL_PARSER_VERSION
        if source_profile == BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE
        else BROKER_RISK_CONTROL_PARSER_VERSION
    )
    instrument_ids = [
        str(item.get("instrument_id") or "")
        for item in instruments
        if item.get("instrument_id")
    ]
    periods = [str(period) for period in report_periods if str(period)]
    if not instrument_ids or not periods or not hasattr(storage, "get_connection"):
        return {
            "selected_records": [],
            "scan_results": [],
            "market_scan_results": [],
            "per_instrument_scan": {
                "enabled": False,
                "attempted_instruments": len(instrument_ids),
                "instruments_with_matches": 0,
                "selected_announcements_added": 0,
                "results": [],
            },
            "repair_existing": {
                "enabled": True,
                "loaded_manifests": 0,
                "missing_archives": 0,
            },
            "payload_fetcher": lambda record: None,
        }
    params: List[Any] = [parser_version, *instrument_ids, *periods]
    instrument_placeholders = ",".join("?" for _ in instrument_ids)
    period_placeholders = ",".join("?" for _ in periods)
    with _financial_storage_scope(storage), storage.get_connection() as conn:
        rows = conn.execute(
            f"""
            SELECT *
            FROM financial_source_files
            WHERE parser_version = ?
              AND instrument_id IN ({instrument_placeholders})
              AND report_period IN ({period_placeholders})
              AND status IN ('downloaded', 'parsed', 'parse_failed')
            ORDER BY instrument_id, report_period, updated_at DESC
            """,
            params,
        ).fetchall()

    records: List[AnnouncementRecord] = []
    payload_by_announcement_id: Dict[str, Path] = {}
    missing_archives = 0
    for row in rows:
        item = dict(row)
        archive_path = Path(str(item.get("archive_path") or ""))
        if not archive_path.is_absolute():
            archive_path = REPO_ROOT / archive_path
        if not archive_path.exists():
            missing_archives += 1
            continue
        metadata = _json_dict(item.get("metadata_json"))
        announcement_record = metadata.get("announcement_record")
        if not isinstance(announcement_record, dict):
            announcement_record = {}
        announcement_id = str(item.get("filing_id") or item.get("source_file_id") or "")
        if not announcement_id:
            announcement_id = str(item.get("source_file_id") or "")
        source = str(item.get("source") or "cninfo").strip().lower()
        source_url = str(item.get("source_url") or "").strip()
        record = AnnouncementRecord(
            source=source,
            source_announcement_id=announcement_id,
            announcement_key=build_announcement_key(source, announcement_id),
            title=str(
                metadata.get("announcement_title")
                or f"archived broker report {announcement_id}"
            ),
            published_at=str(item.get("published_at") or "") or None,
            market=str(announcement_record.get("market") or ""),
            exchange=str(item.get("exchange") or "") or None,
            symbols=tuple(announcement_record.get("symbols") or [item.get("symbol")]),
            attachments=(
                (
                    AnnouncementAttachment(
                        source_url=source_url,
                        resolved_url=(
                            source_url
                            if source_url.startswith(("http://", "https://"))
                            else None
                        ),
                        file_extension="PDF",
                    ),
                )
                if source_url
                else ()
            ),
            selection_reasons=tuple(
                announcement_record.get("selection_reasons")
                or ["repair_existing_manifest"]
            ),
        )
        records.append(record)
        payload_by_announcement_id[announcement_id] = archive_path

    def _payload_fetcher(record: AnnouncementRecord) -> Optional[bytes]:
        path = payload_by_announcement_id.get(_announcement_id(record))
        return None if path is None else path.read_bytes()

    instruments_with_matches = {
        str(row["instrument_id"])
        for row in rows
        if str(row["instrument_id"] or "") in instrument_ids
    }
    return {
        "selected_records": records,
        "scan_results": [],
        "market_scan_results": [],
        "per_instrument_scan": {
            "enabled": False,
            "attempted_instruments": len(instrument_ids),
            "instruments_with_matches": len(instruments_with_matches),
            "selected_announcements_added": len(records),
            "results": [],
        },
        "repair_existing": {
            "enabled": True,
            "loaded_manifests": len(records),
            "missing_archives": missing_archives,
            "parser_version": parser_version,
        },
        "payload_fetcher": _payload_fetcher,
    }


def _financial_storage_scope(storage: Any):
    if hasattr(storage, "financial_database_scope"):
        return storage.financial_database_scope()
    return nullcontext()


def _json_dict(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    try:
        payload = json.loads(str(raw or "{}"))
    except Exception:
        return {}
    return payload if isinstance(payload, dict) else {}


__all__ = [
    "_announcement_id",
    "_announcement_time",
    "_announcement_url",
    "_broker_scope_eligible",
    "_financial_storage_scope",
    "_json_dict",
    "_load_existing_net_capital_pairs",
    "_parse_date",
    "_quarter_end_period",
    "_resolve_record_instrument_by_symbol",
    "_select_broker_instruments_from_industry_memberships",
    "build_candidate_report_periods",
    "build_default_announcement_window",
    "filter_standalone_supplement_records_for_primary_gaps",
    "load_existing_broker_risk_control_records",
    "load_shared_broker_annual_report_records",
    "run_broker_risk_control_backfill",
    "scan_broker_risk_control_announcements",
    "select_broker_instruments",
]
