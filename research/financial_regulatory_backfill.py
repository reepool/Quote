"""Offline local annual-report PDF regulatory backfill for banks, insurers, and brokers."""

from __future__ import annotations

import hashlib
import logging
import sqlite3
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from research.financial_regulatory_extractor import (
    BANK_REGULATORY_SOURCE_PROFILE,
    INSURANCE_REGULATORY_SOURCE_PROFILE,
    build_regulatory_fact_snapshots,
    extract_regulatory_metrics_from_pdf_bytes,
    persist_regulatory_fact_snapshots,
)

LOGGER = logging.getLogger(__name__)

_SECTOR_SOURCE_PROFILES: Dict[str, str] = {
    "bank": BANK_REGULATORY_SOURCE_PROFILE,
    "insurance": INSURANCE_REGULATORY_SOURCE_PROFILE,
}


def _normalize_sector(sector: str) -> str:
    norm = str(sector or "").strip().lower()
    if norm in {"bank", "banks"}:
        return "bank"
    if norm in {"insurance", "insurer", "insurers"}:
        return "insurance"
    raise ValueError(f"Unsupported regulatory backfill sector: {sector}")


def _resolve_research_db_path(research_db_path: Optional[Path | str]) -> Path:
    if research_db_path is not None:
        return Path(research_db_path)
    from utils import config_manager

    return Path(config_manager.get_database_path("research"))


def _select_sector_instruments(
    research_db_path: Path,
    *,
    sector: str,
    exchanges: Sequence[str],
    instrument_ids: Optional[Sequence[str]] = None,
    limit: int = 0,
) -> List[Dict[str, str]]:
    """Read Shenwan bank or insurance instruments from research.db read-only."""
    if not research_db_path.is_file():
        LOGGER.warning("Research DB not found for regulatory backfill: %s", research_db_path)
        return []
    sector_key = _normalize_sector(sector)
    clauses = ["exchange IN (" + ",".join("?" for _ in exchanges) + ")"]
    params: List[Any] = [str(ex).upper() for ex in exchanges]
    if sector_key == "bank":
        clauses.append("sw_l1_name = '银行'")
    else:
        clauses.append("sw_l2_name LIKE '%保险%'")
    requested = [str(i).strip().upper() for i in (instrument_ids or []) if str(i).strip()]
    if requested:
        clauses.append("UPPER(instrument_id) IN (" + ",".join("?" for _ in requested) + ")")
        params.extend(requested)

    sql = (
        "SELECT DISTINCT instrument_id, symbol, exchange, sw_l1_name, sw_l2_name "
        "FROM industry_memberships WHERE " + " AND ".join(clauses) +
        " ORDER BY instrument_id"
    )
    if limit and int(limit) > 0:
        sql += " LIMIT ?"
        params.append(int(limit))

    conn = sqlite3.connect(f"file:{research_db_path.resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA query_only=ON")
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='industry_memberships'"
        ).fetchone()
        if not exists:
            return []
        rows = conn.execute(sql, params).fetchall()
        return [
            {
                "instrument_id": str(row["instrument_id"]),
                "symbol": str(row["symbol"] or str(row["instrument_id"]).split(".", 1)[0]),
                "exchange": str(row["exchange"] or ""),
                "sector": sector_key,
                "sw_l1_name": str(row["sw_l1_name"] or ""),
                "sw_l2_name": str(row["sw_l2_name"] or ""),
            }
            for row in rows
        ]
    finally:
        conn.close()


def _has_existing_regulatory_facts(
    storage: Any,
    *,
    instrument_id: str,
    report_period: str,
    source_profile: str,
) -> bool:
    if not hasattr(storage, "get_financial_numeric_facts"):
        return False
    try:
        rows = storage.get_financial_numeric_facts(
            instrument_id,
            include_history=True,
            report_period=report_period,
            limit=200,
        )
    except Exception as exc:
        LOGGER.warning(
            "Failed checking existing regulatory facts for %s %s: %s",
            instrument_id,
            report_period,
            exc,
        )
        return False
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        raw_fact = row.get("raw_fact") or row.get("raw_fact_json") or {}
        if isinstance(raw_fact, Mapping) and str(raw_fact.get("source_profile") or "") == source_profile:
            return True
    return False


def _select_local_annual_report_asset(
    shared_asset_access: Any,
    *,
    instrument_id: str,
    fiscal_year: int,
) -> Optional[Dict[str, Any]]:
    projection = shared_asset_access.list_effective_assets(
        instrument_id=instrument_id,
        document_family="annual_report",
        availability="local_valid",
        limit=20,
    )
    items = projection.get("items", ()) if isinstance(projection, Mapping) else ()
    target_period = f"{int(fiscal_year)}-12-31"
    candidates: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        if item.get("asset_availability", item.get("availability")) != "local_valid":
            continue
        if not item.get("asset_id"):
            continue
        item_fy = item.get("fiscal_year")
        item_period = str(item.get("report_period") or "")[:10]
        if item_fy is not None and int(item_fy) == int(fiscal_year):
            candidates.append(dict(item))
        elif item_period == target_period:
            candidates.append(dict(item))
    if not candidates:
        return None
    candidates.sort(
        key=lambda a: (
            1 if str(a.get("report_period") or "")[:10] == target_period else 0,
            1 if a.get("is_full_report", True) else 0,
            1 if str(a.get("variant") or "") == "correction" else 0,
            str(a.get("published_at") or ""),
        ),
        reverse=True,
    )
    return candidates[0]


def _read_local_asset_pdf_bytes(
    shared_asset_access: Any,
    asset: Mapping[str, Any],
) -> bytes:
    asset_id = str(asset["asset_id"])
    content = shared_asset_access.content_handle(asset_id)
    handle = content["file_handle"]
    try:
        payload = handle.read()
    finally:
        handle.close()
    expected_hash = str(content.get("content_hash") or asset.get("content_hash") or "").lower()
    if expected_hash and hashlib.sha256(payload).hexdigest() != expected_hash:
        raise ValueError(f"PDF content hash mismatch for asset {asset_id}")
    return payload


def _resolve_publish_date(asset: Mapping[str, Any], report_period: str) -> str:
    from research.dcf_input_governance import estimate_a_share_filing_deadline

    for key in ("published_at", "version_available_at", "activated_at"):
        val = str(asset.get(key) or "").strip()[:10]
        if len(val) == 10:
            try:
                return date.fromisoformat(val).isoformat()
            except ValueError:
                continue
    return estimate_a_share_filing_deadline(report_period) or report_period


def _build_source_file_id(instrument_id: str, report_period: str, asset: Mapping[str, Any]) -> str:
    material = "|".join(
        [
            str(asset.get("asset_id") or ""),
            str(asset.get("content_hash") or ""),
            instrument_id,
            report_period,
        ]
    )
    return "regpdf_" + hashlib.sha256(material.encode("utf-8")).hexdigest()[:24]


def _default_fiscal_years(today: Optional[date] = None) -> List[int]:
    """Include both prior and two-years-ago fiscal years during Jan-Apr filing season."""
    ref = today or date.today()
    if ref.month < 5:
        return [ref.year - 2, ref.year - 1]
    return [ref.year - 1]


def run_financial_regulatory_backfill(
    *,
    storage: Any,
    shared_asset_access: Any,
    research_db_path: Optional[Path | str] = None,
    sectors: Sequence[str] = ("bank", "insurance"),
    fiscal_years: Optional[Sequence[int]] = None,
    exchanges: Sequence[str] = ("SSE", "SZSE", "BSE"),
    instrument_ids: Optional[Sequence[str]] = None,
    limit_instruments: int = 0,
    write: bool = False,
    repair_existing: bool = False,
    tier: str = "hot",
) -> Dict[str, Any]:
    """Extract and persist bank/insurance regulatory facts purely from local PDF assets."""
    if shared_asset_access is None:
        raise RuntimeError("local regulatory PDF backfill requires shared_asset_access")

    norm_sectors = [_normalize_sector(s) for s in sectors]
    years = sorted({int(y) for y in (fiscal_years or _default_fiscal_years())})
    db_path = _resolve_research_db_path(research_db_path)

    instruments: List[Dict[str, str]] = []
    seen_inst: set[str] = set()
    for sector in norm_sectors:
        for row in _select_sector_instruments(
            db_path,
            sector=sector,
            exchanges=exchanges,
            instrument_ids=instrument_ids,
            limit=limit_instruments,
        ):
            if row["instrument_id"] not in seen_inst:
                seen_inst.add(row["instrument_id"])
                instruments.append(row)

    pdfs_found = 0
    pdfs_missing = 0
    skipped_existing = 0
    reports_parsed = 0
    facts_extracted = 0
    facts_written = 0
    missing_pdfs: List[Dict[str, Any]] = []
    errors: List[Dict[str, Any]] = []
    per_instrument: List[Dict[str, Any]] = []

    for inst in instruments:
        instrument_id = inst["instrument_id"]
        sector = inst["sector"]
        source_profile = _SECTOR_SOURCE_PROFILES[sector]
        for fy in years:
            report_period = f"{fy}-12-31"
            entry: Dict[str, Any] = {
                "instrument_id": instrument_id,
                "sector": sector,
                "fiscal_year": fy,
                "report_period": report_period,
            }
            if not repair_existing and _has_existing_regulatory_facts(
                storage,
                instrument_id=instrument_id,
                report_period=report_period,
                source_profile=source_profile,
            ):
                skipped_existing += 1
                entry["status"] = "skipped_existing"
                per_instrument.append(entry)
                continue

            asset = _select_local_annual_report_asset(
                shared_asset_access,
                instrument_id=instrument_id,
                fiscal_year=fy,
            )
            if asset is None:
                pdfs_missing += 1
                entry["status"] = "missing_pdf"
                missing_pdfs.append(
                    {
                        "instrument_id": instrument_id,
                        "sector": sector,
                        "fiscal_year": fy,
                        "report_period": report_period,
                    }
                )
                per_instrument.append(entry)
                continue

            pdfs_found += 1
            asset_id = str(asset["asset_id"])
            entry["asset_id"] = asset_id
            try:
                pdf_bytes = _read_local_asset_pdf_bytes(shared_asset_access, asset)
                hits = extract_regulatory_metrics_from_pdf_bytes(
                    pdf_bytes,
                    sector=sector,
                    source_label=f"{instrument_id}:{fy}:{asset_id}",
                )
                reports_parsed += 1
                facts_extracted += len(hits)
                publish_date = _resolve_publish_date(asset, report_period)
                snapshots = build_regulatory_fact_snapshots(
                    hits,
                    source_file_id=_build_source_file_id(instrument_id, report_period, asset),
                    instrument_id=instrument_id,
                    symbol=inst["symbol"],
                    exchange=inst["exchange"],
                    report_period=report_period,
                    publish_date=publish_date,
                )
                written = 0
                if write and snapshots:
                    if tier == "hot":
                        written = persist_regulatory_fact_snapshots(storage, snapshots)
                    else:
                        storage.upsert_financial_numeric_facts(list(snapshots), tier=tier)
                        written = len(snapshots)
                    facts_written += written
                entry.update(
                    {
                        "status": "parsed" if hits else "no_hits",
                        "publish_date": publish_date,
                        "facts_extracted": len(hits),
                        "facts_written": written,
                        "metrics": sorted(h.canonical_fact_name for h in hits),
                    }
                )
            except Exception as exc:
                LOGGER.warning(
                    "Failed regulatory PDF extraction for %s %s (%s): %s",
                    instrument_id,
                    report_period,
                    asset_id,
                    exc,
                )
                entry.update({"status": "error", "error": str(exc)})
                errors.append(
                    {
                        "instrument_id": instrument_id,
                        "sector": sector,
                        "fiscal_year": fy,
                        "asset_id": asset_id,
                        "error": str(exc),
                    }
                )
            per_instrument.append(entry)

    status = "partial" if errors else "success"
    return {
        "status": status,
        "dry_run": not write,
        "sectors": norm_sectors,
        "fiscal_years": years,
        "considered_instruments": len(instruments),
        "pdfs_found": pdfs_found,
        "pdfs_missing": pdfs_missing,
        "skipped_existing": skipped_existing,
        "reports_parsed": reports_parsed,
        "facts_extracted": facts_extracted,
        "facts_written": facts_written,
        "missing_pdfs": missing_pdfs,
        "errors": errors,
        "per_instrument": per_instrument,
        "network_requests": 0,
    }


def _resolve_local_shared_asset_access(storage: Any, research_db_path: Path) -> Any:
    existing = getattr(storage, "_announcement_asset_access", None)
    if existing is not None:
        return existing
    from research.announcement_assets import (
        AnnouncementAssetAccess,
        AnnouncementAssetConfig,
        AnnouncementAssetRepository,
        AnnouncementAssetService,
    )

    research_config = getattr(storage, "research_config", None)
    if research_config is None:
        from utils import config_manager

        research_config = config_manager.get_research_config() if hasattr(config_manager, "get_research_config") else None
    asset_config = AnnouncementAssetConfig.from_research_config(
        research_config,
        project_root=Path.cwd(),
    )
    repository = AnnouncementAssetRepository(research_db_path)
    service = AnnouncementAssetService(
        repository=repository,
        config=asset_config,
        acquisition_service=None,
        attachment_retriever=None,
    )
    return AnnouncementAssetAccess(
        repository=repository,
        config=asset_config,
        service=service,
    )


def run_financial_regulatory_local_sync(
    *,
    storage: Any | None = None,
    shared_asset_access: Any | None = None,
    db_ops: Any | None = None,
    research_db_path: Optional[Path | str] = None,
    sectors: Sequence[str] = ("bank", "insurance"),
    fiscal_years: Optional[Sequence[int]] = None,
    exchanges: Sequence[str] = ("SSE", "SZSE", "BSE"),
    instrument_ids: Optional[Sequence[str]] = None,
    write: bool = True,
    repair_existing: bool = False,
    include_brokers: bool = True,
    tier: str = "hot",
    broker_quarters: int = 8,
) -> Dict[str, Any]:
    """Run local-only bank, insurance, and optional shared-asset broker regulatory sync."""
    resolved_research_db = _resolve_research_db_path(research_db_path)
    active_storage = storage
    if active_storage is None:
        from data_manager import data_manager

        active_storage = getattr(data_manager, "research_storage", None)
        if active_storage is None:
            from research.storage import ResearchStorageManager

            active_storage = ResearchStorageManager(data_manager.research_config)
            active_storage.initialize()
    active_access = shared_asset_access or _resolve_local_shared_asset_access(
        active_storage, resolved_research_db
    )

    bank_insurer_result = run_financial_regulatory_backfill(
        storage=active_storage,
        shared_asset_access=active_access,
        research_db_path=resolved_research_db,
        sectors=sectors,
        fiscal_years=fiscal_years,
        exchanges=exchanges,
        instrument_ids=instrument_ids,
        write=write,
        repair_existing=repair_existing,
        tier=tier,
    )

    broker_result: Dict[str, Any] = {"status": "skipped"}
    if include_brokers:
        active_db_ops = db_ops
        if active_db_ops is None:
            try:
                from data_manager import data_manager

                active_db_ops = data_manager.db_ops
            except Exception:
                active_db_ops = None
        if active_db_ops is None:
            broker_result = {"status": "unavailable", "reason": "db_ops_unavailable"}
        else:
            from research.broker_risk_control import (
                BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
            )
            from research.broker_risk_control_backfill import (
                run_broker_risk_control_backfill,
            )

            broker_result = run_broker_risk_control_backfill(
                db_ops=active_db_ops,
                storage=active_storage,
                exchanges=exchanges,
                as_of_date=date.today().isoformat(),
                end_date=None,
                quarters=broker_quarters,
                limit_instruments=0,
                instrument_ids=instrument_ids,
                write=write,
                source_profile=BROKER_ANNUAL_REPORT_RISK_CONTROL_SOURCE_PROFILE,
                include_standalone_supplement=False,
                repair_existing=repair_existing,
                shared_asset_access=active_access,
                tier=tier,
            )

    overall_status = "success"
    if bank_insurer_result.get("status") == "partial" or broker_result.get("status") in {"partial", "failed"}:
        overall_status = "partial"
    return {
        "status": overall_status,
        "dry_run": not write,
        "bank_insurance": bank_insurer_result,
        "brokers": broker_result,
        "facts_written": int(bank_insurer_result.get("facts_written") or 0)
        + int((broker_result.get("backfill") or broker_result).get("facts_written") or 0),
        "network_requests": 0,
    }


__all__ = [
    "run_financial_regulatory_backfill",
    "run_financial_regulatory_local_sync",
]
