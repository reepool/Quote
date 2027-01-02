"""Deterministic offline bridge from Phase 1 V3 company profiles to company_commodity_exposures."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from research.knowledge.company_profile_adapter import (
    COMMON_CORE_NAMESPACE,
    CompanyProfileKnowledgeAdapter,
)
from utils.date_utils import get_shanghai_time

BRIDGE_POLICY_VERSION = "v3_profile_commodity_bridge.v1"
WATERMARK_DATASET = "company_commodity_exposures_v3_bridge"
_COMPLETED_REVIEW_STATUSES = ("completed", "completed_with_open_findings")
_REVENUE_ELEMENTS = frozenset(
    {"products_services", "business_structure", "scale_and_mix", "revenue_model"}
)
_COST_ELEMENTS = frozenset({"operations_and_inputs"})
_COST_HINT_TOKENS = ("采购", "原材料", "原料", "耗用", "燃料动力", "外购", "成本占比", "主要原料")


@dataclass(frozen=True)
class CommodityRule:
    """Keyword-to-catalog mapping verified at runtime against futures.db."""

    canonical_commodity_id: str
    keywords: Tuple[str, ...]
    preferred_series_ids: Tuple[str, ...] = ()
    futures_instrument_ids: Tuple[str, ...] = ()


# Ordered from more specific to broader keywords per commodity group; every
# emitted series_id is strictly verified against active rows in futures.db.
_COMMODITY_RULES: Tuple[CommodityRule, ...] = (
    # Coal
    CommodityRule("COMMODITY.coal.thermal_coal", ("动力煤", "电煤", "商品煤", "原煤", "煤炭"), ("CMD.CN.COAL.THERMAL.SHANXI_BLEND_5500.NBS.TEN_DAY", "CMD.CN.COAL.PORT_PRICE.BSPI.CCTDA.WEEKLY"), ("CNF.ZC.CZCE", "CNF.TC.CZCE")),
    CommodityRule("COMMODITY.coal.coking_coal", ("炼焦煤", "主焦煤", "焦煤"), (), ("CNF.JM.DCE",)),
    CommodityRule("COMMODITY.coal.coke", ("焦炭", "冶金焦"), (), ("CNF.J.DCE",)),
    # Ferrous
    CommodityRule("COMMODITY.ferrous.iron_ore", ("铁矿石", "铁精粉", "铁矿"), (), ("CNF.I.DCE",)),
    CommodityRule("COMMODITY.ferrous.rebar", ("螺纹钢", "建筑钢材", "线材"), (), ("CNF.RB.SHFE", "CNF.WR.SHFE")),
    CommodityRule("COMMODITY.ferrous.hot_rolled_coil", ("热轧卷板", "热卷", "冷轧板卷", "钢材"), (), ("CNF.HC.SHFE",)),
    CommodityRule("COMMODITY.ferrous.stainless_steel", ("不锈钢",), (), ("CNF.SS.SHFE",)),
    CommodityRule("COMMODITY.ferrous.ferrosilicon", ("硅铁",), (), ("CNF.SF.CZCE",)),
    CommodityRule("COMMODITY.ferrous.silicomanganese", ("锰硅", "硅锰"), (), ("CNF.SM.CZCE",)),
    # Nonferrous & precious metals
    CommodityRule("COMMODITY.metal.copper", ("阴极铜", "电解铜", "精炼铜", "铜精矿", "铜材", "铜箔"), ("CMD.METAL.COPPER.LME3M.DAILY", "CMD.METAL.COPPER.IMF.FRED.MONTHLY"), ("CNF.CU.SHFE", "CNF.BC.INE")),
    CommodityRule("COMMODITY.metal.alumina", ("氧化铝",), (), ("CNF.AO.SHFE",)),
    CommodityRule("COMMODITY.metal.aluminum", ("电解铝", "原铝", "铝锭", "铝材", "铝箔", "铸造铝合金"), ("CMD.METAL.ALUMINIUM.LME3M.DAILY", "CMD.METAL.ALUMINUM.IMF.FRED.MONTHLY"), ("CNF.AL.SHFE", "CNF.AD.SHFE")),
    CommodityRule("COMMODITY.metal.zinc", ("锌精矿", "锌锭", "精锌", "电解锌"), ("CMD.METAL.ZINC.LME3M.DAILY",), ("CNF.ZN.SHFE",)),
    CommodityRule("COMMODITY.metal.lead", ("铅精矿", "铅锭", "电解铅", "精铅"), ("CMD.METAL.LEAD.LME3M.DAILY",), ("CNF.PB.SHFE",)),
    CommodityRule("COMMODITY.metal.nickel", ("电解镍", "硫酸镍", "镍铁", "红土镍", "精炼镍"), ("CMD.METAL.NICKEL.LME3M.DAILY",), ("CNF.NI.SHFE",)),
    CommodityRule("COMMODITY.metal.tin", ("锡锭", "精锡", "锡矿", "电解锡"), ("CMD.METAL.TIN.LME3M.DAILY",), ("CNF.SN.SHFE",)),
    CommodityRule("COMMODITY.precious.gold", ("黄金", "金矿", "合质金", "矿产金", "金条"), (), ("CNF.AU.SHFE",)),
    CommodityRule("COMMODITY.precious.silver", ("白银", "银锭", "矿产银"), (), ("CNF.AG.SHFE",)),
    # New energy materials
    CommodityRule("COMMODITY.new_energy.lithium_carbonate", ("碳酸锂",), (), ("CNF.LC.GFEX",)),
    CommodityRule("COMMODITY.new_energy.lithium_hydroxide", ("氢氧化锂",), ("CMD.CN.NEW_ENERGY.LITHIUM_HYDROXIDE.SPOT.100PPI.DAILY",), ("CNF.LI.GFEX",)),
    CommodityRule("COMMODITY.new_energy.industrial_silicon", ("工业硅", "金属硅"), (), ("CNF.SI.GFEX",)),
    CommodityRule("COMMODITY.new_energy.polysilicon", ("多晶硅",), (), ("CNF.PS.GFEX",)),
    # Energy & chemicals
    CommodityRule("COMMODITY.energy.crude_oil", ("原油", "石油开采", "海洋石油"), ("CMD.OIL.BRENT.SPOT.EIA.DAILY", "CMD.OIL.WTI.SPOT.EIA.DAILY"), ("CNF.SC.INE",)),
    CommodityRule("COMMODITY.energy.bitumen", ("石油沥青", "沥青"), ("CMD.CN.ENERGY.ASPHALT.SPOT.100PPI.DAILY",), ("CNF.BU.SHFE",)),
    CommodityRule("COMMODITY.energy.lpg", ("液化石油气", "LPG"), ("CMD.CN.ENERGY.LPG.SPOT.100PPI.DAILY",), ("CNF.PG.DCE",)),
    CommodityRule("COMMODITY.energy.fuel_oil", ("燃料油",), (), ("CNF.FU.SHFE", "CNF.LU.INE")),
    CommodityRule("COMMODITY.chemical.methanol", ("甲醇",), ("CMD.CN.CHEMICAL.METHANOL.SPOT.100PPI.DAILY",), ("CNF.MA.CZCE",)),
    CommodityRule("COMMODITY.chemical.pta", ("PTA", "精对苯二甲酸"), ("CMD.CN.CHEMICAL.PTA.SPOT.100PPI.DAILY",), ("CNF.TA.CZCE",)),
    CommodityRule("COMMODITY.chemical.paraxylene", ("对二甲苯",), (), ("CNF.PX.CZCE",)),
    CommodityRule("COMMODITY.chemical.ethylene_glycol", ("乙二醇", "MEG"), ("CMD.CN.CHEMICAL.ETHYLENE_GLYCOL.SPOT.100PPI.DAILY",), ("CNF.EG.DCE",)),
    CommodityRule("COMMODITY.chemical.pvc", ("聚氯乙烯", "PVC"), ("CMD.CN.CHEMICAL.PVC.SPOT.100PPI.DAILY",), ("CNF.V.DCE",)),
    CommodityRule("COMMODITY.polymer.polypropylene", ("聚丙烯",), ("CMD.CN.CHEMICAL.POLYPROPYLENE.SPOT.100PPI.DAILY",), ("CNF.PP.DCE",)),
    CommodityRule("COMMODITY.polymer.polyethylene", ("聚乙烯", "LLDPE"), (), ("CNF.L.DCE",)),
    CommodityRule("COMMODITY.chemical.styrene", ("苯乙烯",), ("CMD.CN.CHEMICAL.STYRENE.SPOT.100PPI.DAILY",), ("CNF.EB.DCE",)),
    CommodityRule("COMMODITY.chemical.pure_benzene", ("纯苯",), (), ("CNF.BZ.DCE",)),
    CommodityRule("COMMODITY.chemical.soda_ash", ("纯碱", "碳酸钠"), ("CMD.CN.CHEMICAL.SODA_ASH.SPOT.100PPI.DAILY",), ("CNF.SA.CZCE",)),
    CommodityRule("COMMODITY.chemical.caustic_soda", ("烧碱", "氢氧化钠", "离子膜碱"), ("CMD.CN.CHEMICAL.CAUSTIC_SODA.SPOT.100PPI.DAILY",), ("CNF.SH.CZCE",)),
    CommodityRule("COMMODITY.chemical.urea", ("尿素",), ("CMD.CN.CHEMICAL.UREA.SPOT.100PPI.DAILY", "CMD.FERTILIZER.UREA.WORLDBANK.MONTHLY"), ("CNF.UR.CZCE",)),
    CommodityRule("COMMODITY.fertilizer.phosphate", ("磷肥", "磷酸二铵", "磷矿石", "DAP"), ("CMD.FERTILIZER.DAP.WORLDBANK.MONTHLY", "CMD.FERTILIZER.PHOSPHATE_ROCK.WORLDBANK.MONTHLY")),
    CommodityRule("COMMODITY.fertilizer.potash", ("钾肥", "氯化钾"), ("CMD.FERTILIZER.POTASSIUM_CHLORIDE.WORLDBANK.MONTHLY",)),
    CommodityRule("COMMODITY.building.glass", ("浮法玻璃", "平板玻璃", "光伏玻璃", "建筑玻璃"), ("CMD.CN.BUILDING.GLASS.SPOT.100PPI.DAILY",), ("CNF.FG.CZCE",)),
    CommodityRule("COMMODITY.chemical.natural_rubber", ("天然橡胶", "顺丁橡胶", "丁二烯橡胶"), ("CMD.CN.CHEMICAL.NATURAL_RUBBER.SPOT.100PPI.DAILY", "CMD.AGRI.RUBBER_TSR20.WORLDBANK.MONTHLY"), ("CNF.RU.SHFE", "CNF.NR.INE", "CNF.BR.SHFE")),
    # Forestry & agriculture
    CommodityRule("COMMODITY.forestry.pulp", ("纸浆", "木浆", "针叶浆", "阔叶浆"), ("CMD.CN.FORESTRY.SOFTWOOD_PULP.SPOT.100PPI.DAILY",), ("CNF.SP.SHFE",)),
    CommodityRule("COMMODITY.forestry.corrugated_paper", ("瓦楞原纸", "瓦楞纸", "箱板纸"), ("CMD.CN.FORESTRY.CORRUGATED_BASE_PAPER.SPOT.100PPI.DAILY",), ("CNF.CM.SHFE",)),
    CommodityRule("COMMODITY.agri.live_hog", ("生猪", "商品猪", "肉猪", "育肥猪"), (), ("CNF.LH.DCE",)),
    CommodityRule("COMMODITY.agri.soybean", ("大豆", "黄豆"), ("CMD.AGRI.SOYBEANS.WORLDBANK.MONTHLY",), ("CNF.A.DCE", "CNF.B.DCE")),
    CommodityRule("COMMODITY.agri.soybean_meal", ("豆粕",), ("CMD.AGRI.SOYBEAN_MEAL.WORLDBANK.MONTHLY",), ("CNF.M.DCE",)),
    CommodityRule("COMMODITY.agri.soybean_oil", ("豆油",), ("CMD.AGRI.SOYBEAN_OIL.WORLDBANK.MONTHLY",), ("CNF.Y.DCE",)),
    CommodityRule("COMMODITY.agri.palm_oil", ("棕榈油",), ("CMD.AGRI.PALM_OIL.WORLDBANK.MONTHLY",), ("CNF.P.DCE",)),
    CommodityRule("COMMODITY.agri.sugar", ("白砂糖", "白糖", "食糖"), ("CMD.AGRI.SUGAR_WORLD.WORLDBANK.MONTHLY",), ("CNF.SR.CZCE",)),
    CommodityRule("COMMODITY.agri.cotton", ("棉花", "皮棉", "棉纱"), ("CMD.AGRI.COTTON_A_INDEX.WORLDBANK.MONTHLY",), ("CNF.CF.CZCE", "CNF.CY.CZCE")),
    CommodityRule("COMMODITY.agri.corn", ("玉米", "玉米淀粉"), ("CMD.AGRI.MAIZE.WORLDBANK.MONTHLY",), ("CNF.C.DCE", "CNF.CS.DCE")),
    CommodityRule("COMMODITY.agri.wheat", ("小麦",), ("CMD.AGRI.WHEAT_US_HRW.WORLDBANK.MONTHLY",), ("CNF.WH.CZCE", "CNF.PM.CZCE")),
)


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
        is not None
    )


def _resolve_db_path(path: Optional[Path | str], domain: str) -> Path:
    if path is not None:
        return Path(path)
    from utils import config_manager

    return Path(config_manager.get_database_path(domain))


def _load_futures_catalog(futures_db_path: Path) -> Tuple[set[str], set[str]]:
    """Return active (futures_instrument_ids, commodity_price_series_ids) from futures.db."""
    if not futures_db_path.is_file():
        return set(), set()
    conn = sqlite3.connect(f"file:{futures_db_path.resolve()}?mode=ro", uri=True)
    try:
        conn.execute("PRAGMA query_only=ON")
        futures_ids: set[str] = set()
        if _table_exists(conn, "futures_instruments"):
            for (fid,) in conn.execute(
                "SELECT instrument_id FROM futures_instruments WHERE active = 1"
            ).fetchall():
                futures_ids.add(str(fid))
        series_ids: set[str] = set()
        if _table_exists(conn, "commodity_price_series"):
            for (sid,) in conn.execute(
                "SELECT series_id FROM commodity_price_series WHERE active = 1"
            ).fetchall():
                series_ids.add(str(sid))
        return futures_ids, series_ids
    finally:
        conn.close()


def _resolve_catalog_series(
    rule: CommodityRule,
    active_futures: set[str],
    active_series: set[str],
) -> Optional[str]:
    for sid in rule.preferred_series_ids:
        if sid in active_series:
            return sid
    for fid in rule.futures_instrument_ids:
        if fid in active_futures:
            return fid
    return None


def _resolve_v3_json_path(corpus_root: Path, filename: str) -> Optional[Path]:
    if not filename:
        return None
    safe_name = Path(filename).name
    for candidate in (
        corpus_root / COMMON_CORE_NAMESPACE / safe_name,
        corpus_root / safe_name,
    ):
        if candidate.is_file():
            return candidate
    if "/" in filename:
        candidate = (corpus_root / filename).resolve()
        if corpus_root.resolve() in candidate.parents and candidate.is_file():
            return candidate
    return None


def _match_commodities_in_fact(
    text: str,
    element_key: str,
    verified_rules: Sequence[Tuple[CommodityRule, str]],
) -> List[Tuple[str, str, str, str, str]]:
    """Return list of (commodity_id, price_series_id, exposure_role, direction, keyword)."""
    if not text:
        return []
    is_cost = element_key in _COST_ELEMENTS or (
        element_key not in _REVENUE_ELEMENTS
        and any(tok in text for tok in _COST_HINT_TOKENS)
    )
    if element_key in _REVENUE_ELEMENTS and any(tok in text for tok in _COST_HINT_TOKENS):
        is_cost = True
    role = "cost" if is_cost else "revenue"
    direction = "negative" if is_cost else "positive"
    hits: List[Tuple[str, str, str, str, str]] = []
    seen_cid: set[str] = set()
    for rule, series_id in verified_rules:
        if rule.canonical_commodity_id in seen_cid:
            continue
        for kw in rule.keywords:
            if kw in text:
                seen_cid.add(rule.canonical_commodity_id)
                hits.append((rule.canonical_commodity_id, series_id, role, direction, kw))
                break
    return hits


def _read_watermark(rconn: sqlite3.Connection) -> Optional[Dict[str, Any]]:
    if not _table_exists(rconn, "data_change_log"):
        return None
    row = rconn.execute(
        "SELECT business_key_json FROM data_change_log "
        "WHERE domain = 'research' AND dataset = ? AND change_type = 'watermark' "
        "ORDER BY sequence_id DESC LIMIT 1",
        (WATERMARK_DATASET,),
    ).fetchone()
    if row is None:
        return None
    try:
        parsed = json.loads(str(row[0] or "{}"))
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        return None


def _write_watermark(
    rconn: sqlite3.Connection,
    *,
    index_mtime_ns: int,
    record_count: int,
    now_iso: str,
) -> None:
    if not _table_exists(rconn, "data_change_log"):
        return
    payload = {
        "index_mtime_ns": int(index_mtime_ns),
        "record_count": int(record_count),
        "bridge_version": BRIDGE_POLICY_VERSION,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    rconn.execute(
        "INSERT INTO data_change_log "
        "(domain, dataset, change_type, business_key_json, new_hash, source, source_mode, source_profile, changed_at) "
        "VALUES ('research', ?, 'watermark', ?, ?, 'company_profile_v3', 'local_index', ?, ?)",
        (
            WATERMARK_DATASET,
            encoded,
            hashlib.sha256(encoded.encode("utf-8")).hexdigest(),
            BRIDGE_POLICY_VERSION,
            now_iso,
        ),
    )


def _deterministic_id(prefix: str, *parts: str) -> str:
    material = "|".join(parts)
    return f"{prefix}{hashlib.sha256(material.encode('utf-8')).hexdigest()[:24]}"


def sync_company_commodity_exposures_from_v3(
    *,
    research_db_path: Optional[Path | str] = None,
    futures_db_path: Optional[Path | str] = None,
    corpus_root: Optional[Path | str] = None,
    skip_if_unchanged: bool = True,
    dry_run: bool = False,
    limit_profiles: Optional[int] = None,
    instrument_ids: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Derive and upsert company_commodity_exposures strictly offline from V3 profiles."""
    t0 = time.monotonic()
    rpath = _resolve_db_path(research_db_path, "research")
    fpath = _resolve_db_path(futures_db_path, "futures")
    adapter = CompanyProfileKnowledgeAdapter(corpus_root=corpus_root)
    index_path = adapter.index_path
    if not index_path.is_file():
        return {
            "status": "unavailable",
            "reason": "company_profile_index_not_found",
            "index_path": str(index_path),
            "network_requests": 0,
        }
    if not rpath.is_file():
        return {
            "status": "unavailable",
            "reason": "research_database_missing",
            "network_requests": 0,
        }

    active_futures, active_series = _load_futures_catalog(fpath)
    verified_rules: List[Tuple[CommodityRule, str]] = []
    for rule in _COMMODITY_RULES:
        resolved = _resolve_catalog_series(rule, active_futures, active_series)
        if resolved is not None:
            verified_rules.append((rule, resolved))
    if not verified_rules:
        return {
            "status": "unavailable",
            "reason": "futures_catalog_empty_or_missing",
            "network_requests": 0,
        }

    index_stat = index_path.stat()
    index_mtime_ns = int(index_stat.st_mtime_ns)

    iconn = sqlite3.connect(f"file:{index_path.resolve()}?mode=ro", uri=True)
    iconn.row_factory = sqlite3.Row
    try:
        iconn.execute("PRAGMA query_only=ON")
        total_completed = int(
            iconn.execute(
                "SELECT COUNT(*) FROM record_files WHERE review_status IN (?, ?)",
                _COMPLETED_REVIEW_STATUSES,
            ).fetchone()[0]
        )

        rconn = sqlite3.connect(str(rpath))
        rconn.row_factory = sqlite3.Row
        try:
            if not _table_exists(rconn, "company_commodity_exposures"):
                return {
                    "status": "unavailable",
                    "reason": "company_commodity_exposures_table_missing",
                    "network_requests": 0,
                }
            if skip_if_unchanged and not instrument_ids and limit_profiles is None:
                wm = _read_watermark(rconn)
                if (
                    wm
                    and int(wm.get("index_mtime_ns") or -1) == index_mtime_ns
                    and int(wm.get("record_count") or -1) == total_completed
                    and wm.get("bridge_version") == BRIDGE_POLICY_VERSION
                ):
                    return {
                        "status": "skipped_unchanged",
                        "index_mtime_ns": index_mtime_ns,
                        "record_count": total_completed,
                        "profiles_scanned": 0,
                        "exposures_written": 0,
                        "skipped_approved": 0,
                        "elapsed_ms": round((time.monotonic() - t0) * 1000.0, 2),
                        "network_requests": 0,
                    }

            clauses = ["review_status IN (?, ?)", "instrument_id IS NOT NULL", "report_period IS NOT NULL"]
            params: List[Any] = list(_COMPLETED_REVIEW_STATUSES)
            requested = [str(i).strip().upper() for i in (instrument_ids or []) if str(i).strip()]
            if requested:
                clauses.append("UPPER(instrument_id) IN (" + ",".join("?" for _ in requested) + ")")
                params.extend(requested)
            sql = (
                "SELECT filename, source_sha256, work_id, instrument_id, report_period, "
                "fiscal_year, published_at, effective_knowledge_date "
                "FROM record_files WHERE " + " AND ".join(clauses) +
                " ORDER BY UPPER(instrument_id), COALESCE(report_period, '') DESC, "
                "COALESCE(effective_knowledge_date, '') DESC, is_review_recovery DESC, is_enrichment DESC"
            )
            profile_rows = iconn.execute(sql, params).fetchall()

            # Keep latest completed record per (instrument_id, report_period).
            selected: List[sqlite3.Row] = []
            seen_key: set[Tuple[str, str]] = set()
            for prow in profile_rows:
                key = (str(prow["instrument_id"]).upper(), str(prow["report_period"])[:10])
                if key in seen_key:
                    continue
                seen_key.add(key)
                selected.append(prow)
                if limit_profiles is not None and len(selected) >= int(limit_profiles):
                    break

            approved_keys = {
                (
                    str(r["instrument_id"]).upper(),
                    str(r["report_period"])[:10],
                    str(r["commodity_id"]),
                    str(r["exposure_role"]),
                )
                for r in rconn.execute(
                    "SELECT instrument_id, report_period, commodity_id, exposure_role "
                    "FROM company_commodity_exposures WHERE review_status = 'approved'"
                ).fetchall()
            }
            has_evidence_table = _table_exists(rconn, "business_profile_evidence")
            now_iso = get_shanghai_time().isoformat()

            profiles_scanned = 0
            profiles_missing_file = 0
            profiles_matched = 0
            exposures_matched = 0
            exposures_written = 0
            skipped_approved = 0
            evidence_rows: List[Tuple[Any, ...]] = []
            exposure_rows: List[Tuple[Any, ...]] = []

            for prow in selected:
                json_path = _resolve_v3_json_path(adapter.corpus_root, str(prow["filename"] or ""))
                if json_path is None:
                    profiles_missing_file += 1
                    continue
                try:
                    raw = json.loads(json_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    profiles_missing_file += 1
                    continue
                profiles_scanned += 1
                inst_id = str(prow["instrument_id"]).upper()
                report_period = str(prow["report_period"])[:10]
                eff_date = str(
                    prow["effective_knowledge_date"] or prow["published_at"] or report_period
                )[:10]
                work_id = str(prow["work_id"] or prow["filename"])
                doc_hash = str(prow["source_sha256"] or hashlib.sha256(work_id.encode("utf-8")).hexdigest())

                elements = (raw.get("workpaper") or {}).get("elements") or {}
                if not isinstance(elements, Mapping):
                    continue

                aggregated: Dict[Tuple[str, str], Dict[str, Any]] = {}
                for elem_key, block in elements.items():
                    if elem_key not in (_REVENUE_ELEMENTS | _COST_ELEMENTS) or not isinstance(block, Mapping):
                        continue
                    for fact in block.get("facts") or ():
                        if not isinstance(fact, Mapping):
                            continue
                        text = str(fact.get("text") or "").strip()
                        if not text:
                            continue
                        fact_id = str(fact.get("fact_id") or "")
                        for cid, sid, role, direction, kw in _match_commodities_in_fact(
                            text, str(elem_key), verified_rules
                        ):
                            agg_key = (cid, role)
                            entry = aggregated.get(agg_key)
                            if entry is None:
                                aggregated[agg_key] = {
                                    "commodity_id": cid,
                                    "price_series_id": sid,
                                    "exposure_role": role,
                                    "direction": direction,
                                    "keywords": [kw],
                                    "elements": [str(elem_key)],
                                    "fact_ids": [fact_id] if fact_id else [],
                                    "mention_count": 1,
                                }
                            else:
                                entry["mention_count"] += 1
                                if kw not in entry["keywords"]:
                                    entry["keywords"].append(kw)
                                if str(elem_key) not in entry["elements"]:
                                    entry["elements"].append(str(elem_key))
                                if fact_id and fact_id not in entry["fact_ids"]:
                                    entry["fact_ids"].append(fact_id)

                if not aggregated:
                    continue
                profiles_matched += 1
                evidence_id = _deterministic_id("bp-evidence-v3-", work_id, inst_id, report_period)
                need_evidence = False
                for agg in aggregated.values():
                    exposures_matched += 1
                    protect_key = (inst_id, report_period, agg["commodity_id"], agg["exposure_role"])
                    if protect_key in approved_keys:
                        skipped_approved += 1
                        continue
                    need_evidence = True
                    exposure_id = _deterministic_id(
                        "v3-ce-", inst_id, report_period, agg["commodity_id"], agg["exposure_role"]
                    )
                    meta = {
                        "work_id": work_id,
                        "source_file": str(prow["filename"]),
                        "matched_keywords": agg["keywords"],
                        "matched_elements": agg["elements"],
                        "mention_count": agg["mention_count"],
                        "bridge_policy_version": BRIDGE_POLICY_VERSION,
                    }
                    meta_json = json.dumps(meta, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                    lineage_hash = hashlib.sha256(
                        f"{exposure_id}|{doc_hash}|{agg['price_series_id']}|{eff_date}".encode("utf-8")
                    ).hexdigest()
                    confidence = min(0.85, 0.6 + 0.05 * min(agg["mention_count"], 5))
                    exposure_rows.append(
                        (
                            exposure_id,
                            inst_id,
                            report_period,
                            "company",
                            inst_id,
                            agg["commodity_id"],
                            agg["exposure_role"],
                            agg["direction"],
                            "disclosed" if agg["mention_count"] >= 2 else "mentioned",
                            BRIDGE_POLICY_VERSION,
                            agg["price_series_id"],
                            0,
                            evidence_id,
                            eff_date,
                            confidence,
                            "derived_from_v3_profile",
                            report_period,
                            1,
                            lineage_hash,
                            meta_json,
                            now_iso,
                            now_iso,
                            eff_date,
                            json.dumps(agg["fact_ids"][:20], ensure_ascii=False),
                            BRIDGE_POLICY_VERSION,
                        )
                    )
                if need_evidence and has_evidence_table:
                    ev_text_hash = hashlib.sha256(
                        f"{work_id}|{doc_hash}|{report_period}".encode("utf-8")
                    ).hexdigest()
                    evidence_rows.append(
                        (
                            evidence_id,
                            inst_id,
                            work_id,
                            "cninfo",
                            "official_filing",
                            "annual_report",
                            f"{prow['fiscal_year'] or report_period[:4]}年年度报告(V3)",
                            doc_hash,
                            report_period,
                            str(prow["published_at"] or eff_date)[:10],
                            eff_date,
                            "actual",
                            ev_text_hash,
                            "v3_profile_commodity_bridge",
                            BRIDGE_POLICY_VERSION,
                            0.8,
                            "derived_from_v3_profile",
                            json.dumps({"filename": str(prow["filename"])}, ensure_ascii=False),
                            now_iso,
                            now_iso,
                        )
                    )

            if not dry_run:
                if has_evidence_table and evidence_rows:
                    rconn.executemany(
                        "INSERT OR IGNORE INTO business_profile_evidence ("
                        "evidence_id, instrument_id, source_document_id, source_institution, "
                        "source_tier, document_type, title, document_hash, report_period, "
                        "publish_date, data_available_date, availability_quality, "
                        "evidence_text_hash, extraction_method, parser_version, confidence, "
                        "review_status, metadata_json, created_at, updated_at"
                        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        evidence_rows,
                    )
                if exposure_rows:
                    # Only upsert non-approved rows; existing approved rows were skipped above
                    # and are additionally guarded by the WHERE clause.
                    before = rconn.total_changes
                    rconn.executemany(
                        "INSERT INTO company_commodity_exposures ("
                        "exposure_id, instrument_id, report_period, scope_type, scope_id, "
                        "commodity_id, exposure_role, direction, materiality, mapping_basis, "
                        "price_series_id, lag_days_legacy_not_null, evidence_id, "
                        "data_available_date, confidence, review_status, effective_from, "
                        "version, lineage_hash, metadata_json, created_at, updated_at, "
                        "knowledge_from, fact_ids_json, build_policy_version"
                        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                        "ON CONFLICT(exposure_id) DO UPDATE SET "
                        "price_series_id = excluded.price_series_id, "
                        "data_available_date = excluded.data_available_date, "
                        "knowledge_from = excluded.knowledge_from, "
                        "confidence = excluded.confidence, "
                        "lineage_hash = excluded.lineage_hash, "
                        "metadata_json = excluded.metadata_json, "
                        "fact_ids_json = excluded.fact_ids_json, "
                        "updated_at = excluded.updated_at "
                        "WHERE company_commodity_exposures.review_status != 'approved'",
                        exposure_rows,
                    )
                    exposures_written = rconn.total_changes - before
                if not instrument_ids and limit_profiles is None:
                    _write_watermark(
                        rconn,
                        index_mtime_ns=index_mtime_ns,
                        record_count=total_completed,
                        now_iso=now_iso,
                    )
                rconn.commit()
            else:
                exposures_written = len(exposure_rows)

            return {
                "status": "dry_run" if dry_run else "success",
                "bridge_policy_version": BRIDGE_POLICY_VERSION,
                "index_mtime_ns": index_mtime_ns,
                "record_count": total_completed,
                "profiles_selected": len(selected),
                "profiles_scanned": profiles_scanned,
                "profiles_missing_file": profiles_missing_file,
                "profiles_matched": profiles_matched,
                "verified_rule_count": len(verified_rules),
                "exposures_matched": exposures_matched,
                "exposures_written": exposures_written,
                "skipped_approved": skipped_approved,
                "elapsed_ms": round((time.monotonic() - t0) * 1000.0, 2),
                "network_requests": 0,
            }
        finally:
            rconn.close()
    finally:
        iconn.close()


__all__ = [
    "BRIDGE_POLICY_VERSION",
    "WATERMARK_DATASET",
    "sync_company_commodity_exposures_from_v3",
]
