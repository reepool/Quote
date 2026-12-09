"""6.HL1 metadata-only S3 prospective-100 selection, deduplication, and source hash verification.

Run via:
  bash /home/python/Quote/scripts/quote_dev_env.sh \
    /home/python/miniconda3/envs/Quote/bin/python prepare_s3_sources.py

Reads only local database metadata, file paths, historical identity indexes, and PDF byte
SHA256 digests. Never reads PDF semantic content, never calls any model, never touches the
network, and never mutates any database or source PDF.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO = Path("/home/python/Quote")
HERE = Path(__file__).resolve().parent
BAK = REPO / "data/QuoteBak"
KNOWLEDGE_CUTOFF = "2026-12-09"
CODE_RE = re.compile(r"\b\d{6}\.(?:SH|SZ|BJ)\b")
NETWORK_ATTEMPTS: list[str] = []

# Pre-declared strictly unseen fixed-100 primary cohort + 24 ordered reserves (6 per stratum).
SELECTION_PLAN: dict[str, dict[str, Any]] = {
    "manufacturing": {
        "quota": 30,
        "primary": [
            "000528.SZ",  # 柳工 - 机械设备/工程机械 (Wave 1)
            "920139.BJ",  # 华岭股份 - 电子/半导体 (Wave 1)
            "600835.SH",  # 上海机电 - 机械设备/专用设备
            "000021.SZ",  # 深科技 - 电子/消费电子
            "600885.SH",  # 宏发股份 - 电力设备/电网设备
            "000682.SZ",  # 东方电子 - 电力设备/电网设备
            "002601.SZ",  # 龙佰集团 - 基础化工/化学原料
            "920077.BJ",  # 吉林碳谷 - 基础化工/化学纤维
            "000559.SZ",  # 万向钱潮 - 汽车/汽车零部件
            "920146.BJ",  # 华阳变速 - 汽车/汽车零部件
            "000513.SZ",  # 丽珠集团 - 医药生物/化学制药
            "920166.BJ",  # 海圣医疗 - 医药生物/医疗器械
            "002014.SZ",  # 永新股份 - 轻工制造/包装印刷
            "600567.SH",  # 山鹰国际 - 轻工制造/造纸
            "600259.SH",  # 中稀有色 - 有色金属/小金属
            "000657.SZ",  # 中钨高新 - 有色金属/小金属
            "600879.SH",  # 航天电子 - 国防军工/航天装备Ⅱ
            "000738.SZ",  # 航发控制 - 国防军工/航空装备Ⅱ
            "000541.SZ",  # 佛山照明 - 家用电器/照明设备Ⅱ
            "920339.BJ",  # 恒太照明 - 家用电器/照明设备Ⅱ
            "600801.SH",  # 华新建材 - 建筑材料/水泥
            "000786.SZ",  # 北新建材 - 建筑材料/装修建材
            "600600.SH",  # 青岛啤酒 - 食品饮料/非白酒
            "920429.BJ",  # 康比特 - 食品饮料/食品加工
            "002003.SZ",  # 伟星股份 - 纺织服饰/纺织制造
            "600612.SH",  # 老凤祥 - 纺织服饰/饰品
            "600282.SH",  # 南钢股份 - 钢铁/特钢Ⅱ
            "000708.SZ",  # 中信特钢 - 钢铁/特钢Ⅱ
            "600315.SH",  # 上海家化 - 美容护理/化妆品
            "920982.BJ",  # 锦波生物 - 美容护理/医疗美容
        ],
        "reserves": [
            "600703.SH",  # 三安光电 - 电子/光学光电子
            "000680.SZ",  # 山推股份 - 机械设备/工程机械
            "920080.BJ",  # 奥美森 - 机械设备/专用设备
            "600618.SH",  # 氯碱化工 - 基础化工/化学原料
            "000999.SZ",  # 华润三九 - 医药生物/中药Ⅱ
            "920100.BJ",  # 三协电机 - 电力设备/电机Ⅱ
        ],
    },
    "services": {
        "quota": 30,
        "primary": [
            "600845.SH",  # 宝信软件 - 计算机/IT服务Ⅱ (Wave 1)
            "920571.BJ",  # 国航远洋 - 交通运输/航运港口 (Wave 1)
            "000555.SZ",  # 神州信息 - 计算机/IT服务Ⅱ
            "000948.SZ",  # 南天信息 - 计算机/软件开发
            "920116.BJ",  # 星图测控 - 计算机/IT服务Ⅱ
            "001872.SZ",  # 招商港口 - 交通运输/航运港口
            "600897.SH",  # 厦门空港 - 交通运输/航空机场
            "600834.SH",  # 申通地铁 - 交通运输/铁路公路
            "600694.SH",  # 大商股份 - 商贸零售/一般零售
            "000501.SZ",  # 武商集团 - 商贸零售/一般零售
            "000061.SZ",  # 农产品 - 商贸零售/一般零售
            "600874.SH",  # 创业环保 - 环保/环境治理
            "000598.SZ",  # 兴蓉环境 - 环保/环境治理
            "920263.BJ",  # 中航泰达 - 环保/环境治理
            "600637.SH",  # 东方明珠 - 传媒/电视广播Ⅱ
            "000719.SZ",  # 中原传媒 - 传媒/出版
            "920021.BJ",  # 流金科技 - 传媒/电视广播Ⅱ
            "600662.SH",  # 外服控股 - 社会服务/专业服务
            "000888.SZ",  # 峨眉山Ａ - 社会服务/旅游及景区
            "920160.BJ",  # 北矿检测 - 社会服务/专业服务
            "600498.SH",  # 烽火通信 - 通信/通信设备
            "002115.SZ",  # 三维通信 - 通信/通信服务
            "920924.BJ",  # 广脉科技 - 通信/通信服务
            "600629.SH",  # 华建集团 - 建筑装饰/工程咨询服务Ⅱ
            "000498.SZ",  # 山东路桥 - 建筑装饰/基础建设
            "920892.BJ",  # 广咨国际 - 建筑装饰/工程咨询服务Ⅱ
            "600674.SH",  # 川投能源 - 公用事业/电力
            "000591.SZ",  # 太阳能 - 公用事业/电力
            "002299.SZ",  # 圣农发展 - 农林牧渔/养殖业
            "001914.SZ",  # 招商积余 - 房地产/房地产服务
        ],
        "reserves": [
            "600850.SH",  # 电科数字 - 计算机/IT服务Ⅱ
            "000516.SZ",  # 国际医学 - 医药生物/医疗服务
            "920753.BJ",  # 天纺标 - 社会服务/专业服务
            "600861.SH",  # 北京人力 - 社会服务/专业服务
            "000681.SZ",  # 视觉中国 - 传媒/数字媒体
            "920088.BJ",  # 科力股份 - 石油石化/油服工程
        ],
    },
    "financial": {
        "quota": 20,
        "primary": [
            "601939.SH",  # 建设银行 - 银行/国有大型银行Ⅱ (Wave 1)
            "601901.SH",  # 方正证券 - 非银金融/证券Ⅱ (Wave 1)
            "601658.SH",  # 邮储银行 - 银行/国有大型银行Ⅱ
            "601998.SH",  # 中信银行 - 银行/股份制银行Ⅱ
            "601077.SH",  # 渝农商行 - 银行/农商行Ⅱ
            "600908.SH",  # 无锡银行 - 银行/农商行Ⅱ
            "603323.SH",  # 苏农银行 - 银行/农商行Ⅱ
            "601456.SH",  # 国联民生 - 非银金融/证券Ⅱ
            "601696.SH",  # 中银证券 - 非银金融/证券Ⅱ
            "601375.SH",  # 中原证券 - 非银金融/证券Ⅱ
            "601236.SH",  # 红塔证券 - 非银金融/证券Ⅱ
            "601162.SH",  # 天风证券 - 非银金融/证券Ⅱ
            "601099.SH",  # 太平洋 - 非银金融/证券Ⅱ
            "600061.SH",  # 国投资本 - 非银金融/证券Ⅱ
            "600927.SH",  # 永安期货 - 非银金融/多元金融
            "603093.SH",  # 南华期货 - 非银金融/多元金融
            "002961.SZ",  # 瑞达期货 - 非银金融/多元金融
            "600816.SH",  # 建元信托 - 非银金融/多元金融
            "000987.SZ",  # 越秀资本 - 非银金融/多元金融
            "000415.SZ",  # 渤海租赁 - 非银金融/多元金融 (pre-run reserve replacement for 300773.SZ 0/209 native-text PDF)
        ],
        "reserves": [
            "600621.SH",  # 华鑫股份 - 非银金融/证券Ⅱ
            "600095.SH",  # 湘财股份 - 非银金融/证券Ⅱ
            "000712.SZ",  # 锦龙股份 - 非银金融/证券Ⅱ
            "600517.SH",  # 国网英大 - 非银金融/多元金融
            "600643.SH",  # 爱建集团 - 非银金融/多元金融
            "600830.SH",  # 香溢融通 - 非银金融/多元金融
        ],
    },
    "multiple_businesses": {
        "quota": 20,
        "primary": [
            "600710.SH",  # 苏美达 - 商贸零售/供应链+产业链双主业 (Wave 1)
            "000032.SZ",  # 深桑达Ａ - 建筑装饰/高科技产业工程+数字信息双主业 (Wave 1)
            "600642.SH",  # 申能股份 - 公用事业/电力+油气+新能源+金融投资
            "600649.SH",  # 城投控股 - 房地产/地产开发+运营+投资管理
            "600667.SH",  # 太极实业 - 建筑装饰/半导体封测+工程技术服务+光伏
            "601992.SH",  # 金隅集团 - 建筑材料/绿色建材+地产开发+物业运营
            "600668.SH",  # 尖峰集团 - 建筑材料/水泥建材+医药健康双主业
            "601216.SH",  # 君正集团 - 基础化工/能源化工+化工物流双主业
            "002128.SZ",  # 电投能源 - 煤炭/煤炭+电解铝+火电新能源三主业
            "000685.SZ",  # 中山公用 - 环保/环保水务+固废+新能源+金融投资
            "000900.SZ",  # 现代投资 - 交通运输/高速公路+金融服务+环保+贸易
            "000828.SZ",  # 东莞控股 - 交通运输/高速公路+新能源充换电+金融投资
            "000529.SZ",  # 广弘控股 - 食品饮料/食品冷链+畜禽养殖+教育出版发行
            "000048.SZ",  # 京基智农 - 农林牧渔/现代农业养殖+房地产开发
            "000419.SZ",  # 通程控股 - 商贸零售/商业零售+综合金融投资+酒店旅游
            "000551.SZ",  # 创元科技 - 环保/洁净环保设备+高压瓷绝缘子+精密轴承
            "000829.SZ",  # 天音控股 - 商贸零售/智能终端分销+彩票+电商+移动转售
            "000703.SZ",  # 恒逸石化 - 石油石化/炼化+PTA/聚酯化纤+供应链服务
            "000065.SZ",  # 北方国际 - 建筑装饰/国际工程承包+货运物流+金属包装+电力运营
            "002497.SZ",  # 雅化集团 - 基础化工/民爆+锂盐双主业
        ],
        "reserves": [
            "600575.SH",  # 淮河能源 - 公用事业/电力+铁路运输+煤炭贸易
            "000723.SZ",  # 美锦能源 - 煤炭/煤炭+焦化+氢能
            "600167.SH",  # 联美控股 - 公用事业/清洁供热+高铁数字媒体双主业
            "000815.SZ",  # 美利云 - 计算机/造纸+数据中心云计算+光伏发电
            "600839.SH",  # 四川长虹 - 家用电器/智能家电+ICT综合服务+通用设备制造
            "000548.SZ",  # 湖南投资 - 交通运输/路桥收费+酒店+物业+资产经营
        ],
    },
}

FINANCIAL_SUBTYPES: dict[str, str] = {
    "601939.SH": "bank",
    "601658.SH": "bank",
    "601998.SH": "bank",
    "601077.SH": "bank",
    "600908.SH": "bank",
    "603323.SH": "bank",
    "601901.SH": "securities",
    "601456.SH": "securities",
    "601696.SH": "securities",
    "601375.SH": "securities",
    "601236.SH": "securities",
    "601162.SH": "securities",
    "601099.SH": "securities",
    "600061.SH": "securities",
    "600621.SH": "securities",
    "600095.SH": "securities",
    "000712.SZ": "securities",
    "600927.SH": "diversified_financial",
    "603093.SH": "diversified_financial",
    "002961.SZ": "diversified_financial",
    "600816.SH": "diversified_financial",
    "000987.SZ": "diversified_financial",
    "000415.SZ": "diversified_financial",
    "600517.SH": "diversified_financial",
    "600643.SH": "diversified_financial",
    "600830.SH": "diversified_financial",
}

INSURANCE_AUDIT_IDS: tuple[str, ...] = (
    "601318.SH",
    "601319.SH",
    "601336.SH",
    "601601.SH",
    "601628.SH",
    "000627.SZ",
)

PROFILE_DB_TABLES: tuple[str, ...] = (
    "business_profile_evidence",
    "business_profile_exceptions",
    "business_profile_publication_manifests",
    "business_profile_readiness_blockers",
    "business_profile_review_audit",
    "business_profile_semantic_artifacts",
    "business_profile_semantic_runs",
    "business_profile_work_items",
    "company_business_profile_events",
    "company_business_profile_regimes",
    "company_profiles",
)


def offline_audit_hook(event: str, _args: Any) -> None:
    if event in {"socket.getaddrinfo", "socket.connect", "socket.connect_ex", "socket.sendto"}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError(f"6.HL1 source preparation forbids network: {event}")


def verify_environment() -> None:
    for key in ("TMPDIR", "TMP", "TEMP", "SQLITE_TMPDIR"):
        if Path(os.environ.get(key, "")).resolve() != BAK.resolve():
            raise RuntimeError(f"Source scripts/quote_dev_env.sh before execution ({key} mismatch)")


def sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def open_readonly_db(name: str) -> sqlite3.Connection:
    conn = sqlite3.connect((REPO / "data" / name).as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def scan_historical_identities(target_ids: set[str]) -> tuple[dict[str, list[str]], dict[str, int]]:
    """Scan openspec/, data/research/, and data/checkpoints/ (content + filenames) for code mentions."""
    hits: dict[str, set[str]] = {code: set() for code in target_ids}
    all_seen_by_root: dict[str, set[str]] = defaultdict(set)
    self_dir = HERE.parent.resolve()
    allowed_suffixes = {".json", ".md", ".py", ".txt", ".csv", ".yaml", ".yml"}
    for root_rel in ("openspec", "data/research", "data/checkpoints"):
        root_dir = REPO / root_rel
        if not root_dir.exists():
            continue
        for path in root_dir.rglob("*"):
            resolved = path.resolve()
            if resolved.is_relative_to(self_dir):
                continue
            rel_str = str(path.relative_to(REPO))
            name_codes = set(CODE_RE.findall(rel_str))
            if name_codes:
                all_seen_by_root[root_rel].update(name_codes)
                for code in name_codes & target_ids:
                    hits[code].add(f"{rel_str}#filename")
            if not path.is_file() or path.suffix.lower() not in allowed_suffixes:
                continue
            try:
                if path.stat().st_size > 20 * 1024 * 1024:
                    continue
                text = path.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            codes = set(CODE_RE.findall(text))
            all_seen_by_root[root_rel].update(codes)
            matched = codes & target_ids
            if matched:
                for code in matched:
                    hits[code].add(rel_str)
    counts = {root_rel: len(codes) for root_rel, codes in all_seen_by_root.items()}
    counts["union_files"] = len(set().union(*all_seen_by_root.values())) if all_seen_by_root else 0
    return {code: sorted(paths) for code, paths in hits.items()}, counts


def build_interleaved_order() -> list[str]:
    """Build deterministic order: Wave 1 (first 8) has 2 per stratum, then round-robin remaining 92."""
    group_names = ("manufacturing", "services", "financial", "multiple_businesses")
    queues = {g: list(SELECTION_PLAN[g]["primary"]) for g in group_names}
    order: list[str] = []
    # First 8 entries (Wave 1 gate): 2 manufacturing, 2 services, 2 financial (1 bank + 1 securities), 2 multiple_businesses
    for g in group_names:
        order.extend(queues[g][:2])
        queues[g] = queues[g][2:]
    # Round-robin remaining 92 so every 20-company checkpoint spans all 4 strata
    while any(queues.values()):
        for g in group_names:
            if queues[g]:
                order.append(queues[g].pop(0))
    return order


def load_company_record(
    research: sqlite3.Connection,
    quotes: sqlite3.Connection,
    instrument_id: str,
    group: str,
    role: str,
    reserve_rank: int | None = None,
) -> dict[str, Any]:
    sec_row = quotes.execute(
        "SELECT instrument_id, name, exchange, industry, status, is_active, listed_date, delisted_date, source_symbol "
        "FROM instruments WHERE instrument_id = ?",
        (instrument_id,),
    ).fetchone()
    if sec_row is None:
        raise ValueError(f"Instrument missing from quotes.db: {instrument_id}")
    security = dict(sec_row)
    if not security["is_active"] or security["delisted_date"]:
        raise ValueError(f"Instrument inactive or delisted: {instrument_id}")
    if "ST" in (security["name"] or "").upper() or "退" in (security["name"] or ""):
        raise ValueError(f"Instrument is ST/delisting-risk: {instrument_id}")

    src_row = research.execute(
        "SELECT e.asset_id, e.instrument_id, e.fiscal_year, e.report_period, "
        "e.announcement_id, e.attachment_id, e.version_id, e.content_hash, e.source, "
        "e.source_announcement_id, e.published_at, e.variant, e.is_full_report, "
        "e.decision_state, e.availability, e.visibility_state, b.canonical_path, "
        "b.content_length, b.integrity_status, b.signature_status, b.first_available_at "
        "FROM effective_annual_reports e "
        "JOIN official_document_blobs b ON b.content_hash = e.content_hash "
        "WHERE e.instrument_id = ? AND e.fiscal_year = 2025 "
        "AND e.document_family = 'annual_report' AND e.visibility_state = 'production' "
        "ORDER BY e.published_at DESC LIMIT 1",
        (instrument_id,),
    ).fetchone()
    if src_row is None:
        raise ValueError(f"No effective 2025 annual report in research.db: {instrument_id}")
    source = dict(src_row)
    if not (
        source["is_full_report"] == 1
        and source["availability"] == "local_valid"
        and source["integrity_status"] == "valid"
        and source["signature_status"] == "valid_pdf"
    ):
        raise ValueError(f"Invalid 2025 annual report status for {instrument_id}: {source}")

    pdf_path = Path(source["canonical_path"])
    if not pdf_path.is_file():
        raise FileNotFoundError(f"Local PDF missing: {pdf_path}")
    actual_sha256 = sha256_file(pdf_path)
    if actual_sha256 != source["content_hash"]:
        raise ValueError(f"PDF SHA256 mismatch for {instrument_id}: {actual_sha256} != {source['content_hash']}")

    obs_row = research.execute(
        "SELECT version_id, version_available_at, available_time_source, "
        "available_time_precision, retrieval_status, integrity_status, "
        "observed_at, content_hash FROM official_attachment_versions WHERE version_id = ?",
        (source["version_id"],),
    ).fetchone()
    observation = dict(obs_row) if obs_row is not None else None

    industries = [
        dict(r)
        for r in research.execute(
            "SELECT taxonomy_system, taxonomy_version, industry_name, industry_level, "
            "sw_l1_code, sw_l1_name, sw_l2_name, data_as_of, row_hash "
            "FROM industry_memberships WHERE instrument_id = ? ORDER BY industry_level",
            (instrument_id,),
        )
    ]

    existing_native = []
    derived_dir = pdf_path.parent / "derived"
    if derived_dir.exists():
        for path in sorted(derived_dir.glob(f"*/{actual_sha256}_*.json.gz")):
            if "pdfium_recovery" in path.parent.name or "native" in path.parent.name:
                existing_native.append(
                    {
                        "path": str(path),
                        "sha256": sha256_file(path),
                        "owner_version": path.parent.name,
                    }
                )

    entry: dict[str, Any] = {
        **security,
        "exchange": instrument_id.split(".")[1],
        "group": group,
        "role": role,
        "group_status": (
            "planning_only_A_source_confirmation_pending"
            if group == "multiple_businesses"
            else "metadata_assigned_ready_for_A_review"
        ),
        "qualification_status": "strictly_unseen_verified_local_metadata",
        "qualification_evidence": f"qualification.json#/checks/{instrument_id}",
        "asset_id": source["asset_id"],
        "report_id": source["asset_id"],
        "published_at": source["published_at"],
        "canonical_path": str(pdf_path),
        "source_pdf": str(pdf_path),
        "content_hash": actual_sha256,
        "document_version": actual_sha256,
        "pdf_sha256_verified": True,
        "source": source,
        "source_observation": observation,
        "industry_metadata": industries,
        "sw_l1_name": next((m["sw_l1_name"] for m in industries if m.get("sw_l1_name")), None),
        "sw_l2_name": next((m["sw_l2_name"] for m in industries if m.get("sw_l2_name")), None),
        "existing_native_cache": existing_native,
    }
    if reserve_rank is not None:
        entry["reserve_rank"] = reserve_rank
    if group == "financial":
        entry["financial_subtype"] = FINANCIAL_SUBTYPES[instrument_id]
    return entry


def build_artifacts() -> tuple[dict[str, Any], dict[str, Any]]:
    primary_ids: list[str] = []
    reserve_ids: list[str] = []
    group_by_id: dict[str, str] = {}
    for group, cfg in SELECTION_PLAN.items():
        if len(cfg["primary"]) != cfg["quota"]:
            raise ValueError(f"Primary quota mismatch for {group}")
        if len(cfg["reserves"]) < 6:
            raise ValueError(f"Reserve quota (<6) for {group}")
        primary_ids.extend(cfg["primary"])
        reserve_ids.extend(cfg["reserves"])
        for code in cfg["primary"]:
            group_by_id[code] = group

    all_selected = primary_ids + reserve_ids
    if len(set(all_selected)) != len(all_selected):
        raise ValueError("Duplicate instrument_id across primary/reserves")

    bqual_path = (
        REPO
        / "openspec/changes/restore-company-profile-llm-led-generalization"
        / "workpaper-independent-core-prospective20-plan-20261130/b-qualification.json"
    )
    bqual = json.loads(bqual_path.read_text(encoding="utf-8"))
    witness_map: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for w in bqual.get("history", {}).get("witnesses", []):
        for code in w.get("instrument_ids", []):
            witness_map[code].append(w)

    with open_readonly_db("research.db") as research, open_readonly_db("quotes.db") as quotes:
        alias_map: dict[str, set[str]] = defaultdict(set)
        for row in quotes.execute(
            "SELECT instrument_id, canonical_instrument_id FROM instrument_master_metadata"
        ):
            a, b = row["instrument_id"], row["canonical_instrument_id"]
            if a and b:
                alias_map[a].add(b)
                alias_map[b].add(a)

        audit_ids = set(all_selected) | set(INSURANCE_AUDIT_IDS)
        expanded_audit_ids = set(audit_ids)
        for code in list(audit_ids):
            expanded_audit_ids.update(alias_map.get(code, ()))

        file_hits, file_scan_counts = scan_historical_identities(expanded_audit_ids)

        db_hits: dict[str, dict[str, int]] = {code: {} for code in expanded_audit_ids}
        for table in PROFILE_DB_TABLES:
            placeholders = ",".join("?" for _ in expanded_audit_ids)
            for row in research.execute(
                f"SELECT instrument_id, COUNT(*) AS cnt FROM {table} "
                f"WHERE instrument_id IN ({placeholders}) GROUP BY instrument_id",
                tuple(sorted(expanded_audit_ids)),
            ):
                db_hits[row["instrument_id"]][table] = int(row["cnt"])

        checks: dict[str, Any] = {}
        for code in sorted(audit_ids):
            aliases = sorted(alias_map.get(code, ()))
            identities_to_check = [code] + [a for a in aliases if a != code]
            matched_files = sorted({p for cid in identities_to_check for p in file_hits.get(cid, ())})
            matched_db = {
                cid: db_hits.get(cid, {})
                for cid in identities_to_check
                if db_hits.get(cid)
            }
            matched_witnesses = [w for cid in identities_to_check for w in witness_map.get(cid, ())]
            sec_row = quotes.execute(
                "SELECT instrument_id, name, exchange, industry, status, is_active, listed_date, delisted_date "
                "FROM instruments WHERE instrument_id = ?",
                (code,),
            ).fetchone()
            asset_row = research.execute(
                "SELECT asset_id, instrument_id, fiscal_year, report_period, content_hash, "
                "published_at, availability, is_full_report, visibility_state "
                "FROM effective_annual_reports WHERE instrument_id = ? AND fiscal_year = 2025 "
                "AND document_family = 'annual_report' AND visibility_state = 'production'",
                (code,),
            ).fetchone()
            has_history = bool(matched_files or matched_db or matched_witnesses)
            status = (
                "excluded_historical_company_profile_reference"
                if has_history
                else "eligible_strictly_unseen"
            )
            checks[code] = {
                "status": status,
                "checked_identities": identities_to_check,
                "aliases": aliases,
                "security": dict(sec_row) if sec_row else None,
                "effective_2025_asset_metadata": dict(asset_row) if asset_row else None,
                "historical_file_match_count": len(matched_files),
                "historical_file_matches": matched_files[:5],
                "historical_db_matches": matched_db,
                "b_qualification_witness_count": len(matched_witnesses),
                "semantic_output_loaded": False,
            }
            if code in all_selected and has_history:
                raise ValueError(
                    f"Selected candidate {code} is NOT strictly unseen! "
                    f"files={matched_files[:3]}, db={matched_db}, witnesses={len(matched_witnesses)}"
                )

        order = build_interleaved_order()
        if len(order) != 100 or set(order) != set(primary_ids):
            raise ValueError("Interleaved order mismatch")

        companies: list[dict[str, Any]] = [
            load_company_record(research, quotes, code, group_by_id[code], role="primary")
            for code in order
        ]
        reserves_by_group: dict[str, list[dict[str, Any]]] = {
            group: [
                load_company_record(research, quotes, code, group, role="reserve", reserve_rank=idx + 1)
                for idx, code in enumerate(cfg["reserves"])
            ]
            for group, cfg in SELECTION_PLAN.items()
        }

    # Verify all S3 hard cohort constraints
    exchanges = Counter(c["exchange"] for c in companies)
    groups = Counter(c["group"] for c in companies)
    sw_l1_list = sorted({c["sw_l1_name"] for c in companies if c["sw_l1_name"]})
    fin_subtypes = Counter(c["financial_subtype"] for c in companies if c["group"] == "financial")
    wave1 = companies[:8]
    wave1_groups = Counter(c["group"] for c in wave1)
    wave1_exchanges = Counter(c["exchange"] for c in wave1)
    wave1_fin_subtypes = Counter(c["financial_subtype"] for c in wave1 if c["group"] == "financial")

    if len(companies) != 100:
        raise ValueError(f"Expected 100 primary companies, got {len(companies)}")
    if groups != {"manufacturing": 30, "services": 30, "financial": 20, "multiple_businesses": 20}:
        raise ValueError(f"Stratum quota mismatch: {groups}")
    if exchanges["SH"] < 30 or exchanges["SZ"] < 30 or exchanges["BJ"] < 10:
        raise ValueError(f"Exchange hard minimum violated: {exchanges}")
    if len(sw_l1_list) < 15:
        raise ValueError(f"SW L1 industry minimum (<15) violated: {len(sw_l1_list)}")
    if fin_subtypes != {"bank": 6, "securities": 8, "diversified_financial": 6}:
        raise ValueError(f"Financial subtype quota mismatch: {fin_subtypes}")
    if wave1_groups != {"manufacturing": 2, "services": 2, "financial": 2, "multiple_businesses": 2}:
        raise ValueError(f"Wave 1 stratum balance violated: {wave1_groups}")
    if wave1_fin_subtypes != {"bank": 1, "securities": 1}:
        raise ValueError(f"Wave 1 financial subtype balance violated: {wave1_fin_subtypes}")
    if not (wave1_exchanges["SH"] >= 1 and wave1_exchanges["SZ"] >= 1 and wave1_exchanges["BJ"] >= 1):
        raise ValueError(f"Wave 1 must cover SH, SZ, and BJ: {wave1_exchanges}")
    if not all(c["asset_id"] == c["report_id"] and c["pdf_sha256_verified"] for c in companies):
        raise ValueError("Primary asset_id/SHA256 verification failed")
    if not all(
        r["asset_id"] == r["report_id"] and r["pdf_sha256_verified"]
        for rows in reserves_by_group.values()
        for r in rows
    ):
        raise ValueError("Reserve asset_id/SHA256 verification failed")
    if NETWORK_ATTEMPTS:
        raise RuntimeError(f"Unexpected network attempts: {NETWORK_ATTEMPTS}")

    now = datetime.now(timezone.utc).isoformat()
    qualification = {
        "schema_version": "company_profile_6hl_qualification.v1",
        "card": "6.HL1",
        "checked_at": now,
        "knowledge_cutoff": KNOWLEDGE_CUTOFF,
        "historical_index": {
            "path": str(bqual_path),
            "sha256": sha256_file(bqual_path),
            "b_qualification_witness_company_count": len(witness_map),
            "file_scan_distinct_code_counts": file_scan_counts,
            "excluded_db_tables_checked": list(PROFILE_DB_TABLES),
            "excluded_db_table_note": (
                "business_profile_announcement_frontier covers the full market announcement discovery "
                "index (5,455 stocks) and is not semantic profile execution; all 11 work/evidence/"
                "exception/audit/semantic/publication tables are strictly checked for zero rows."
            ),
        },
        "summary": {
            "primary_checked": len(primary_ids),
            "primary_strictly_unseen": sum(
                checks[c]["status"] == "eligible_strictly_unseen" for c in primary_ids
            ),
            "reserves_checked": len(reserve_ids),
            "reserves_strictly_unseen": sum(
                checks[c]["status"] == "eligible_strictly_unseen" for c in reserve_ids
            ),
            "insurers_audited": len(INSURANCE_AUDIT_IDS),
            "insurers_unseen_2025": sum(
                checks[c]["status"] == "eligible_strictly_unseen"
                and checks[c]["effective_2025_asset_metadata"] is not None
                for c in INSURANCE_AUDIT_IDS
            ),
        },
        "database_mode": "SQLite URI mode=ro; PRAGMA query_only=ON",
        "pdf_semantic_content_read": False,
        "network_attempts": NETWORK_ATTEMPTS,
        "model_calls": 0,
        "checks": checks,
    }

    qual_bytes = (json.dumps(qualification, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    qual_sha256 = hashlib.sha256(qual_bytes).hexdigest()

    cohort = {
        "schema_version": "company_profile_6hl_source_cohort.v1",
        "card": "6.HL1",
        "state": "b_prepared_pending_a_review_and_reference_freeze",
        "prepared_at": now,
        "knowledge_cutoff": KNOWLEDGE_CUTOFF,
        "selection_locked": False,
        "replace_without_A_decision": False,
        "qualification_sha256": qual_sha256,
        "order": [c["instrument_id"] for c in companies],
        "wave1_gate_order": [c["instrument_id"] for c in wave1],
        "companies": companies,
        "reserves": reserves_by_group,
        "counts": {
            "companies": len(companies),
            "reserves_total": sum(len(v) for v in reserves_by_group.values()),
            "reserves_by_group": {k: len(v) for k, v in reserves_by_group.items()},
            "groups": dict(groups),
            "exchanges": dict(exchanges),
            "sw_l1_count": len(sw_l1_list),
            "sw_l1": sw_l1_list,
            "financial_subtypes": {
                "bank": fin_subtypes["bank"],
                "securities": fin_subtypes["securities"],
                "diversified_financial": fin_subtypes["diversified_financial"],
                "insurance": 0,
            },
            "wave1_groups": dict(wave1_groups),
            "wave1_exchanges": dict(wave1_exchanges),
            "wave1_financial_subtypes": dict(wave1_fin_subtypes),
            "pdf_hash_verified_primary": len(companies),
            "pdf_hash_verified_reserves": sum(len(v) for v in reserves_by_group.values()),
            "existing_native_primary": sum(bool(c["existing_native_cache"]) for c in companies),
        },
        "scope_notes": [
            "All 100 primary companies and 24 ordered reserves (6 per stratum) have zero historical occurrences across openspec/, data/research/, data/checkpoints/ (both file text and filenames), b-qualification.json, all 11 research.db profile tables, and quotes.db alias registries.",
            "Financial stratum contains all 6 remaining unseen banks + 8 securities + 6 diversified financial firms (0 unseen pure A-share insurance groups remain across all 6 audited insurance tickers: 601318.SH, 601319.SH, 601336.SH, 601601.SH, 601628.SH, 000627.SZ).",
            "Multiple_businesses planning assignments are selected strictly from metadata and tagged planning_only_A_source_confirmation_pending for A original-PDF confirmation during 6.HL2 reference freeze, with 6 ordered reserves ready if any swap is needed before seal.",
            "First 8 entries of order (Wave 1 gate) interleave 2 manufacturing, 2 services, 2 financial (1 bank + 1 securities), and 2 multiple_businesses across SH, SZ, and BJ.",
            "No PDF semantic text was read for selection; zero LLM calls; zero network calls.",
        ],
    }
    return qualification, cohort


def main() -> None:
    verify_environment()
    sys.addaudithook(offline_audit_hook)
    qualification, cohort = build_artifacts()
    HERE.mkdir(parents=True, exist_ok=True)
    qual_path = HERE / "qualification.json"
    cohort_path = HERE / "cohort.json"
    qual_path.write_text(json.dumps(qualification, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    cohort_path.write_text(json.dumps(cohort, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "state": "s3_sources_prepared",
                "counts": cohort["counts"],
                "qualification_summary": qualification["summary"],
                "qualification_sha256": sha256_file(qual_path),
                "cohort_sha256": sha256_file(cohort_path),
                "network_attempts": NETWORK_ATTEMPTS,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
