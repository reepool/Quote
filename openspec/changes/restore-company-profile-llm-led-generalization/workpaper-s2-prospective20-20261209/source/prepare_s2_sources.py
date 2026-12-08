"""6.HJ2 metadata-only S2 prospective-20 selection, deduplication, and source hash verification.

Run via:
  bash /home/python/Quote/scripts/quote_dev_env.sh \
    /home/python/miniconda3/envs/Quote/bin/python prepare_s2_sources.py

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

# Pre-declared strictly unseen fixed-20 primary cohort + ordered reserves (metadata-only).
SELECTION_PLAN: dict[str, dict[str, Any]] = {
    "manufacturing": {
        "quota": 6,
        "primary": [
            "000425.SZ",  # 徐工机械 - 机械设备/工程机械
            "600171.SH",  # 上海贝岭 - 电子/半导体
            "000400.SZ",  # 许继电气 - 电力设备/电网设备
            "600141.SH",  # 兴发集团 - 基础化工/农化制品
            "000550.SZ",  # 江铃汽车 - 汽车/商用车
            "920069.BJ",  # 普昂医疗 - 医药生物/医疗器械
        ],
        "reserves": [
            "600161.SH",  # 天坛生物 - 医药生物/生物制品
            "000521.SZ",  # 长虹美菱 - 家用电器/白色家电
            "600210.SH",  # 紫江企业 - 轻工制造/包装印刷
            "920062.BJ",  # 科润智控 - 电力设备/电网设备
        ],
    },
    "services": {
        "quota": 6,
        "primary": [
            "600269.SH",  # 赣粤高速 - 交通运输/铁路公路
            "000417.SZ",  # 合百集团 - 商贸零售/一般零售
            "600271.SH",  # 航天信息 - 计算机/IT服务
            "000544.SZ",  # 中原环保 - 环保/环境治理
            "600229.SH",  # 城市传媒 - 传媒/出版
            "920122.BJ",  # 中纺标 - 社会服务/专业服务
        ],
        "reserves": [
            "920351.BJ",  # 华光源海 - 交通运输/物流
            "000721.SZ",  # 西安饮食 - 社会服务/酒店餐饮
            "600323.SH",  # 瀚蓝环境 - 环保/环境治理
            "000839.SZ",  # 国安股份 - 通信/通信服务
        ],
    },
    "financial": {
        "quota": 4,
        "primary": [
            "601128.SH",  # 常熟银行 - 银行/农商行
            "002948.SZ",  # 青岛银行 - 银行/城商行
            "601066.SH",  # 中信建投 - 非银金融/证券
            "002939.SZ",  # 长城证券 - 非银金融/证券
        ],
        "reserves": [
            "601963.SH",  # 重庆银行 - 银行/城商行
            "002958.SZ",  # 青农商行 - 银行/农商行
            "601136.SH",  # 首创证券 - 非银金融/证券
            "601878.SH",  # 浙商证券 - 非银金融/证券
        ],
    },
    "multiple_businesses": {
        "quota": 4,
        "primary": [
            "600635.SH",  # 大众公用 - 公用事业/多元公用及投资控股
            "002314.SZ",  # 南山控股 - 房地产/现代仓储+产城开发+制造集成
            "002243.SZ",  # 力合科创 - 社会服务/科创服务+新材料双主业
            "603071.SH",  # 物产环能 - 公用事业/煤炭流通+热电联产及新能源
        ],
        "reserves": [
            "600157.SH",  # 永泰能源 - 公用事业/煤电双主业
            "000158.SZ",  # 常山北明 - 计算机/软件IT+纺织双主业
            "600648.SH",  # 外高桥 - 房地产/产业地产+贸易物流及专业服务
            "000883.SZ",  # 湖北能源 - 公用事业/水火风光电+燃气+煤炭
            "000532.SZ",  # 华金资本 - S综合/投资管理+多元实业
        ],
    },
}

FINANCIAL_SUBTYPES: dict[str, str] = {
    "601128.SH": "bank",
    "002948.SZ": "bank",
    "601963.SH": "bank",
    "002958.SZ": "bank",
    "601066.SH": "securities",
    "002939.SZ": "securities",
    "601136.SH": "securities",
    "601878.SH": "securities",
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
        raise PermissionError(f"6.HJ2 source preparation forbids network: {event}")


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
    """Scan openspec/, data/research/, and data/checkpoints/ for exact code mentions."""
    hits: dict[str, set[str]] = {code: set() for code in target_ids}
    all_seen_by_root: dict[str, set[str]] = defaultdict(set)
    self_dir = HERE.parent.resolve()
    allowed_suffixes = {".json", ".md", ".py", ".txt", ".csv", ".yaml", ".yml"}
    for root_rel in ("openspec", "data/research", "data/checkpoints"):
        root_dir = REPO / root_rel
        if not root_dir.exists():
            continue
        for path in root_dir.rglob("*"):
            if not path.is_file() or path.suffix.lower() not in allowed_suffixes:
                continue
            resolved = path.resolve()
            if resolved.is_relative_to(self_dir):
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
                rel_str = str(path.relative_to(REPO))
                for code in matched:
                    hits[code].add(rel_str)
    counts = {root_rel: len(codes) for root_rel, codes in all_seen_by_root.items()}
    counts["union_files"] = len(set().union(*all_seen_by_root.values())) if all_seen_by_root else 0
    return {code: sorted(paths) for code, paths in hits.items()}, counts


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
    for cfg in SELECTION_PLAN.values():
        assert len(cfg["primary"]) == cfg["quota"]
        assert len(cfg["reserves"]) >= 4
        primary_ids.extend(cfg["primary"])
        reserve_ids.extend(cfg["reserves"])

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
        # Build full alias map for all targets + insurance audit IDs
        alias_map: dict[str, set[str]] = defaultdict(set)
        for row in quotes.execute("SELECT instrument_id, canonical_instrument_id FROM instrument_master_metadata"):
            a, b = row["instrument_id"], row["canonical_instrument_id"]
            if a and b:
                alias_map[a].add(b)
                alias_map[b].add(a)

        audit_ids = set(all_selected) | set(INSURANCE_AUDIT_IDS)
        expanded_audit_ids = set(audit_ids)
        for code in list(audit_ids):
            expanded_audit_ids.update(alias_map.get(code, ()))

        file_hits, file_scan_counts = scan_historical_identities(expanded_audit_ids)

        # Query all profile tables in research.db (excluding market-wide announcement frontier)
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

        # Build cohort companies and reserves
        companies: list[dict[str, Any]] = []
        reserves_by_group: dict[str, list[dict[str, Any]]] = {}
        for group, cfg in SELECTION_PLAN.items():
            for code in cfg["primary"]:
                companies.append(load_company_record(research, quotes, code, group, role="primary"))
            reserves_by_group[group] = [
                load_company_record(research, quotes, code, group, role="reserve", reserve_rank=idx + 1)
                for idx, code in enumerate(cfg["reserves"])
            ]

    # Verify all hard cohort constraints
    exchanges = Counter(c["exchange"] for c in companies)
    groups = Counter(c["group"] for c in companies)
    sw_l1_list = sorted({c["sw_l1_name"] for c in companies if c["sw_l1_name"]})
    fin_subtypes = Counter(c["financial_subtype"] for c in companies if c["group"] == "financial")
    assert len(companies) == 20
    assert groups == {"manufacturing": 6, "services": 6, "financial": 4, "multiple_businesses": 4}
    assert exchanges["SH"] >= 6 and exchanges["SZ"] >= 6 and exchanges["BJ"] >= 2
    assert len(sw_l1_list) >= 8
    assert fin_subtypes == {"bank": 2, "securities": 2}
    assert all(c["asset_id"] == c["report_id"] and c["pdf_sha256_verified"] for c in companies)
    assert not NETWORK_ATTEMPTS

    now = datetime.now(timezone.utc).isoformat()
    qualification = {
        "schema_version": "company_profile_6hj_qualification.v1",
        "card": "6.HJ2",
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
        "schema_version": "company_profile_6hj_source_cohort.v1",
        "card": "6.HJ2",
        "state": "b_prepared_pending_a_review_and_reference_freeze",
        "prepared_at": now,
        "knowledge_cutoff": KNOWLEDGE_CUTOFF,
        "selection_locked": False,
        "replace_without_A_decision": False,
        "qualification_sha256": qual_sha256,
        "order": [c["instrument_id"] for c in companies],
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
            "financial_subtypes": {"bank": 2, "securities": 2, "insurance": 0},
            "pdf_hash_verified": len(companies),
            "existing_native_primary": sum(bool(c["existing_native_cache"]) for c in companies),
        },
        "scope_notes": [
            "All 20 primary companies and 17 ordered reserves have zero historical occurrences across openspec/, data/research/, data/checkpoints/, b-qualification.json, all 11 research.db profile tables, and quotes.db alias registries.",
            "Financial stratum contains 2 banks + 2 securities firms (all 5 active A-share insurers are historically seen; delisted 000627.SZ has no effective 2025 annual report), per 2026-12-09 user prospective approval.",
            "Multiple_businesses planning assignments are selected strictly from metadata and include 5 ordered reserves (with native caches preprocessed for the first 2 reserves) for A original-source confirmation.",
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
                "state": "s2_sources_prepared",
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
