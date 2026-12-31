"""Published task catalog, shared-asset resolution, page source, and task control state."""

from __future__ import annotations

import logging
import json
import re
import threading
from collections.abc import Mapping
from pathlib import Path
from research.company_profile.execution import (
    DEFAULT_TOTAL_TOKEN_BUDGET,
    processing_identity_from_item,
)
from research.company_profile.models import PRODUCTION_AUTHORIZATION
from research.company_profile.operator_closure import RETIRED_OPERATOR_ENTRIES
from research.company_profile.record_models import (
    COMMON_CORE_STORAGE_NAMESPACE,
    COMMON_CORE_WRITER_NAME,
)
from research.company_profile.work_infra import BusinessProfileWorkRepository
from typing import Any
from utils.code_utils import try_parse_instrument_key
from utils.date_utils import get_shanghai_time

logger = logging.getLogger("research.company_profile.operations")


PUBLISHED_TASK_NAME = "company_profile_common_core"

PUBLISHED_ACTIONS = (
    "preview",
    "run",
    "status",
    "pause",
    "resume",
    "query",
    "export",
    "enrich",
    "first_read",
    "review_batch",
)

CONTROL_SCHEMA_VERSION = "company_profile_task_control.v1"

DEFAULT_OUTPUT_ROOT = "data/research/company_profile_common_core"

DEFAULT_CHECKPOINT_ROOT = "data/checkpoints/company_profile_common_core"

DEFAULT_MAX_ITEMS = 2

DEFAULT_MAX_ELAPSED_SECONDS = 300.0

LEGACY_TASK_NAMES_NOT_CONNECTED = RETIRED_OPERATOR_ENTRIES

def published_task_catalog() -> dict[str, Any]:
    """Return supported application actions; model dependencies stay explicit."""

    return {
        "task_name": PUBLISHED_TASK_NAME,
        "actions": list(PUBLISHED_ACTIONS),
        "parameters": {
            "action": list(PUBLISHED_ACTIONS),
            "knowledge_cutoff": None,
            "instrument_ids": [],
            "max_items": DEFAULT_MAX_ITEMS,
            "token_budget": DEFAULT_TOTAL_TOKEN_BUDGET,
            "max_elapsed_seconds": DEFAULT_MAX_ELAPSED_SECONDS,
            "reason": "operator_request",
            "output_directory": None,
            "enrichment_plan": None,
            "review_plans": None,
        },
        "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
        "writer": COMMON_CORE_WRITER_NAME,
        "production_authorization": PRODUCTION_AUTHORIZATION,
        "legacy_task_names_not_connected": list(LEGACY_TASK_NAMES_NOT_CONNECTED),
        "stage5_connected": True,
    }

def _normalize_instrument_ids(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    raw = value.replace(";", ",").split(",") if isinstance(value, str) else value
    parts = [p for item in raw if (p := str(item).strip())]
    return tuple(k.to_database_key() if (k := try_parse_instrument_key(p)) else p for p in parts)

def _resolve_shared_asset_access(storage: Any) -> Any | None:
    existing = getattr(storage, "_announcement_asset_access", None)
    if existing is not None:
        return existing
    research_config = getattr(storage, "research_config", None)
    db_path = getattr(getattr(research_config, "storage", None), "db_path", None)
    if db_path is None:
        db_path = getattr(storage, "db_path", None)
    if research_config is None or db_path is None:
        return None
    try:
        from research.announcement_assets import (
            AnnouncementAssetAccess,
            AnnouncementAssetConfig,
            AnnouncementAssetRepository,
            AnnouncementAssetService,
        )

        path = Path(str(db_path))
        if not path.is_absolute():
            path = Path.cwd() / path
        repository = AnnouncementAssetRepository(path)
        config = AnnouncementAssetConfig.from_research_config(
            research_config,
            project_root=Path.cwd(),
        )
        service = AnnouncementAssetService(
            repository=repository,
            config=config,
            acquisition_service=None,
            attachment_retriever=None,
        )
        return AnnouncementAssetAccess(
            repository=repository,
            config=config,
            service=service,
        )
    except Exception as exc:  # noqa: BLE001 - local access setup must not crash the task
        logger.warning(
            "company-profile official annual-report access unavailable: %s",
            exc,
        )
        return None

def _knowledge_cutoff(value: str | None) -> str:
    if value:
        return str(value)[:10]
    return get_shanghai_time().date().isoformat()

class OfficialAnnualReportPageSource:
    """Load report identity and pages from the existing official annual-report store."""

    def __init__(
        self, repository: BusinessProfileWorkRepository, *, artifact_store: Any = None
    ) -> None:
        self.repository = repository
        self.artifact_store = artifact_store

    def __call__(self, item: Mapping[str, Any]) -> dict[str, Any] | None:
        if self.repository.shared_asset_access is None:
            return None
        try:
            asset = self.repository.get_bound_source_asset(item)
        except Exception as exc:  # noqa: BLE001 - missing local assets become machine_rework
            logger.warning(
                "company-profile official annual-report asset unavailable: %s",
                exc,
            )
            return None
        if not asset:
            return None
        from research.document_processing.annual_report_pdf_artifacts import (
            ensure_archived_pdf_page_artifact,
        )
        from research.company_profile.models import ReportIdentity

        try:
            extracted = ensure_archived_pdf_page_artifact(
                asset,
                store=self.artifact_store,
                retry_failed_artifact=bool(
                    (item.get("metadata") or {}).get("pdf_parse_retry_authorized")
                ),
            )
        except Exception as exc:  # noqa: BLE001 - extract failures become machine_rework
            logger.warning(
                "company-profile official annual-report pages unavailable: %s",
                exc,
            )
            return None
        artifact = extracted.get("artifact")
        if getattr(artifact, "status", "") == "parse_failed":
            return {"pdf_parse_failed": True}
        raw_pages = getattr(artifact, "pages", None) or []
        pages = [
            {
                "page": int(page.page_number),
                "text": str(page.text or ""),
                "readable": str(page.native_text_status) == "extracted"
                and bool(str(page.text or "").strip()),
            }
            for page in raw_pages
        ]
        if processing_identity_from_item(item).get("reading_strategy") == "chapter_workpaper_v1":
            return self._source_result(asset, item, pages)
        # Compact PDF text loses a blank current/prior amount cell. Read layout
        # for affected native project-income and lessor tables; keep cached page
        # artifacts and their original text unchanged.
        project_pages = [
            p
            for p in pages
            if "房地产销售收入分项列示如下" in p["text"]
            or "营业收入和营业成本情况" in p["text"]
            or "营业收入和营业成本" in p["text"]
            or "营业收入、营业成本" in p["text"]
            or "出租方名称 租赁资产种类 本年发生额" in p["text"]
            or "销售商品/提供劳务" in p["text"]
            or "主要财务信息" in p["text"]
            or "各品牌的盈利情况" in p["text"]
            or "销售渠道的盈利情况" in p["text"]
            or "各地区的盈利情况" in p["text"]
            or "母公司利润表" in p["text"]
            or "母 公 司 利 润 表" in p["text"]
            or "终止经营净利润" in p["text"]
            or "本年确认的租赁收入" in p["text"]
            or "主营业务分行业、分产品、分地区、分销售模式情况" in p["text"]
            or "前五名销售客户" in p["text"]
            or "客户名称 销售额" in p["text"]
            or "产销量情况分析表" in p["text"]
            or "收入确认时间" in p["text"]
            or "营业收入、营业成本的分解" in p["text"]
            or "主要控股参股公司分析" in p["text"]
            or "公司名称 公司类型 主要业务 注册资本" in p["text"]
            or "报告期内房地产销售和结转情况" in p["text"]
            or "合同分类" in p["text"]
            or "重要非全资子公司的主要财务信息" in p["text"]
            or "重要合营企业的主要财务信息" in p["text"]
            or "重要联营企业的主要财务信息" in p["text"]
            or "报告分部的财务信息" in p["text"]
            or "企业集团的构成" in p["text"]
            or "业务性质" in p["text"]
            or "主要原材料的基本情况" in p["text"]
            or "已签订的重大采购合同截至本报告期的履行情况" in p["text"]
            or "合并利润表" in p["text"]
            or "前五名客户的营业收入" in p["text"]
            or "利息净收入" in p["text"]
            or "在某一时点确认" in p["text"]
            or "对外交易收入总额" in p["text"]
            or "向关联方收取之" in p["text"]
            or "从关联方取得之手续费收入" in p["text"]
            or "合营或联营企业名称" in p["text"]
            or "基本情况" in p["text"]
            and "营业收入" in p["text"]
        ]
        for page in list(project_pages):
            if (
                "主要控股参股公司分析" in page["text"]
                and "报告期内取得和处置子公司的情况" not in page["text"]
            ):
                cursor = page["page"] + 1
                while cursor <= page["page"] + 4:
                    following = next((p for p in pages if p["page"] == cursor), None)
                    if not following:
                        break
                    if following not in project_pages:
                        project_pages.append(following)
                    if "报告期内取得和处置子公司的情况" in following["text"]:
                        break
                    cursor += 1
            if any(
                cue in page["text"]
                for cue in (
                    "重要联营企业的主要财务信息",
                    "重要合营企业的主要财务信息",
                    "报告分部的财务信息",
                )
            ):
                cursor = page["page"] + 1
                stop = (
                    r"\n\s*[（(][3-9][)）]\.?"
                    if "报告分部的财务信息" in page["text"]
                    else r"\n\s*[（(][4-9][)）]\.?|不重要的合营企业和联营企业"
                )
                current_text = (
                    page["text"].split("主要财务信息", 1)[-1]
                    if "主要财务信息" in page["text"]
                    else page["text"].split("报告分部的财务信息", 1)[-1]
                )
                while not re.search(stop, current_text) and cursor <= page["page"] + 4:
                    following = next((p for p in pages if p["page"] == cursor), None)
                    if not following:
                        break
                    if following not in project_pages:
                        project_pages.append(following)
                    current_text = following["text"]
                    cursor += 1
            if "企业集团的构成" in page["text"]:
                cursor = page["page"] + 1
                while cursor <= page["page"] + 20:
                    following = next((p for p in pages if p["page"] == cursor), None)
                    if not following:
                        break
                    if following not in project_pages:
                        project_pages.append(following)
                    if "在子公司的持股比例不同于表决权比例" in following["text"]:
                        break
                    cursor += 1
            if "报告期内房地产销售和结转情况" in page["text"]:
                following = next(
                    (p for p in pages if p["page"] == page["page"] + 1), None
                )
                if following and following not in project_pages:
                    project_pages.append(following)
            if "合同分类" in page["text"] or "营业收入、营业成本的分解" in page["text"]:
                cursor = page["page"] + 1
                while cursor <= page["page"] + 4:
                    following = next((p for p in pages if p["page"] == cursor), None)
                    if not following:
                        break
                    if following not in project_pages:
                        project_pages.append(following)
                    if (
                        "其他说明" in following["text"]
                        or "履约义务" in following["text"]
                    ):
                        break
                    cursor += 1
        lease_active = False
        seller_active = False
        purchaser_active = False
        for page in pages:
            if "采购商品/接受劳务情况表" in page["text"]:
                purchaser_active = True
            if re.search(r"(?:出售|销售)商品/提供劳务", page["text"]):
                seller_active = True
            if "本公司作为出租方" in page["text"]:
                lease_active = True
            if (
                lease_active or seller_active or purchaser_active
            ) and page not in project_pages:
                project_pages.append(page)
            if purchaser_active and re.search(
                r"出售商品/提供劳务情况表|采购资产|关联租赁情况|购销商品、提供和接受劳务的关联交易说明",
                page["text"],
            ):
                purchaser_active = False
            if seller_active and re.search(
                r"采购资产|关联租赁情况|购销商品、提供和接受劳务的关联交易说明",
                page["text"],
            ):
                seller_active = False
            if lease_active and re.search(
                r"本公司作为承租方|关联租赁情况说明|[（(]4[)）]|\n\s*3、", page["text"]
            ):
                lease_active = False
        if project_pages:
            from research.document_processing.pdf import extract_selected_native_pages

            try:
                result = extract_selected_native_pages(
                    Path(artifact.source_pdf_path).read_bytes(),
                    target_pages=tuple(page["page"] for page in project_pages),
                    extraction_mode="layout",
                    layout_mode_scale_weight=1.25,
                )
                if any(d.severity == "error" for d in result.diagnostics):
                    raise ValueError("selected layout extraction failed")
                layouts = {}
                for layout_page in result.pages:
                    if any(d.severity == "error" for d in layout_page.diagnostics):
                        raise ValueError(f"page {layout_page.page_number} layout extraction failed")
                    layouts[layout_page.page_number] = layout_page.text
                for page in project_pages:
                    page["layout_text"] = layouts[page["page"]]
            except Exception as exc:  # noqa: BLE001 - failed column recovery becomes machine_rework
                logger.warning(
                    "company-profile project-income layout unavailable: %s", exc
                )
                return None
        return self._source_result(asset, item, pages)

    def _source_result(self, asset, item, pages):
        from research.company_profile.models import ReportIdentity

        if not pages:
            return None
        published_at = str(asset.get("published_at") or item.get("published_at") or "")
        if not published_at:
            return None
        report_id = str(
            asset.get("source_asset_id")
            or asset.get("filing_id")
            or asset.get("source_announcement_id")
            or ""
        ).strip()
        document_version = str(asset.get("content_hash") or "").strip()
        if not document_version:
            document_version = "unknown"
        return {
            "report": ReportIdentity(
                instrument_id=str(
                    item.get("instrument_id") or asset.get("instrument_id") or ""
                ),
                report_id=report_id,
                document_version=document_version,
                report_period=str(
                    asset.get("report_period") or item.get("report_period") or ""
                ),
                published_at=published_at,
                document_type=str(
                    item.get("document_type")
                    or asset.get("report_type")
                    or "annual_report"
                ),
            ),
            "pages": pages,
            "source_pdf_path": str(asset.get("archive_path") or ""),
        }

    def bind_saved_report_alias(self, loaded, item, record):
        """Prove a local asset alias through the original queue and verified owner.

        A matching PDF hash alone cannot substitute a different filing. Retain
        the saved report/Evidence identity after checking both work provenance
        and the current immutable asset observation.
        """
        from research.company_profile.models import ReportIdentity

        expected = record.report
        actual = ReportIdentity.model_validate(loaded.get("report"))
        if actual.model_dump(exclude={"report_id"}) != expected.model_dump(exclude={"report_id"}):
            raise ValueError("review recovery source differs from its bound report")
        try:
            previous = self.repository.get(record.work_id)
        except KeyError as exc:
            raise ValueError("review recovery alias has no original work provenance") from exc
        identity = record.execution.input_identity
        if (identity is None or any(getattr(identity, key) != getattr(expected, key) for key in (
            "instrument_id", "report_id", "document_version", "report_period"))
            or any(not previous.get(key) or previous[key] != item.get(key) for key in (
                "instrument_id", "source", "announcement_id", "report_period", "document_type"))
            or not (previous.get("metadata") or {}).get("published_at")
            or (previous.get("metadata") or {}).get("published_at") != (item.get("metadata") or {}).get("published_at")):
            raise ValueError("review recovery alias has different original work/filing provenance")
        # This existing owner verifies the exact observation locally, including
        # its content hash, instead of trusting the loaded report's ID spelling.
        asset = self.repository.get_bound_source_asset(item)
        if (not asset or asset.get("status") != "verified" or asset.get("integrity_status") != "valid"
            or any(str(asset.get(key) or "") != value for key, value in (
                ("instrument_id", expected.instrument_id), ("report_period", expected.report_period),
                ("content_hash", expected.document_version), ("published_at", expected.published_at),
                ("report_type", expected.document_type),
                ("source", previous["source"]), ("filing_id", previous["announcement_id"]),
                ("source_asset_id", actual.report_id), ("archive_path", str(loaded.get("source_pdf_path") or "")),
            ))):
            raise ValueError("review recovery alias lacks the same verified official document")
        return {**loaded, "report": expected}

class CompanyProfileTaskControl:
    """Cooperative stop/progress snapshot for the published task operations."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.path = self.root / "control" / "task_control.json"
        self._lock = threading.RLock()

    def read(self) -> dict[str, Any]:
        with self._lock:
            if not self.path.exists():
                return {
                    "schema_version": CONTROL_SCHEMA_VERSION,
                    "state": "idle",
                    "run_id": None,
                    "action": None,
                    "stop_requested": False,
                    "reason": None,
                    "latest_result": None,
                }
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        if payload.get("schema_version") != CONTROL_SCHEMA_VERSION:
            raise ValueError("unsupported company-profile task control schema")
        return payload

    def stop_requested(self) -> bool:
        return bool(self.read().get("stop_requested"))

    def begin(
        self,
        *,
        action: str,
        run_id: str,
        parameters: Mapping[str, Any],
    ) -> dict[str, Any]:
        now = get_shanghai_time().isoformat()
        payload = {
            "schema_version": CONTROL_SCHEMA_VERSION,
            "state": "running",
            "run_id": run_id,
            "action": action,
            "started_at": now,
            "updated_at": now,
            "finished_at": None,
            "stop_requested": False,
            "reason": None,
            "parameters": dict(parameters),
            "latest_result": None,
        }
        self._write(payload)
        return payload

    def request_stop(self, *, reason: str) -> dict[str, Any]:
        now = get_shanghai_time().isoformat()
        with self._lock:
            payload = self.read()
            payload["stop_requested"] = True
            payload["reason"] = str(reason)
            payload["updated_at"] = now
            if payload.get("state") == "running":
                payload["state"] = "stop_requested"
            elif payload.get("state") not in {"paused", "stop_requested"}:
                payload["state"] = "paused"
            self._write(payload)
            return payload

    def finish(
        self, *, state: str, result: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        now = get_shanghai_time().isoformat()
        with self._lock:
            payload = self.read()
            payload["state"] = state
            payload["updated_at"] = now
            payload["finished_at"] = now
            if state != "paused":
                payload["stop_requested"] = False
            if result is not None:
                payload["latest_result"] = dict(result)
            self._write(payload)
            return payload

    def _write(self, payload: Mapping[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        encoded = json.dumps(dict(payload), ensure_ascii=False, indent=2)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(encoded, encoding="utf-8")
        tmp.replace(self.path)
