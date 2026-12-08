"""Published company-profile task operations for Stage 5 common-core.

This is the unique application owner for preview, run, status, pause and
resume. Scheduler, CLI and Telegram only forward here. Old backfill job
names stay disconnected from this chain. Production stays not_authorized.
"""

from __future__ import annotations

import json
import hashlib
import logging
import re
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from research.business_profile_async_production import (
    WORK_STAGES,
    BusinessProfileAsyncProductionService,
    BusinessProfileWorkRepository,
    StageBudget,
    _stable_hash,
    ensure_business_profile_storage_ready,
    get_business_profile_write_coordinator,
)
from research.company_profile.candidate_registry import (
    AShareCandidateRegistry,
    load_official_task_candidate_registry,
)
from research.company_profile.contracts import SemanticProvider
from research.company_profile.execution import (
    DEFAULT_TOTAL_TOKEN_BUDGET,
    default_processing_identity,
    processing_identity_from_item,
)
from research.company_profile.first_expansion import (
    activate_first_expansion,
    complete_first_expansion,
    first_expansion_should_constrain_run,
    load_first_expansion_mode,
    load_first_expansion_plan,
    mark_first_expansion_delivery,
    official_bindings_from_shared_access,
    persist_first_expansion_live_run,
    record_first_expansion_plan,
    record_first_expansion_source_review,
    refuse_first_expansion_drift,
    remember_first_expansion_work_ids,
)
from research.company_profile.legacy_retirement import (
    persist_legacy_retirement_report,
    record_legacy_retirement_report,
)
from research.company_profile.live_plan import (
    CompanyProfileLivePlan,
    record_company_profile_live_plan,
)
from research.company_profile.live_run import (
    LIVE_RUN_SCHEMA_VERSION,
    CompanyProfileLiveRunReport,
    load_live_run_report,
    persist_live_run_report,
    record_live_run_report,
    select_live_run_targets,
)
from research.company_profile.m4_next_batch import (
    M4NextBatchOutcome,
    M4NextBatchPlan,
    build_m4_next_batch_plan,
    delivered_instrument_ids,
    drift_reason,
    load_m4_next_batch_observation,
    load_m4_next_batch_observation_for_source_review,
    load_m4_next_batch_plan,
    m4_snapshot_directory,
    merge_outcome,
    remaining_token_budget,
    require_explicit_m4_plan,
    save_m4_next_batch_observation,
    save_m4_next_batch_plan,
)
from research.company_profile.models import PRODUCTION_AUTHORIZATION
from research.company_profile.operator_closure import (
    persist_operator_closure_report,
    record_operator_closure_report,
)
from research.company_profile.publication import (
    load_publication_control,
    persist_publication_control,
    publication_allows_new_writes,
    record_publication_control,
)
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import (
    COMMON_CORE_STORAGE_NAMESPACE,
    COMMON_CORE_WRITER_NAME,
    CompanyProfileResearchWriter,
    CompanyProfileStageRuntime,
)
from research.company_profile.source_review import (
    SOURCE_REVIEW_SCHEMA_VERSION,
    FixtureGuardResult,
    FreshnessObservation,
    SemanticFinding,
    StructuralCheck,
    persist_source_review_report,
    record_source_review_report,
)
from research.company_profile.stage4_restricted_read import (
    FROZEN_CHAPTERS,
    default_repo_root,
    resolved_replay_dirs,
)
from research.company_profile.workpaper import (
    SOURCE_ACQUISITION_FLAG,
    SOURCE_ACQUISITION_POLICY,
    SOURCE_FOLLOW_UP_FLAG,
    SOURCE_REQUEST_CONTEXT_FLAG,
)
from utils.date_utils import get_shanghai_time
from utils.llm.budget import LlmRunBudget
from utils.llm.errors import LlmDeadlineExceededError

logger = logging.getLogger(__name__)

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
LEGACY_TASK_NAMES_NOT_CONNECTED = (
    "business_profile_daily_incremental",
    "business_profile_backfill",
    "business_profile_backfill_control",
    "business_profile_semantic_repair",
    "company_profile_shadow_sync",
)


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
    if isinstance(value, str):
        parts = [part.strip() for part in value.replace(";", ",").split(",")]
        return tuple(part for part in parts if part)
    return tuple(str(item).strip() for item in value if str(item).strip())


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
        from research.business_profile_pdf_artifacts import (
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
            from pypdf import PdfReader

            try:
                layout_reader = PdfReader(artifact.source_pdf_path)
                for page in project_pages:
                    page["layout_text"] = (
                        layout_reader.pages[page["page"] - 1].extract_text(
                            extraction_mode="layout"
                        )
                        or ""
                    )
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
        if first_expansion_should_constrain_run(self.repository.checkpoint_root):
            if not report_id:
                raise ValueError("first expansion requires an official report_id")
            if not document_version or document_version.lower() == "unknown":
                raise ValueError("first expansion cannot use unknown document_version")
        elif not document_version:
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


class CompanyProfileTaskService:
    """Own preview/run/status/pause/resume for company_profile_common_core."""

    def __init__(
        self,
        *,
        storage: Any,
        output_root: str | Path = DEFAULT_OUTPUT_ROOT,
        checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
        page_source: Callable[[Mapping[str, Any]], Mapping[str, Any] | None]
        | None = None,
        provider: SemanticProvider | None = None,
        token_budget: int = DEFAULT_TOTAL_TOKEN_BUDGET,
        shared_asset_access: Any | None = None,
        candidate_registry: AShareCandidateRegistry | None = None,
        live_plan: CompanyProfileLivePlan | None = None,
        processing_identity: Mapping[str, Any] | None = None,
        plan_directory: str | Path | None = None,
        execution_budget: LlmRunBudget | None = None,
    ) -> None:
        self.storage = storage
        self.execution_budget = execution_budget
        self.output_root = Path(output_root)
        self.checkpoint_root = Path(checkpoint_root)
        self.provider = provider
        self.token_budget = max(0, int(token_budget))
        self.candidate_registry = candidate_registry
        self.live_plan = live_plan
        self.plan_directory = None if plan_directory is None else Path(plan_directory)
        self.processing_identity = (
            dict(processing_identity)
            if processing_identity
            else default_processing_identity()
        )
        self.processing_identity_hash = _stable_hash(self.processing_identity)
        ensure_business_profile_storage_ready(storage)
        self.repository = BusinessProfileWorkRepository(
            storage,
            checkpoint_root=self.checkpoint_root,
            shared_asset_access=shared_asset_access
            or _resolve_shared_asset_access(storage),
        )
        self.page_source = page_source or OfficialAnnualReportPageSource(
            self.repository
        )
        self.writer = CompanyProfileResearchWriter(
            self.output_root,
            checkpoint_root=self.checkpoint_root,
        )
        stage4_root = default_repo_root()
        self.reads = CompanyProfileReadService(
            self.output_root,
            stage4_chapters=FROZEN_CHAPTERS,
            stage4_root=stage4_root,
            protected_export_roots=(
                self.output_root / COMMON_CORE_STORAGE_NAMESPACE,
                self.checkpoint_root,
                *resolved_replay_dirs(stage4_root),
            ),
        )
        self.control = CompanyProfileTaskControl(self.checkpoint_root)
        self.runtime = CompanyProfileStageRuntime(
            writer=self.writer,
            provider=provider,
            page_source=self.page_source,
            token_budget=self.token_budget,
            execution_budget=execution_budget,
        )
        self.production = BusinessProfileAsyncProductionService(
            repository=self.repository,
            discovery_runner=lambda **_kwargs: None,
            stage_runner=self.runtime,
            write_coordinator=get_business_profile_write_coordinator(storage),
            lease_seconds=30,
        )

    def pause(self, *, reason: str = "operator_request") -> dict[str, Any]:
        control = self.control.request_stop(reason=reason)
        return self._payload(
            action="pause",
            state=str(control.get("state") or "paused"),
            reason=reason,
            control=control,
        )

    async def execute_review_recovery(
        self, plan: Mapping[str, Any], *, knowledge_cutoff: str | None = None,
        max_elapsed_seconds: float = DEFAULT_MAX_ELAPSED_SECONDS,
    ) -> dict[str, Any]:
        """Execute one bounded saved plan through the original queue and writer."""
        from .reads import _record_processing_identity
        from .models import ReportIdentity
        from .runtime import CompanyProfileRuntimeRecordV3
        from .workpaper_review import (ReviewRecoveryLink, prepare_review_recovery, workpaper_hash,
            CURRENT_DRAFT_REVIEW_POLICY, METRIC_LIMIT_POLICY, RECOVERED_REPAIR_POLICY,
            SAVED_REVIEW_RESUME_POLICY, SAVED_WIRE_FOLLOWUP_POLICY, REVIEW_OWNER_BINDING_FLAG, REVIEW_OWNER_BINDING_POLICY)

        instrument = str(plan.get("instrument_id") or "")
        base = self.reads._latest_by_instrument(work_id=plan.get("reading_work_id"), include_enrichments=True).get(instrument)
        if (not isinstance(base, CompanyProfileRuntimeRecordV3)
            or base.report.model_dump(mode="json") != plan.get("report")
            or workpaper_hash(base.workpaper) != plan.get("workpaper_sha256")):
            raise ValueError("review recovery reading/report/hash changed")
        source_recheck_policy = plan.get("source_recheck_policy")
        saved_response = source_recheck_policy in {SAVED_REVIEW_RESUME_POLICY, SAVED_WIRE_FOLLOWUP_POLICY}
        if saved_response and self.processing_identity.get(REVIEW_OWNER_BINDING_FLAG) != REVIEW_OWNER_BINDING_POLICY:
            raise ValueError("saved response resume requires its explicit owner binding policy")
        is_current = source_recheck_policy == CURRENT_DRAFT_REVIEW_POLICY
        recovered = source_recheck_policy == RECOVERED_REPAIR_POLICY
        saved_identity = _record_processing_identity(base)
        continuing_current = source_recheck_policy is None and saved_identity.get("source_recheck_policy") == CURRENT_DRAFT_REVIEW_POLICY
        old_link = ReviewRecoveryLink.model_validate(saved_identity["workpaper_review_recovery"]) if continuing_current or recovered else None
        link = ReviewRecoveryLink(request_id=plan.get("request_id"), base_work_id=base.work_id,
            base_workpaper_sha256=workpaper_hash(base.workpaper), report=base.report,
            plan_sha256=_stable_hash(dict(plan)), prior_use_review=base.workpaper.use_review,
            current_draft_policy=RECOVERED_REPAIR_POLICY if recovered else CURRENT_DRAFT_REVIEW_POLICY if is_current or continuing_current else None,
            prior_quality_review=base.workpaper.quality_review if is_current or continuing_current or recovered else None,
            current_seed_work_id=(old_link.current_seed_work_id or old_link.base_work_id) if old_link else None,
            current_seed_workpaper_sha256=(old_link.current_seed_workpaper_sha256 or old_link.base_workpaper_sha256) if old_link else None)
        for path in self.reads.namespace_root.glob("*.json"):
            try:
                prior = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text(encoding="utf-8"))
                raw = _record_processing_identity(prior).get("workpaper_review_recovery")
                saved = ReviewRecoveryLink.model_validate(raw) if raw else None
            except (OSError, ValueError):
                continue
            if saved and prior.report.instrument_id == instrument and saved.request_id == link.request_id:
                if saved != link:
                    raise ValueError("review recovery request_id already names another plan")
                return {"action": "review_recovery", "state": "already_processed", "work_id": prior.work_id,
                    "review_status": prior.workpaper.quality_review.status if prior.workpaper.quality_review else "not_reviewed",
                    "production_authorization": PRODUCTION_AUTHORIZATION}
        required_policy = METRIC_LIMIT_POLICY if is_current or recovered or saved_response else source_recheck_policy
        if required_policy is not None and self.processing_identity.get("workpaper_metric_limit_policy") != required_policy:
            raise ValueError("explicit source recheck requires its new review processing policy")
        current = self.reads.plan_review_recovery(instrument, request_id=link.request_id, reading_work_id=base.work_id,
            source_recheck_policy=source_recheck_policy, saved_review_input=plan.get("saved_review_input"))
        if current != dict(plan) or current["state"] != "planned":
            raise ValueError("review recovery plan is stale, blocked or already superseded")
        if (self.processing_identity.get("reading_strategy") != "chapter_workpaper_v1"
            or not self.processing_identity.get("workpaper_review_policy") or self.provider is None
            or self.token_budget <= 0 or not 0 < max_elapsed_seconds < float("inf")):
            raise ValueError("review recovery requires a provider and finite budget")
        if self.processing_identity.get("execution_mode") == "provider" and self.execution_budget is None:
            raise ValueError("real review recovery requires an explicit execution budget")
        if self.execution_budget is not None:
            max_elapsed_seconds = min(max_elapsed_seconds, self.execution_budget.remaining_time())
            if max_elapsed_seconds <= 0:
                raise ValueError("review recovery budget is exhausted")
        self._ensure_publication_allows_writes()
        seed, resume, receipts = self.reads._prepare_review_recovery(base, source_recheck_policy=source_recheck_policy,
            saved_review_input=plan.get("saved_review_input"))
        from .workpaper_semantic_policy import (
            SEMANTIC_BOUNDARY_FLAG, PRIOR_READING_SCOPES_FLAG, resolve_semantic_boundary_policy,
        )

        boundary_policy = resolve_semantic_boundary_policy(
            self.processing_identity.get(SEMANTIC_BOUNDARY_FLAG), saved_identity.get(SEMANTIC_BOUNDARY_FLAG),
            retained=resume is not None or saved_response)
        old_identity, old_hash = self.processing_identity, self.processing_identity_hash
        old_source, old_runtime_source = self.page_source, self.runtime.page_source
        identity = {key: value for key, value in old_identity.items() if key not in {
            "review_resume_hash", "workpaper_extraction_resume_hash", "workpaper_enrichment",
            "workpaper_review_execution", "workpaper_selection_only"}}
        digest = lambda value: hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
        identity.update(workpaper_review_recovery=link.model_dump(mode="json"),
            review_existing_draft_hash=workpaper_hash(seed), review_seed_receipts_hash=digest(receipts))
        if boundary_policy is not None:
            identity[SEMANTIC_BOUNDARY_FLAG] = boundary_policy
            if PRIOR_READING_SCOPES_FLAG in saved_identity:
                identity[PRIOR_READING_SCOPES_FLAG] = saved_identity[PRIOR_READING_SCOPES_FLAG]
        # A continuation replays the recorded input contract, not whichever
        # metric acceptance policy a later operator happens to default to.
        from .workpaper_metric_format import METRIC_FORMAT_FLAG

        if source_recheck_policy is None:
            from .workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY
            from .workpaper_review import REVIEW_POLICY, SUBJECT_LIMIT_FLAG, SUBJECT_LIMIT_POLICY

            identity.pop(SUBJECT_LIMIT_FLAG, None)
            if saved_identity.get(SUBJECT_LIMIT_FLAG) is not None:
                identity[SUBJECT_LIMIT_FLAG] = saved_identity[SUBJECT_LIMIT_FLAG]
            saved_review_policy = saved_identity.get("workpaper_review_policy")
            if (saved_review_policy is None and base.workpaper.generation is not None
                and base.workpaper.generation.local_complete_consumption is not None):
                # Local consumption has no executing review policy. This new
                # explicitly requested review supplies its own compatible one.
                saved_review_policy = old_identity.get("workpaper_review_policy")
            explicit_focused_upgrade = (
                resume is None
                and old_identity.get("workpaper_review_policy") == WORKPAPER_FOCUSED_REVIEW_POLICY
                and identity.get(SUBJECT_LIMIT_FLAG) == SUBJECT_LIMIT_POLICY
            )
            identity["workpaper_review_policy"] = (
                resume["review_policy_version"] if resume is not None
                else WORKPAPER_FOCUSED_REVIEW_POLICY if explicit_focused_upgrade
                else saved_review_policy or REVIEW_POLICY
            )
            saved_policy = saved_identity.get(METRIC_FORMAT_FLAG)
            identity.pop(METRIC_FORMAT_FLAG, None)
            if saved_policy is not None:
                identity[METRIC_FORMAT_FLAG] = saved_policy
        if saved_response:
            # Bind the original source/schema policies; only the explicit ID
            # ownership consumer changes. No initial review or follow-up read.
            for key in ("prompt_version", "preprocessing_version", "section_guide_version",
                "workpaper_review_policy", "workpaper_metric_limit_policy", METRIC_FORMAT_FLAG,
                "workpaper_subject_scope_limit_policy", "workpaper_business_role_review_policy"):
                identity.pop(key, None)
                if key in saved_identity:
                    identity[key] = saved_identity[key]
            identity["source_recheck_policy"] = source_recheck_policy
            identity["saved_review_input_binding"] = {k: v for k, v in plan["saved_review_input"].items()
                if k != "original_seed"}
        if is_current:
            identity.update(source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY,
                current_review_binding=plan["current_review_binding"])
        elif recovered:
            # Replay the original source/input contract. The explicit new
            # continuation policy is carried by the recovery link and plan.
            identity.update(source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY,
                current_review_binding=plan["current_review_binding"])
        elif continuing_current:
            identity.update(source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY,
                current_review_binding=saved_identity["current_review_binding"])
        enrichment = _record_processing_identity(base).get("workpaper_enrichment")
        if enrichment:
            identity["workpaper_enrichment"] = enrichment
        # Replay the parent's schema/context, but execution is opt-in for this
        # invocation only. A saved FOLLOW bit never authorizes another pass.
        for key in (SOURCE_ACQUISITION_FLAG, SOURCE_REQUEST_CONTEXT_FLAG):
            if key in saved_identity:
                identity[key] = saved_identity[key]
            elif key == SOURCE_REQUEST_CONTEXT_FLAG:
                identity.pop(key, None)
        identity.pop(SOURCE_FOLLOW_UP_FLAG, None)  # Dispatch permission stays on this service, outside review input.
        if resume is not None:
            identity["review_resume_hash"] = digest(resume)

        def saved_source(item):
            loaded = old_source(item)
            if not loaded:
                raise ValueError("review recovery source differs from its bound report")
            if ReportIdentity.model_validate(loaded.get("report")) != base.report:
                if not isinstance(old_source, OfficialAnnualReportPageSource):
                    raise ValueError("review recovery source differs from its bound report")
                loaded = old_source.bind_saved_report_alias(loaded, item, base)
            loaded = {key: value for key, value in loaded.items() if key != "workpaper_extraction_resume"}
            return {**loaded, "review_seed": seed.model_dump(mode="json"), "review_resume": resume,
                    "review_seed_receipts": receipts}

        self.processing_identity, self.processing_identity_hash = identity, _stable_hash(identity)
        self.page_source = self.runtime.page_source = saved_source
        try:
            result = await self._run(knowledge_cutoff=_knowledge_cutoff(knowledge_cutoff),
                instrument_ids=(instrument,), max_items=1, max_elapsed_seconds=float(max_elapsed_seconds),
                enqueue=True, limit_drain_to_enqueued=True)
            return {**result, "action": "review_recovery", "recovery_plan": dict(plan)}
        finally:
            self.processing_identity, self.processing_identity_hash = old_identity, old_hash
            self.page_source, self.runtime.page_source = old_source, old_runtime_source

    async def execute_review_batch(
        self, plans: Sequence[Mapping[str, Any]], *, knowledge_cutoff: str | None = None,
        max_elapsed_seconds: float = DEFAULT_MAX_ELAPSED_SECONDS,
    ) -> dict[str, Any]:
        """Consume a bounded saved work list; never extract or mint retry IDs.

        Persisted per-plan successors are the restart checkpoint. Reusing the
        same list skips processed requests, even if their old review failed.
        This pause concerns only the review list, not other first-read tasks.
        """
        from .workpaper_review import consecutive_review_failure

        seconds = float(max_elapsed_seconds)
        if not plans or not 0 < seconds < float("inf"):
            raise ValueError("review batch requires explicit plans and finite time")
        saved = [json.loads(json.dumps(dict(plan))) for plan in plans]
        instruments = [plan.get("instrument_id") for plan in saved]
        request_ids = [plan.get("request_id") for plan in saved]
        if (any(not isinstance(value, str) or not value for value in [*instruments, *request_ids])
            or len(set(instruments)) != len(saved) or len(set(request_ids)) != len(saved)):
            raise ValueError("review batch requires one distinct bound request per stock")
        if self.processing_identity.get(SOURCE_FOLLOW_UP_FLAG) is True and len(saved) != 1:
            raise ValueError("source follow-up requires one bound stock")
        if self.execution_budget is not None:
            seconds = min(seconds, self.execution_budget.remaining_time())
        if seconds <= 0:
            raise ValueError("review batch budget is exhausted")
        cutoff = _knowledge_cutoff(knowledge_cutoff)
        deadline = time.monotonic() + seconds
        self.control.begin(action="review_batch", run_id="review-batch-" + uuid.uuid4().hex[:12],
            parameters={"request_ids": request_ids, "instrument_ids": instruments,
                        "knowledge_cutoff": cutoff, "max_elapsed_seconds": seconds})
        items, reviews, stop_reason = [], [], None
        for plan in saved:
            row = {key: plan[key] for key in ("instrument_id", "request_id")}
            if stop_reason is None and (time.monotonic() >= deadline or self._should_stop_run()):
                stop_reason = "review_batch_time_budget_or_stop_requested"
            if stop_reason is not None:
                items.append({**row, "state": "deferred", "reason": stop_reason})
                continue
            if plan.get("state") != "planned":
                items.append({**row, "state": "skipped", "reason": "plan_not_executable",
                              "plan_state": plan.get("state")})
                continue
            try:
                result = await self.execute_review_recovery(plan, knowledge_cutoff=cutoff,
                    max_elapsed_seconds=max(0.0, deadline - time.monotonic()))
            except (ValueError, FileNotFoundError) as exc:
                # Contract/source inspection is not a reviewer outage or a retry.
                items.append({**row, "state": "blocked", "reason": "review_plan_or_source_invalid",
                              "error_type": type(exc).__name__})
                continue
            work_ids = result.get("enqueue", {}).get("work_ids") or ()
            work_id = result.get("work_id") or (work_ids[0] if len(work_ids) == 1 else None)
            record = self.reads._latest_by_instrument(work_id=work_id, include_enrichments=True).get(
                row["instrument_id"]) if work_id else None
            paper = getattr(record, "workpaper", None)
            review = paper.quality_review if paper is not None else None
            items.append({**row, "state": result["state"], "work_id": work_id,
                          "review_status": review.status if review is not None else "not_reviewed"})
            if self.processing_identity.get(SOURCE_FOLLOW_UP_FLAG) is True:
                items[-1]["source_gap_follow_up"] = await self._source_gap_follow_up(
                    record, knowledge_cutoff=cutoff, deadline=deadline)
            if result["state"] != "already_processed":
                # Reused/skipped requests are neither new failures nor evidence
                # of a healthy channel; count adjacency among new reviews only.
                reviews.append((row["instrument_id"], review))
                stop_reason = consecutive_review_failure(tuple(reviews[-2:]))
            if result["state"] in {"paused", "failed"}:
                stop_reason = stop_reason or "review_task_" + result["state"]
        result = {"action": "review_batch", "state": "paused" if stop_reason else "completed",
                  "items": items, "stop_reason": stop_reason,
                  "remaining_request_ids": [item["request_id"] for item in items if item["state"] == "deferred"],
                  "research_only": True, "production_authorization": PRODUCTION_AUTHORIZATION}
        if self.processing_identity.get(SOURCE_FOLLOW_UP_FLAG) is True:
            for item in items:
                follow = item.get("source_gap_follow_up", {})
                if result["state"] == "paused":
                    continue
                if follow.get("state") in {"paused", "failed", "incomplete"}:
                    result["state"] = follow["state"]
                elif result["state"] == "completed" and follow.get("review_status") in {"incomplete", "failed", "not_reviewed"}:
                    result["state"] = "incomplete"
                elif result["state"] == "completed" and item.get("review_status") in {"incomplete", "failed", "not_reviewed"}:
                    result["state"] = "incomplete"
        self.control.finish(state=result["state"], result=result)
        return result

    async def _source_gap_follow_up(self, record, *, knowledge_cutoff: str, deadline: float) -> dict[str, Any]:
        """Consume saved reviewer questions once through the existing enrich owner."""
        from .reads import _record_processing_identity
        from .runtime import CompanyProfileRuntimeRecordV3
        from .workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY
        from .workpaper_enrichment import EnrichmentTarget
        from .workpaper_review import initial_review_calls_valid, workpaper_hash

        if not isinstance(record, CompanyProfileRuntimeRecordV3):
            return {"state": "incomplete", "reason": "reviewed_record_not_saved"}
        quality = record.workpaper.quality_review
        if (quality is None or quality.source_acquisition_policy != SOURCE_ACQUISITION_POLICY
            or _record_processing_identity(record).get(SOURCE_ACQUISITION_FLAG) != SOURCE_ACQUISITION_POLICY
            or not initial_review_calls_valid(record.workpaper)):
            return {"state": "not_needed", "reason": "no_valid_source_review"}
        core_only = quality.policy_version == WORKPAPER_FOCUSED_REVIEW_POLICY
        requests, seen = [], set()
        for value in quality.source_requests:
            raw = value.model_dump(mode="json") if hasattr(value, "model_dump") else value
            if (not isinstance(raw, Mapping) or not isinstance(raw.get("request_id"), str)
                or not raw["request_id"] or raw.get("priority") not in {"core", "supplementary"}
                or not isinstance(raw.get("reason"), str) or not raw["reason"].strip()):
                continue
            if core_only and raw["priority"] != "core":
                continue
            try:
                target = EnrichmentTarget.model_validate({key: raw.get(key) for key in ("element", "question")})
            except ValueError:
                continue
            binding = (target.element, target.question)
            if binding not in seen:
                requests.append(dict(raw))
                seen.add(binding)
        requests.sort(key=lambda request: request["priority"] != "core")
        requests = requests[:6]
        if not requests:
            return {"state": "not_needed", "reason": (
                "no_core_source_requests" if core_only else "no_valid_source_requests")}
        parent_hash = workpaper_hash(record.workpaper)
        request_id = "source-gap-" + _stable_hash({"work_id": record.work_id, "workpaper_sha256": parent_hash})
        try:
            planned = self.reads.plan_enrichment(record.report.instrument_id, request_id=request_id,
                base_work_id=record.work_id,
                targets=[{key: request[key] for key in ("element", "question")} for request in requests])
            plan = planned["enrichment_plan"]
            # Persisted children and the original queue identity are the only
            # checkpoints. Even a failed saved child consumes this single pass.
            current = self.reads.research_profile(record.report.instrument_id)
            prior = next((reading for reading in reversed(current["readings"])
                if reading["enrichment"] == plan and not reading.get("superseded_by_review_work_id")), None)
            if prior is not None:
                return {"state": "already_processed", "work_id": prior["work_id"], "enrichment_plan": plan,
                    "review_status": prior["review_status"]}
            if time.monotonic() >= deadline or self._should_stop_run():
                return {"state": "paused", "reason": "source_follow_up_time_budget_or_stop_requested"}
            if self.execution_budget is not None:
                self.execution_budget.remaining()
                if self.execution_budget.max_requests - self.execution_budget.snapshot()["physical_requests"] < 3:
                    return {"state": "incomplete", "reason": "source_follow_up_requires_three_physical_requests"}
            result = await self.execute("enrich", knowledge_cutoff=knowledge_cutoff,
                instrument_ids=(record.report.instrument_id,), enrichment_plan=plan,
                max_items=1, max_elapsed_seconds=deadline - time.monotonic())
            work_ids = result.get("enqueue", {}).get("work_ids") or ()
            child = self.reads._latest_by_instrument(work_id=work_ids[0], include_enrichments=True).get(
                record.report.instrument_id) if len(work_ids) == 1 else None
            review = child.workpaper.quality_review if child is not None else None
            state = result["state"]
            if state == "completed" and (review is None or review.status in {"failed", "incomplete"}):
                state = "incomplete"
            return {"state": state, "enrichment_plan": plan,
                "work_id": child.work_id if child is not None else None,
                "review_status": review.status if review else "not_reviewed"}
        except Exception as exc:
            logger.exception("Source follow-up retained parent work_id=%s", record.work_id)
            return {"state": "incomplete" if isinstance(exc, (TimeoutError, LlmDeadlineExceededError)) else "failed",
                "reason": "source_follow_up_failed_parent_retained", "error_type": type(exc).__name__}

    async def _run_source_gap_follow_up(self, *, instrument_ids: tuple[str, ...], knowledge_cutoff: str,
                                      max_elapsed_seconds: float) -> dict[str, Any]:
        """Save a readable first draft, then use the disk reader's original review plan."""
        from .workpaper_review import workpaper_hash

        if len(instrument_ids) != 1:
            raise ValueError("source follow-up run requires one explicit stock")
        deadline = time.monotonic() + max_elapsed_seconds
        first = await self.execute("first_read", instrument_ids=instrument_ids,
            knowledge_cutoff=knowledge_cutoff, max_items=1, max_elapsed_seconds=max_elapsed_seconds)
        result = {**first, "action": "run", "first_read": first}
        work_ids = first.get("enqueue", {}).get("work_ids") or ()
        record = self.reads._latest_by_instrument(work_id=work_ids[0], include_enrichments=True).get(
            instrument_ids[0]) if len(work_ids) == 1 else None
        if first["state"] in {"paused", "failed"}:
            result.update(state=first["state"], stop_reason="first_read_" + first["state"])
        elif record is None or not any(row["fact"] is not None and row["reading_work_id"] == record.work_id
            for row in self.reads.research_profile(instrument_ids[0])["facts"]):
            result.update(state="incomplete", stop_reason="first_draft_not_readable")
        elif first["state"] != "completed" or time.monotonic() >= deadline or self._should_stop_run():
            result.update(state="paused", stop_reason="review_time_budget_or_stop_requested")
        else:
            try:
                request_id = "source-review-" + _stable_hash({"work_id": record.work_id,
                    "workpaper_sha256": workpaper_hash(record.workpaper)})
                plan = self.reads.plan_review_recovery(instrument_ids[0], request_id=request_id,
                    reading_work_id=record.work_id)
                result["review_plan"] = plan
                batch = await self.execute_review_batch((plan,), knowledge_cutoff=knowledge_cutoff,
                    max_elapsed_seconds=deadline - time.monotonic())
                result.update(state=batch["state"], review_batch=batch)
            except Exception as exc:
                logger.exception("Source-review continuation retained first draft work_id=%s", record.work_id)
                result.update(state="incomplete", stop_reason="review_failed_first_draft_retained", error_type=type(exc).__name__)
        self.control.finish(state=result["state"], result=result)
        result["control"] = self.control.read()
        return result

    async def execute(
        self,
        action: str,
        *,
        knowledge_cutoff: str | None = None,
        instrument_ids: Sequence[str] | str | None = None,
        max_items: int = DEFAULT_MAX_ITEMS,
        token_budget: int | None = None,
        max_elapsed_seconds: float = DEFAULT_MAX_ELAPSED_SECONDS,
        reason: str = "operator_request",
        output_directory: str | Path | None = None,
        candidate_registry: AShareCandidateRegistry | None = None,
        live_plan: CompanyProfileLivePlan | None = None,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
        plan_directory: str | Path | None = None,
        enrichment_plan: Mapping[str, Any] | None = None,
        review_plans: Sequence[Mapping[str, Any]] | None = None,
    ) -> dict[str, Any]:
        normalized = str(action or "").strip().lower()
        if normalized in {"first_read", "review_batch"} and not 0 < max_elapsed_seconds < float("inf"):
            raise ValueError(f"{normalized} requires a finite positive time budget")
        if self.execution_budget is not None and normalized in {"run", "resume", "enrich", "first_read", "review_batch"}:
            max_elapsed_seconds = min(
                max_elapsed_seconds, self.execution_budget.remaining_time()
            )
        if processing_identity:
            self.processing_identity = dict(processing_identity)
            self.processing_identity_hash = _stable_hash(self.processing_identity)
        if plan_directory is not None:
            self.plan_directory = Path(plan_directory)
        if normalized not in PUBLISHED_ACTIONS:
            raise ValueError(
                "unsupported company-profile task action "
                f"{action!r}; published actions: {', '.join(PUBLISHED_ACTIONS)}"
            )
        cutoff = _knowledge_cutoff(knowledge_cutoff)
        instruments = _normalize_instrument_ids(instrument_ids)
        if token_budget is not None:
            self.token_budget = max(0, int(token_budget))
        if normalized == "preview":
            return self._preview(knowledge_cutoff=cutoff, instrument_ids=instruments)
        if normalized == "status":
            return self._status()
        if normalized == "pause":
            return self.pause(reason=reason)
        if normalized == "query":
            return self._query(
                instrument_ids=instruments,
                processing_identity=processing_identity,
                work_id=work_id,
            )
        if normalized == "export":
            return self._export(
                instrument_ids=instruments,
                output_directory=output_directory,
                processing_identity=processing_identity,
                work_id=work_id,
            )
        if normalized == "review_batch":
            if not review_plans:
                raise ValueError("review batch requires explicit saved plans")
            if instruments and set(instruments) != {plan.get("instrument_id") for plan in review_plans}:
                raise ValueError("review batch stock scope differs from saved plans")
            self._ensure_publication_allows_writes()
            return await self.execute_review_batch(review_plans, knowledge_cutoff=cutoff,
                max_elapsed_seconds=float(max_elapsed_seconds))
        if normalized == "run" and self.processing_identity.get(SOURCE_FOLLOW_UP_FLAG) is True:
            return await self._run_source_gap_follow_up(instrument_ids=instruments,
                knowledge_cutoff=cutoff, max_elapsed_seconds=float(max_elapsed_seconds))
        if normalized == "first_read":
            if (not instruments or int(max_items) <= 0
                or self.processing_identity.get("reading_strategy") != "chapter_workpaper_v1"
                or not self.processing_identity.get("workpaper_review_policy") or self.provider is None
                or self.token_budget <= 0 or max_elapsed_seconds <= 0):
                raise ValueError("first_read requires explicit stocks, a workpaper review provider and finite budget")
            if self.processing_identity.get("execution_mode") == "provider" and self.execution_budget is None:
                raise ValueError("real first_read requires an explicit execution budget")
            if (self.processing_identity.get("workpaper_review_execution") not in {None, "deferred"}
                or any(key in self.processing_identity for key in (
                    "workpaper_enrichment", "workpaper_review_recovery", "review_existing_draft_hash",
                    "review_resume_hash"))
                or (self.processing_identity.get("workpaper_extraction_resume_hash")
                    and self.processing_identity.get("workpaper_selection_only") is not True)):
                raise ValueError("first_read requires a fresh reading identity, not a continuation")
            if self.plan_directory is not None:
                require_explicit_m4_plan(self.plan_directory)
            self._ensure_publication_allows_writes()
            if first_expansion_should_constrain_run(self.checkpoint_root):
                raise ValueError("first_read cannot bypass an active first-expansion plan")
            previous, previous_hash = self.processing_identity, self.processing_identity_hash
            self.processing_identity = {**previous, "workpaper_review_execution": "deferred"}
            self.processing_identity_hash = _stable_hash(self.processing_identity)
            try:
                return await self._run(knowledge_cutoff=cutoff, instrument_ids=tuple(dict.fromkeys(instruments)),
                    max_items=int(max_items), max_elapsed_seconds=float(max_elapsed_seconds), enqueue=True,
                    limit_drain_to_enqueued=True, action="first_read")
            finally:
                self.processing_identity, self.processing_identity_hash = previous, previous_hash
        if normalized == "enrich":
            from .workpaper_enrichment import WorkpaperEnrichmentPlan
            from .workpaper_review import workpaper_hash

            plan = WorkpaperEnrichmentPlan.model_validate(enrichment_plan)
            if instruments != (plan.report.instrument_id,):
                raise ValueError("enrichment requires exactly its one bound stock")
            if (self.processing_identity.get("reading_strategy") != "chapter_workpaper_v1"
                or not self.processing_identity.get("workpaper_review_policy") or self.provider is None
                or self.token_budget <= 0 or not 0 < max_elapsed_seconds < float("inf")):
                raise ValueError("enrichment requires an explicit workpaper review provider and finite budget")
            if self.processing_identity.get("execution_mode") == "provider" and self.execution_budget is None:
                raise ValueError("real enrichment requires an explicit execution budget")
            current = self.reads.research_profile(plan.report.instrument_id)
            prior = next((r["enrichment"] for r in current["readings"]
                          if r["enrichment"] and r["enrichment"]["request_id"] == plan.request_id), None)
            if prior is not None and prior != plan.model_dump(mode="json"):
                raise ValueError("enrichment request_id already names a different reading")
            if plan.base_work_id not in {r["work_id"] for r in current["readings"]}:
                raise ValueError("enrichment base is outside the current same-report lineage")
            base = self.reads._latest_by_instrument(work_id=plan.base_work_id, include_enrichments=True)[plan.report.instrument_id]
            if base.report != plan.report or workpaper_hash(base.workpaper) != plan.base_workpaper_sha256:
                raise ValueError("enrichment base report or content hash changed")
            self._ensure_publication_allows_writes()
            previous = self.processing_identity
            previous_hash = self.processing_identity_hash
            from .workpaper_llm import ENRICHMENT_UNREAD_RECOVERY

            self.processing_identity = {**{key: value for key, value in previous.items() if key not in {
                "workpaper_extraction_resume_hash", "workpaper_selection_only"}},
                "workpaper_enrichment": plan.model_dump(mode="json"),
                "enrichment_unread_recovery": ENRICHMENT_UNREAD_RECOVERY}
            from .reads import _record_processing_identity

            for key in (SOURCE_ACQUISITION_FLAG, SOURCE_REQUEST_CONTEXT_FLAG, SOURCE_FOLLOW_UP_FLAG):
                self.processing_identity.pop(key, None)
            parent_identity = _record_processing_identity(base)
            from .workpaper_semantic_policy import (
                SEMANTIC_BOUNDARY_FLAG, PRIOR_READING_SCOPES_FLAG, resolve_semantic_boundary_policy,
            )

            boundary_policy = resolve_semantic_boundary_policy(
                previous.get(SEMANTIC_BOUNDARY_FLAG), parent_identity.get(SEMANTIC_BOUNDARY_FLAG))
            if boundary_policy is not None:
                self.processing_identity[SEMANTIC_BOUNDARY_FLAG] = boundary_policy
                self.processing_identity[PRIOR_READING_SCOPES_FLAG] = [
                    {key: reading[key] for key in ("work_id", "workpaper_sha256", "reading_scope")}
                    for reading in current["readings"] if not reading.get("superseded_by_review_work_id")]
            parent_policy = parent_identity.get(SOURCE_ACQUISITION_FLAG)
            if parent_policy == SOURCE_ACQUISITION_POLICY:
                self.processing_identity[SOURCE_ACQUISITION_FLAG] = parent_policy
                self.processing_identity[SOURCE_FOLLOW_UP_FLAG] = False
                self.processing_identity.pop(SOURCE_REQUEST_CONTEXT_FLAG, None)
                quality = base.workpaper.quality_review
                requests = ([request.model_dump(mode="json") for request in quality.source_requests]
                    if quality is not None and quality.source_acquisition_policy == parent_policy else [])
                origin = base
                matched = [request for target in plan.targets for request in requests
                    if (request["element"], request["question"]) == (target.element, target.question)]
                saved_context = parent_identity.get(SOURCE_REQUEST_CONTEXT_FLAG)
                if not matched and parent_identity.get("workpaper_enrichment") and isinstance(saved_context, Mapping):
                    origin_id = saved_context.get("parent_work_id")
                    if isinstance(origin_id, str) and origin_id in {r["work_id"] for r in current["readings"]}:
                        candidate = self.reads._latest_by_instrument(work_id=origin_id, include_enrichments=True).get(
                            plan.report.instrument_id)
                        origin_quality = candidate.workpaper.quality_review if candidate is not None else None
                        if (candidate is not None and candidate.report == plan.report
                            and workpaper_hash(candidate.workpaper) == saved_context.get("parent_workpaper_sha256")
                            and candidate.report.model_dump(mode="json") == saved_context.get("report")
                            and origin_quality is not None and origin_quality.source_acquisition_policy == parent_policy
                            and _record_processing_identity(candidate).get(SOURCE_ACQUISITION_FLAG) == parent_policy
                            and isinstance(saved_context.get("requests"), (list, tuple))):
                            origin = candidate
                            requests = [request.model_dump(mode="json") for request in origin_quality.source_requests
                                if request.model_dump(mode="json") in saved_context["requests"]]
                            matched = [request for target in plan.targets for request in requests
                                if (request["element"], request["question"]) == (target.element, target.question)]
                if matched:
                    self.processing_identity[SOURCE_REQUEST_CONTEXT_FLAG] = {
                        "parent_work_id": origin.work_id, "parent_workpaper_sha256": workpaper_hash(origin.workpaper),
                        "report": plan.report.model_dump(mode="json"), "requests": matched}
            self.processing_identity_hash = _stable_hash(self.processing_identity)
            try:
                result = await self._run(knowledge_cutoff=cutoff, instrument_ids=instruments,
                    max_items=1, max_elapsed_seconds=float(max_elapsed_seconds), enqueue=True,
                    limit_drain_to_enqueued=True)
                return {**result, "action": "enrich", "enrichment_plan": plan.model_dump(mode="json")}
            finally:
                self.processing_identity = previous
                self.processing_identity_hash = previous_hash
        registry = candidate_registry or self.candidate_registry
        plan = live_plan or self.live_plan
        if normalized in {"run", "resume"}:
            if self.plan_directory is not None:
                require_explicit_m4_plan(self.plan_directory)
            self._ensure_publication_allows_writes()
            if first_expansion_should_constrain_run(self.checkpoint_root):
                if registry is None:
                    access = self.repository.shared_asset_access
                    registry = load_official_task_candidate_registry(
                        as_of=cutoff,
                        storage=self.storage,
                        shared_asset_access=access,
                    )
                return await self._run_first_expansion(
                    action=normalized,
                    knowledge_cutoff=cutoff,
                    registry=registry,
                )
        if normalized == "run" and registry is not None:
            return await self._run_live(
                knowledge_cutoff=cutoff,
                instrument_ids=instruments,
                max_items=int(max_items),
                max_elapsed_seconds=float(max_elapsed_seconds),
                token_budget=self.token_budget,
                registry=registry,
                live_plan=plan,
            )
        if normalized == "run":
            return await self._run(
                knowledge_cutoff=cutoff,
                instrument_ids=instruments,
                max_items=int(max_items),
                max_elapsed_seconds=float(max_elapsed_seconds),
                enqueue=True,
                limit_drain_to_enqueued=(self.processing_identity.get("local_format_only") is True
                    or self.processing_identity.get("workpaper_explicit_run") is True),
            )
        return await self._run(
            knowledge_cutoff=cutoff,
            instrument_ids=instruments,
            max_items=int(max_items),
            max_elapsed_seconds=float(max_elapsed_seconds),
            enqueue=False,
        )

    def _preview(
        self,
        *,
        knowledge_cutoff: str,
        instrument_ids: Sequence[str],
    ) -> dict[str, Any]:
        preview = self.repository.preview_latest_annual(
            knowledge_cutoff=knowledge_cutoff,
            instrument_ids=instrument_ids,
        )
        return self._payload(
            action="preview",
            state="idle",
            **preview,
        )

    def _status(self) -> dict[str, Any]:
        return self._payload(
            action="status",
            state=str(self.control.read().get("state") or "idle"),
        )

    def _query(
        self,
        *,
        instrument_ids: Sequence[str],
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
    ) -> dict[str, Any]:
        result = self.reads.query(
            instrument_ids,
            processing_identity=processing_identity,
            work_id=work_id,
        )
        return self._payload(**result)

    def _export(
        self,
        *,
        instrument_ids: Sequence[str],
        output_directory: str | Path | None,
        processing_identity: Mapping[str, Any] | None = None,
        work_id: str | None = None,
    ) -> dict[str, Any]:
        result = self.reads.export(
            instrument_ids,
            export_directory=output_directory,
            processing_identity=processing_identity,
            work_id=work_id,
        )
        return self._payload(**result)

    async def _run_live(
        self,
        *,
        knowledge_cutoff: str,
        instrument_ids: Sequence[str],
        max_items: int,
        max_elapsed_seconds: float,
        token_budget: int,
        registry: AShareCandidateRegistry,
        live_plan: CompanyProfileLivePlan | None,
    ) -> dict[str, Any]:
        plan = live_plan or record_company_profile_live_plan(
            max_companies_this_round=max_items,
            token_budget=token_budget,
            max_elapsed_seconds=max_elapsed_seconds,
        )
        selected = select_live_run_targets(
            registry,
            plan,
            instrument_ids=instrument_ids,
        )

        def attach_live_run(
            result: dict[str, Any],
            enqueue_result: Mapping[str, Any],
        ) -> None:
            delivered, incomplete = self._this_round_live_outcomes(
                selected,
                tuple(enqueue_result.get("work_ids") or ()),
            )
            batch_plan = load_m4_next_batch_plan(
                self.checkpoint_root, plan_directory=self.plan_directory
            )
            frozen_ids = (
                {report.instrument_id for report in batch_plan.reports}
                if batch_plan is not None
                else set()
            )
            if batch_plan is not None and frozen_ids.intersection(selected):
                report = self._persist_m4_batch_live_run(
                    batch_plan=batch_plan,
                    live_plan=plan,
                    registry=registry,
                    knowledge_cutoff=knowledge_cutoff,
                )
            else:
                report = record_live_run_report(
                    plan=plan,
                    registry=registry,
                    selected_instrument_ids=selected,
                    delivered_instrument_ids=delivered,
                    knowledge_cutoff=knowledge_cutoff,
                    incomplete_supplement_ids=incomplete,
                )
                persist_live_run_report(report, self.checkpoint_root)
            result["live_run"] = report.model_dump(mode="json")

        return await self._run(
            knowledge_cutoff=knowledge_cutoff,
            instrument_ids=selected,
            max_items=plan.budget.max_companies_this_round,
            max_elapsed_seconds=plan.budget.max_elapsed_seconds,
            enqueue=True,
            limit_drain_to_enqueued=True,
            attach_result=attach_live_run,
        )

    async def _run_first_expansion(
        self,
        *,
        action: str,
        knowledge_cutoff: str,
        registry: AShareCandidateRegistry,
    ) -> dict[str, Any]:
        state = load_first_expansion_mode(self.checkpoint_root)
        plan = load_first_expansion_plan(self.checkpoint_root)
        if plan is None or not state.plan_id:
            raise ValueError("active first expansion requires a matching plan snapshot")
        if plan.plan_id != state.plan_id:
            raise ValueError("active first expansion plan snapshot does not match")
        if state.delivered:
            return self._payload(
                action=action,
                state="idle",
                first_expansion_idempotent=True,
                first_expansion_plan_id=plan.plan_id,
                knowledge_cutoff=knowledge_cutoff,
            )
        bindings = official_bindings_from_shared_access(
            self.repository.shared_asset_access,
            plan.selected_instrument_ids,
            knowledge_cutoff=knowledge_cutoff,
        )
        refuse_first_expansion_drift(
            plan,
            knowledge_cutoff=knowledge_cutoff,
            registry=registry,
            official_bindings=bindings,
        )

        remembered = state.work_ids
        enqueue = action == "run"
        if enqueue:
            include_work_ids = None
        elif not remembered:
            raise ValueError("active first expansion resume requires frozen work ids")
        else:
            include_work_ids = remembered

        def remember_work_ids(work_ids: Sequence[str]) -> None:
            remember_first_expansion_work_ids(
                self.checkpoint_root,
                work_ids=work_ids,
            )

        def attach_expansion(
            result: dict[str, Any],
            enqueue_result: Mapping[str, Any],
        ) -> None:
            delivered, incomplete = self._this_round_live_outcomes(
                plan.selected_instrument_ids,
                tuple(enqueue_result.get("work_ids") or remembered),
            )
            report = record_live_run_report(
                plan=plan.live_plan,
                registry=registry,
                selected_instrument_ids=plan.selected_instrument_ids,
                delivered_instrument_ids=delivered,
                knowledge_cutoff=knowledge_cutoff,
                incomplete_supplement_ids=incomplete,
                first_expansion_plan_id=plan.plan_id,
                frozen_report_references=plan.reports,
            )
            persist_first_expansion_live_run(report, self.checkpoint_root, plan)
            result["live_run"] = report.model_dump(mode="json")
            result["first_expansion_plan_id"] = plan.plan_id

        result = await self._run(
            knowledge_cutoff=knowledge_cutoff,
            instrument_ids=plan.selected_instrument_ids,
            max_items=plan.live_plan.budget.max_companies_this_round,
            max_elapsed_seconds=plan.live_plan.budget.max_elapsed_seconds,
            enqueue=enqueue,
            limit_drain_to_enqueued=True,
            include_work_ids=include_work_ids,
            remember_work_ids=remember_work_ids if enqueue else None,
            attach_result=attach_expansion,
        )
        outcomes = (result.get("live_run") or {}).get("company_outcomes") or ()
        if outcomes and all(item.get("delivered") for item in outcomes):
            mark_first_expansion_delivery(self.checkpoint_root)
        return result

    def freeze_m4_next_batch_plan(
        self,
        *,
        knowledge_cutoff: str,
        registry: AShareCandidateRegistry | None = None,
        delivered_ids: set[str] | None = None,
        readable: Callable[[Any], bool] | None = None,
        binding_for: Callable[[str], Mapping[str, Any] | None] | None = None,
    ) -> M4NextBatchPlan:
        """Select and freeze this round's plan. Does not enqueue."""

        active_registry = registry or self.candidate_registry
        if active_registry is None:
            access = self.repository.shared_asset_access
            active_registry = load_official_task_candidate_registry(
                as_of=knowledge_cutoff,
                storage=self.storage,
                shared_asset_access=access,
            )
        if delivered_ids is None:
            delivered_ids = delivered_instrument_ids(
                self.output_root,
                self.processing_identity,
            )
        if readable is None:
            readable = self._m4_report_is_locally_readable
        if binding_for is None:

            def binding_for(instrument_id: str) -> Mapping[str, Any] | None:
                return self._m4_official_bindings(
                    (instrument_id,),
                    knowledge_cutoff,
                ).get(instrument_id)

        plan = build_m4_next_batch_plan(
            active_registry.candidates,
            knowledge_cutoff=knowledge_cutoff,
            delivered_instrument_ids=delivered_ids,
            readable=readable,
            binding_for=binding_for,
        )
        save_m4_next_batch_plan(
            self.checkpoint_root, plan, plan_directory=self.plan_directory
        )
        stored = load_m4_next_batch_plan(
            self.checkpoint_root, plan_directory=self.plan_directory
        )
        if stored is None:
            raise ValueError("m4 next batch plan was not readable after freeze")
        return stored

    def _m4_report_is_locally_readable(self, candidate: Any) -> bool:
        if getattr(candidate, "asset_status", None) != "available":
            return False
        report = getattr(candidate, "latest_effective_annual_report", None)
        content_hash = str(getattr(report, "content_hash", "") or "").strip()
        if report is None or not content_hash:
            return False
        access = self.repository.shared_asset_access
        repository = getattr(access, "repository", None)
        getter = getattr(repository, "get_blob", None)
        if not callable(getter):
            return False
        blob = getter(content_hash)
        path_text = getattr(blob, "canonical_path", None) if blob is not None else None
        if not path_text:
            return False
        path = Path(path_text)
        return path.is_file() and path.stat().st_size > 0

    def _apply_m4_next_batch_gate(
        self,
        *,
        plan: M4NextBatchPlan,
        knowledge_cutoff: str,
        instrument_ids: Sequence[str],
    ) -> tuple[str, ...]:
        """Refuse drifted frozen securities and push the remaining budget."""

        frozen_ids = {report.instrument_id for report in plan.reports}
        requested = [item for item in instrument_ids if item in frozen_ids]
        if not requested:
            return tuple(instrument_ids)
        bindings = self._m4_official_bindings(requested, knowledge_cutoff)
        observation = load_m4_next_batch_observation(
            self.checkpoint_root, plan, plan_directory=self.plan_directory
        )
        accepted: list[str] = []
        for instrument_id in instrument_ids:
            report = plan.report_for(instrument_id)
            if report is None:
                accepted.append(instrument_id)
                continue
            reason = drift_reason(
                plan,
                report,
                knowledge_cutoff=knowledge_cutoff,
                binding=bindings.get(instrument_id),
            )
            if reason is None:
                accepted.append(instrument_id)
                continue
            observation = merge_outcome(
                observation,
                M4NextBatchOutcome(
                    instrument_id=instrument_id,
                    status="refused",
                    tokens_consumed=0,
                    reused_scope=False,
                    reason=reason,
                ),
            )
        save_m4_next_batch_observation(
            self.checkpoint_root, observation, plan_directory=self.plan_directory
        )
        remaining = remaining_token_budget(observation)
        self.token_budget = remaining
        self.runtime.apply_token_budget(remaining)
        return tuple(accepted)

    def _m4_official_bindings(
        self,
        instrument_ids: Sequence[str],
        knowledge_cutoff: str,
    ) -> dict[str, dict[str, str]]:
        access = self.repository.shared_asset_access
        getter = getattr(access, "get_effective_asset", None)
        if not callable(getter):
            return {}
        bindings: dict[str, dict[str, str]] = {}
        for instrument_id in instrument_ids:
            try:
                asset = getter(instrument_id, knowledge_cutoff=knowledge_cutoff)
            except (TypeError, ValueError):
                continue
            if not isinstance(asset, Mapping):
                continue
            bindings[instrument_id] = {
                "asset_id": str(asset.get("asset_id") or "").strip(),
                "report_id": str(
                    asset.get("report_id")
                    or asset.get("source_asset_id")
                    or asset.get("filing_id")
                    or asset.get("source_announcement_id")
                    or ""
                ).strip(),
                "report_period": str(asset.get("report_period") or "").strip(),
                "document_version": str(
                    asset.get("document_version") or asset.get("content_hash") or ""
                ).strip(),
            }
        return bindings

    def _record_m4_next_batch_call(
        self,
        *,
        plan: M4NextBatchPlan | None,
        instrument_ids: Sequence[str],
        before_tokens: int,
        work_ids: Sequence[str],
        failed: bool,
        result_state: str,
        delivered_ids: Sequence[str] = (),
    ) -> None:
        if plan is None:
            return
        frozen_ids = {report.instrument_id for report in plan.reports}
        called = [item for item in instrument_ids if item in frozen_ids]
        if not called:
            return
        delta = max(0, self.runtime.fresh_tokens() - before_tokens)
        reused_instruments = set(self.runtime.reused_scopes_by_instrument())
        for work_id in work_ids:
            try:
                item = self.repository.get(str(work_id))
            except KeyError:
                continue
            stages = (item.get("metadata") or {}).get("stage_results") or {}
            if any(result.get("reused_scope_ids") for result in stages.values()):
                reused_instruments.add(str(item.get("instrument_id") or ""))
        observation = load_m4_next_batch_observation(
            self.checkpoint_root, plan, plan_directory=self.plan_directory
        )
        for index, instrument_id in enumerate(called):
            current = observation.outcome_for(instrument_id)
            if current is not None and current.status == "refused":
                continue
            observation = merge_outcome(
                observation,
                M4NextBatchOutcome(
                    instrument_id=instrument_id,
                    status=self._m4_outcome_status(
                        failed=failed,
                        result_state=result_state,
                        delivered=instrument_id in delivered_ids,
                    ),
                    tokens_consumed=delta if index == 0 else 0,
                    reused_scope=instrument_id in reused_instruments,
                    reason="call_failed" if failed else None,
                ),
            )
        save_m4_next_batch_observation(
            self.checkpoint_root, observation, plan_directory=self.plan_directory
        )

    def _m4_outcome_status(
        self,
        *,
        failed: bool,
        result_state: str,
        delivered: bool,
    ) -> str:
        if failed:
            return "failed"
        if delivered:
            return "completed"
        if result_state in {"paused", "failed", "incomplete", "idle"}:
            return result_state
        return "idle"

    def _persist_m4_batch_live_run(
        self,
        *,
        batch_plan: M4NextBatchPlan,
        live_plan: CompanyProfileLivePlan,
        registry: AShareCandidateRegistry,
        knowledge_cutoff: str,
    ):
        observation = load_m4_next_batch_observation(
            self.checkpoint_root, batch_plan, plan_directory=self.plan_directory
        )
        selected = tuple(
            report.instrument_id
            for report in batch_plan.reports
            if observation.outcome_for(report.instrument_id) is not None
        )
        delivered = tuple(
            instrument_id
            for instrument_id in selected
            if observation.outcome_for(instrument_id).status == "completed"
        )
        report = record_live_run_report(
            plan=live_plan,
            registry=registry,
            selected_instrument_ids=selected,
            delivered_instrument_ids=delivered,
            knowledge_cutoff=knowledge_cutoff,
        )
        path = m4_snapshot_directory(
            self.checkpoint_root,
            batch_plan.plan_id,
            plan_directory=self.plan_directory,
        ) / (f"{LIVE_RUN_SCHEMA_VERSION}.json")
        persist_live_run_report(report, self.checkpoint_root, destination=path)
        return report

    async def _run(
        self,
        *,
        knowledge_cutoff: str,
        instrument_ids: Sequence[str],
        max_items: int,
        max_elapsed_seconds: float,
        enqueue: bool,
        limit_drain_to_enqueued: bool = False,
        include_work_ids: Sequence[str] | None = None,
        remember_work_ids: Callable[[Sequence[str]], None] | None = None,
        attach_result: Callable[[dict[str, Any], Mapping[str, Any]], None]
        | None = None,
        action: str | None = None,
    ) -> dict[str, Any]:
        requested_ids = tuple(instrument_ids)
        from .workpaper_review import BATCH_STOP_POLICY

        batch_stop_policy = self.processing_identity.get("workpaper_batch_stop_policy")
        if batch_stop_policy not in {None, BATCH_STOP_POLICY}:
            raise ValueError("unknown workpaper batch stop policy")
        if batch_stop_policy and (not enqueue or not requested_ids):
            raise ValueError("workpaper batch stop requires an explicit bounded run, not an unscoped resume")
        if batch_stop_policy and (
            self.processing_identity.get("reading_strategy") != "chapter_workpaper_v1"
            or not self.processing_identity.get("workpaper_review_policy")
        ):
            raise ValueError("workpaper batch stop requires source-review-enabled workpapers")
        batch_plan = load_m4_next_batch_plan(
            self.checkpoint_root, plan_directory=self.plan_directory
        )
        if batch_plan is not None and enqueue:
            instrument_ids = self._apply_m4_next_batch_gate(
                plan=batch_plan,
                knowledge_cutoff=knowledge_cutoff,
                instrument_ids=instrument_ids,
            )
        before_tokens = self.runtime.fresh_tokens()
        batch_blocked = bool(requested_ids) and not instrument_ids
        action = action or ("run" if enqueue else "resume")
        run_id = f"{PUBLISHED_TASK_NAME}-{uuid.uuid4().hex[:12]}"
        parameters = {
            "knowledge_cutoff": knowledge_cutoff,
            "instrument_ids": list(instrument_ids),
            "max_items": max_items,
            "token_budget": self.token_budget,
            "max_elapsed_seconds": max_elapsed_seconds,
        }
        self.control.begin(action=action, run_id=run_id, parameters=parameters)
        enqueue_result = {
            "eligible": 0,
            "inserted": 0,
            "reused": 0,
        }
        published_before = len(self.writer.paths)
        if enqueue and batch_blocked:
            enqueue_result = {
                "eligible": 0,
                "inserted": 0,
                "reused": 0,
                "work_ids": [],
            }
        elif enqueue and not (limit_drain_to_enqueued and not instrument_ids):
            if batch_plan is not None and self.processing_identity.get(
                "revenue_sentence_repair"
            ) in {
                "v41",
                "v42",
                "v43",
                "v44",
                "v45",
                "v46",
                "v47",
                "v48",
                "v49",
                "v50",
                "v51",
                "v52",
                "v53",
                "v54",
                "v55",
                "v56",
                "v57",
                "v58",
                "v59",
                "v60",
                "v61",
            }:
                from research.business_profile_production_operations import (
                    register_business_profile_shared_annual_report_asset,
                )

                enqueue_result["work_ids"] = []
                for instrument_id in instrument_ids:
                    asset = self.repository.shared_asset_access.get_effective_asset(
                        instrument_id, knowledge_cutoff=knowledge_cutoff
                    )
                    report = batch_plan.report_for(instrument_id)
                    binding = {
                        "asset_id": str(asset.get("asset_id") or ""),
                        "report_id": str(
                            asset.get("report_id")
                            or asset.get("source_asset_id")
                            or asset.get("filing_id")
                            or asset.get("source_announcement_id")
                            or ""
                        ),
                        "report_period": str(asset.get("report_period") or ""),
                        "document_version": str(
                            asset.get("document_version")
                            or asset.get("content_hash")
                            or ""
                        ),
                    }
                    reason = (
                        drift_reason(
                            batch_plan,
                            report,
                            knowledge_cutoff=knowledge_cutoff,
                            binding=binding,
                        )
                        if report is not None
                        else "unfrozen_instrument"
                    )
                    if reason is not None:
                        raise ValueError(
                            f"Frozen annual report binding changed: {reason}"
                        )
                    register_business_profile_shared_annual_report_asset(
                        storage=self.repository.storage, asset=asset
                    )
                    bound = self.repository.enqueue_bound_annual_report_asset(
                        knowledge_cutoff=knowledge_cutoff,
                        processing_identity=self.processing_identity,
                        asset=asset,
                    )
                    for key in ("eligible", "inserted", "reused"):
                        enqueue_result[key] += bound[key]
                    enqueue_result["work_ids"].extend(bound.get("work_ids") or ())
            else:
                enqueue_result = self.repository.enqueue_latest_annual(
                    knowledge_cutoff=knowledge_cutoff,
                    processing_identity=self.processing_identity,
                    instrument_ids=instrument_ids,
                )
        elif enqueue:
            enqueue_result = {
                "eligible": 0,
                "inserted": 0,
                "reused": 0,
                "work_ids": [],
            }
        if remember_work_ids is not None:
            persisted = tuple(
                str(item)
                for item in enqueue_result.get("work_ids") or ()
                if str(item).strip()
            )
            if persisted:
                remember_work_ids(persisted)
        budget = StageBudget(
            max_items=max(1, int(max_items)),
            max_concurrency=1,
            max_elapsed_seconds=max(1.0, float(max_elapsed_seconds)),
        )
        drain: dict[str, Any] = {}
        stopped = False
        if include_work_ids is not None:
            include_work_ids = tuple(
                str(item) for item in include_work_ids if str(item).strip()
            )
        else:
            include_work_ids = (
                tuple(str(item) for item in enqueue_result.get("work_ids") or ())
                if limit_drain_to_enqueued
                else None
            )
        batch_stop_reason = None
        run_work_ids = tuple(include_work_ids if include_work_ids is not None
                             else enqueue_result.get("work_ids") or ())
        if batch_stop_policy:
            include_work_ids = run_work_ids
            self.runtime.begin_review_batch()

        def should_stop() -> bool:
            nonlocal batch_stop_reason
            if batch_stop_policy == BATCH_STOP_POLICY:
                batch_stop_reason = batch_stop_reason or self.runtime.review_batch_stop_reason(run_work_ids)
            return batch_stop_reason is not None or self._should_stop_run()

        try:
            if include_work_ids is None or include_work_ids:
                for stage in WORK_STAGES:
                    if should_stop():
                        stopped = True
                        break
                    drain[stage] = await self.production._drain_stage(
                        stage,
                        budget,
                        processing_identity_hash=self.processing_identity_hash,
                        include_work_ids=include_work_ids,
                        should_stop=should_stop,
                    )
                    if (
                        should_stop()
                        or drain[stage].get("stop_requested")
                        or drain[stage].get("status") == "stopped"
                    ):
                        stopped = True
                        break
        except Exception:
            logger.exception("company-profile task %s failed run_id=%s", action, run_id)
            failed = self._payload(
                action=action,
                state="failed",
                knowledge_cutoff=knowledge_cutoff,
                enqueue=enqueue_result,
                drain=drain,
            )
            self._record_m4_next_batch_call(
                plan=batch_plan,
                instrument_ids=instrument_ids,
                before_tokens=before_tokens,
                work_ids=tuple(enqueue_result.get("work_ids") or ()),
                failed=True,
                result_state="failed",
            )
            if attach_result is not None:
                attach_result(failed, enqueue_result)
            self.control.finish(state="failed", result=failed)
            raise
        health = self._queue_health()
        state = self._delivery_state(
            stopped=stopped,
            enqueue_result=enqueue_result,
            health=health,
            drain=drain,
            published_this_round=len(self.writer.paths) > published_before,
            selected_work_ids=include_work_ids,
        )
        result = self._payload(
            action=action,
            state=state,
            knowledge_cutoff=knowledge_cutoff,
            enqueue=enqueue_result,
            drain=drain,
            queue=health,
        )
        if batch_stop_reason is not None:
            result["stop_reason"] = batch_stop_reason
        delivered_ids, _incomplete = self._this_round_live_outcomes(
            instrument_ids,
            tuple(enqueue_result.get("work_ids") or ()),
        )
        self._record_m4_next_batch_call(
            plan=batch_plan,
            instrument_ids=instrument_ids,
            before_tokens=before_tokens,
            work_ids=tuple(enqueue_result.get("work_ids") or ()),
            failed=False,
            result_state=state,
            delivered_ids=delivered_ids,
        )
        if attach_result is not None:
            attach_result(result, enqueue_result)
        self.control.finish(state=state, result=result)
        result["control"] = self.control.read()
        return result

    def _delivery_state(
        self,
        *,
        stopped: bool,
        enqueue_result: Mapping[str, Any],
        health: Mapping[str, Any],
        drain: Mapping[str, Any] | None = None,
        published_this_round: bool = False,
        selected_work_ids: Sequence[str] | None = None,
    ) -> str:
        del health
        if stopped:
            return "paused"
        if published_this_round or self._delivered_this_round(drain):
            return "completed"
        work_ids = tuple(
            str(item)
            for item in enqueue_result.get("work_ids") or selected_work_ids or ()
            if str(item).strip()
        )
        if work_ids:
            statuses = self._selected_work_statuses(work_ids)
            if statuses and all(status == "completed" for status in statuses):
                return "completed"
            return "incomplete"
        inserted = int(enqueue_result.get("inserted") or 0)
        reused = int(enqueue_result.get("reused") or 0)
        if inserted == 0 and reused == 0:
            return "idle"
        return "incomplete"

    def _selected_work_statuses(self, work_ids: Sequence[str]) -> list[str]:
        statuses: list[str] = []
        for work_id in work_ids:
            try:
                item = self.repository.get(work_id)
            except KeyError:
                statuses.append("missing")
                continue
            statuses.append(str(item.get("status") or "missing"))
        return statuses

    def _delivered_this_round(self, drain: Mapping[str, Any] | None) -> bool:
        publish = dict((drain or {}).get("publish") or {})
        return int(publish.get("completed") or 0) > 0

    def _queue_health(self) -> dict[str, Any]:
        return self.repository.health(
            processing_identity_hash=self.processing_identity_hash
        )

    def _this_round_live_outcomes(
        self,
        selected: Sequence[str],
        work_ids: Sequence[str],
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        items_by_instrument: dict[str, Mapping[str, Any]] = {}
        for work_id in work_ids:
            try:
                item = self.repository.get(str(work_id))
            except KeyError:
                continue
            instrument_id = str(item.get("instrument_id") or "").strip()
            if instrument_id:
                items_by_instrument[instrument_id] = item
        delivered: list[str] = []
        incomplete: list[str] = []
        for instrument_id in selected:
            item = items_by_instrument.get(instrument_id)
            if item is None:
                continue
            persist = self.writer.output_root / f"{item['work_id']}.json"
            if str(item.get("status") or "") == "completed" and persist.is_file():
                delivered.append(instrument_id)
                continue
            if _supplement_incomplete(item):
                incomplete.append(instrument_id)
        return tuple(delivered), tuple(incomplete)

    def record_source_review(
        self,
        *,
        structural_checks: Sequence[StructuralCheck] = (),
        semantic_findings: Sequence[SemanticFinding] = (),
        fixture_guards: Sequence[FixtureGuardResult] = (),
        freshness: Sequence[FreshnessObservation] = (),
        tokens_used: int | None = None,
        elapsed_seconds: float | None = None,
        human_review_minutes: float | None = None,
        plan_directory: str | Path | None = None,
    ) -> dict[str, Any]:
        """Record independent source review against the persisted live-run sample."""

        directory = self.plan_directory if plan_directory is None else plan_directory
        return record_published_source_review(
            checkpoint_root=self.checkpoint_root,
            structural_checks=structural_checks,
            semantic_findings=semantic_findings,
            fixture_guards=fixture_guards,
            freshness=freshness,
            tokens_used=tokens_used,
            elapsed_seconds=elapsed_seconds,
            human_review_minutes=human_review_minutes,
            plan_directory=directory,
        )

    def apply_publication(self, action: str) -> dict[str, Any]:
        """Switch the new-contract research publication scope."""

        return apply_published_publication(
            action=action,
            checkpoint_root=self.checkpoint_root,
        )

    def record_legacy_retirement(self) -> dict[str, Any]:
        """Record the dry-run legacy inventory after the reader cutover."""

        return record_published_legacy_retirement(
            checkpoint_root=self.checkpoint_root,
        )

    def record_operator_closure(self) -> dict[str, Any]:
        """Record leftover-entry closure and the M4 backlog after cutover."""

        return record_published_operator_closure(
            checkpoint_root=self.checkpoint_root,
        )

    def activate_first_expansion_from_registry(
        self,
        *,
        knowledge_cutoff: str,
        candidate_registry: AShareCandidateRegistry | None = None,
    ) -> dict[str, Any]:
        """Persist the immutable first-expansion plan and mark the owner active."""

        registry = candidate_registry or self.candidate_registry
        if registry is None:
            registry = load_official_task_candidate_registry(
                as_of=_knowledge_cutoff(knowledge_cutoff),
                storage=self.storage,
                shared_asset_access=self.repository.shared_asset_access,
            )
        cutoff = _knowledge_cutoff(knowledge_cutoff)
        plan = record_first_expansion_plan(
            registry=registry,
            knowledge_cutoff=cutoff,
            official_access=self.repository.shared_asset_access,
        )
        state = activate_first_expansion(self.checkpoint_root, plan)
        return {
            "action": "first_expansion_activate",
            "state": state.mode,
            "plan_id": plan.plan_id,
            "selected_instrument_ids": list(plan.selected_instrument_ids),
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "scale_quality_claim_allowed": False,
        }

    def record_first_expansion_review(self, **kwargs: Any) -> dict[str, Any]:
        """Record this-round source review without overwriting the v1 baseline."""

        report = record_first_expansion_source_review(self.checkpoint_root, **kwargs)
        return {
            "action": "first_expansion_source_review",
            "state": "recorded",
            "source_review": report.model_dump(mode="json"),
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "scale_quality_claim_allowed": report.scale_quality_claim_allowed,
            "expansion_gates_met": report.expansion_gates_met,
        }

    def record_operator_closure_v2(self) -> dict[str, Any]:
        """Write operator-closure v2 after the new source-review snapshot exists."""

        publication = load_publication_control(self.checkpoint_root)
        if publication is None:
            raise ValueError(
                "research publication cutover is required before operator closure"
            )
        report = complete_first_expansion(
            self.checkpoint_root,
            publication=publication,
        )
        return {
            "action": "operator_closure_v2",
            "state": "completed",
            "operator_closure": report.model_dump(mode="json"),
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "legacy_writer_enabled": report.legacy_writer_enabled,
            "dcf_authorized": report.dcf_authorized,
            "trading_authorized": report.trading_authorized,
        }

    def _publication_allows_writes(self) -> bool:
        return publication_allows_new_writes(
            load_publication_control(self.checkpoint_root)
        )

    def _should_stop_run(self) -> bool:
        if self.execution_budget is not None:
            try:
                self.execution_budget.remaining_time()
            except LlmDeadlineExceededError:
                return True
        return self.control.stop_requested() or not self._publication_allows_writes()

    def _ensure_publication_allows_writes(self) -> None:
        if not self._publication_allows_writes():
            control = load_publication_control(self.checkpoint_root)
            state = control.state if control is not None else "unknown"
            raise ValueError(
                f"research publication is {state}; new official writes are stopped"
            )

    def _payload(self, *, action: str, state: str, **extra: Any) -> dict[str, Any]:
        payload = {
            "action": action,
            "state": state,
            "task": published_task_catalog(),
            "control": self.control.read(),
            "queue": self._queue_health(),
            "production_authorization": PRODUCTION_AUTHORIZATION,
            "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
            "writer": COMMON_CORE_WRITER_NAME,
        }
        publication = load_publication_control(self.checkpoint_root)
        if publication is not None:
            payload["publication"] = publication.model_dump(mode="json")
        payload.update(extra)
        return payload


def _supplement_incomplete(item: Mapping[str, Any]) -> bool:
    error = str(item.get("last_error") or "")
    if "pages_not_bound" in error:
        return True
    metadata = item.get("metadata") or {}
    for result in dict(metadata.get("stage_results") or {}).values():
        if not isinstance(result, Mapping):
            continue
        reasons = dict(
            (result.get("quality") or {}).get("machine_rework_reasons") or {}
        )
        if int(reasons.get("pages_not_bound") or 0) > 0:
            return True
        if int(reasons.get("pdf_parse_failed") or 0) > 0:
            return False
    return False


async def execute_published_task(
    *,
    action: str,
    storage: Any,
    output_root: str | Path = DEFAULT_OUTPUT_ROOT,
    checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
    page_source: Callable[[Mapping[str, Any]], Mapping[str, Any] | None] | None = None,
    provider: SemanticProvider | None = None,
    shared_asset_access: Any | None = None,
    knowledge_cutoff: str | None = None,
    instrument_ids: Sequence[str] | str | None = None,
    max_items: int = DEFAULT_MAX_ITEMS,
    token_budget: int = DEFAULT_TOTAL_TOKEN_BUDGET,
    max_elapsed_seconds: float = DEFAULT_MAX_ELAPSED_SECONDS,
    reason: str = "operator_request",
    output_directory: str | Path | None = None,
    candidate_registry: AShareCandidateRegistry | None = None,
    live_plan: CompanyProfileLivePlan | None = None,
    processing_identity: Mapping[str, Any] | None = None,
    work_id: str | None = None,
    plan_directory: str | Path | None = None,
    execution_budget: LlmRunBudget | None = None,
    enrichment_plan: Mapping[str, Any] | None = None,
    review_plans: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Unique owner entry for the published company-profile task operations."""

    entry_started = time.monotonic()
    if execution_budget is not None:
        execution_budget.remaining_time()
    normalized = str(action or "").strip().lower()
    if normalized in {"first_read", "review_batch"} and not 0 < max_elapsed_seconds < float("inf"):
        raise ValueError(f"{normalized} requires a finite positive time budget")
    if normalized in {"run", "resume", "enrich", "first_read", "review_batch"}:
        publication = load_publication_control(checkpoint_root)
        if not publication_allows_new_writes(publication):
            state = publication.state if publication is not None else "unknown"
            raise ValueError(
                f"research publication is {state}; new official writes are stopped"
            )
    access = shared_asset_access or _resolve_shared_asset_access(storage)
    registry = candidate_registry
    local_saved = (processing_identity or {}).get("local_format_only") is True
    explicit_workpaper = (
        (processing_identity or {}).get("workpaper_explicit_run") is True
        and (processing_identity or {}).get("reading_strategy") == "chapter_workpaper_v1"
        and bool((processing_identity or {}).get("task_route_snapshots"))
        and bool(instrument_ids) and provider is not None and execution_budget is not None
    )
    if explicit_workpaper and first_expansion_should_constrain_run(checkpoint_root):
        raise ValueError("explicit workpaper run cannot bypass an active first-expansion plan")
    if local_saved and (normalized != "run" or provider is not None or execution_budget is not None
        or page_source is None or token_budget != 0
        or not processing_identity.get("workpaper_extraction_resume_hash")
        or processing_identity.get("workpaper_review_policy")
        or first_expansion_should_constrain_run(checkpoint_root)):
        raise ValueError("local saved-content execution cannot construct paid or expansion work")
    if str(action or "").strip().lower() == "run" and registry is None and not local_saved and not explicit_workpaper:
        logger.info("Company-profile entry: loading full-market registry")
        registry = load_official_task_candidate_registry(
            as_of=_knowledge_cutoff(knowledge_cutoff),
            storage=storage,
            shared_asset_access=access,
        )
        logger.info("Company-profile entry: registry loaded")
    logger.info("Company-profile entry: constructing task service")
    service = CompanyProfileTaskService(
        storage=storage,
        output_root=output_root,
        checkpoint_root=checkpoint_root,
        page_source=page_source,
        provider=provider,
        token_budget=token_budget,
        shared_asset_access=access,
        candidate_registry=registry,
        live_plan=live_plan,
        processing_identity=processing_identity,
        plan_directory=plan_directory,
        execution_budget=execution_budget,
    )
    logger.info("Company-profile entry: task service ready")
    if normalized in {"run", "resume", "enrich", "first_read", "review_batch"}:
        max_elapsed_seconds -= time.monotonic() - entry_started
        if max_elapsed_seconds <= 0:
            raise TimeoutError("company-profile entry budget exhausted before enqueue")
    return await service.execute(
        action,
        knowledge_cutoff=knowledge_cutoff,
        instrument_ids=instrument_ids,
        max_items=max_items,
        token_budget=token_budget,
        max_elapsed_seconds=max_elapsed_seconds,
        reason=reason,
        output_directory=output_directory,
        candidate_registry=registry,
        live_plan=live_plan,
        processing_identity=processing_identity,
        work_id=work_id,
        plan_directory=plan_directory,
        enrichment_plan=enrichment_plan,
        review_plans=review_plans,
    )


def record_published_source_review(
    *,
    checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
    structural_checks: Sequence[StructuralCheck] = (),
    semantic_findings: Sequence[SemanticFinding] = (),
    fixture_guards: Sequence[FixtureGuardResult] = (),
    freshness: Sequence[FreshnessObservation] = (),
    tokens_used: int | None = None,
    elapsed_seconds: float | None = None,
    human_review_minutes: float | None = None,
    plan_directory: str | Path | None = None,
) -> dict[str, Any]:
    """Unique owner entry for independent source review after a live run."""

    if plan_directory is not None:
        batch_plan = require_explicit_m4_plan(plan_directory)
    else:
        batch_plan = load_m4_next_batch_plan(checkpoint_root)
    if batch_plan is not None and (
        plan_directory is not None
        or load_m4_next_batch_plan(checkpoint_root) is not None
    ):
        load_m4_next_batch_observation_for_source_review(
            checkpoint_root, plan_directory=plan_directory
        )
        snapshot = m4_snapshot_directory(
            checkpoint_root,
            batch_plan.plan_id,
            plan_directory=plan_directory,
        )
        live_path = snapshot / f"{LIVE_RUN_SCHEMA_VERSION}.json"
        if not live_path.is_file():
            raise ValueError("m4 next-batch source review requires the merged live-run")
        live_run = CompanyProfileLiveRunReport.model_validate_json(
            live_path.read_text(encoding="utf-8")
        )
        destination = snapshot / f"{SOURCE_REVIEW_SCHEMA_VERSION}.json"
    else:
        live_run = load_live_run_report(checkpoint_root)
        destination = None
    report = record_source_review_report(
        live_run=live_run,
        structural_checks=structural_checks,
        semantic_findings=semantic_findings,
        fixture_guards=fixture_guards,
        freshness=freshness,
        tokens_used=tokens_used,
        elapsed_seconds=elapsed_seconds,
        human_review_minutes=human_review_minutes,
    )
    path = persist_source_review_report(
        report,
        checkpoint_root,
        destination=destination,
    )
    control = CompanyProfileTaskControl(checkpoint_root)
    payload = {
        "action": "source_review",
        "state": "recorded",
        "source_review": report.model_dump(mode="json"),
        "source_review_path": str(path),
        "production_authorization": PRODUCTION_AUTHORIZATION,
        "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
        "writer": COMMON_CORE_WRITER_NAME,
    }
    if control.path.exists():
        current = control.read()
        latest = dict(current.get("latest_result") or {})
        latest["source_review"] = payload["source_review"]
        control.finish(
            state=str(current.get("state") or "recorded"),
            result=latest,
        )
        payload["control"] = control.read()
    return payload


def record_published_legacy_retirement(
    *,
    checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
) -> dict[str, Any]:
    """Unique owner entry for the post-cutover legacy dry-run inventory."""

    publication = load_publication_control(checkpoint_root)
    if publication is None:
        raise ValueError(
            "research publication cutover is required before legacy retirement dry-run"
        )
    report = record_legacy_retirement_report(publication)
    path = persist_legacy_retirement_report(report, checkpoint_root)
    task_control = CompanyProfileTaskControl(checkpoint_root)
    payload = {
        "action": "legacy_retirement",
        "state": "recorded",
        "legacy_retirement": report.model_dump(mode="json"),
        "legacy_retirement_path": str(path),
        "production_authorization": PRODUCTION_AUTHORIZATION,
        "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
        "writer": COMMON_CORE_WRITER_NAME,
        "legacy_writer_enabled": False,
        "database_deletion_authorized": False,
        "executed": False,
    }
    if task_control.path.exists():
        snapshot = task_control.read()
        latest = dict(snapshot.get("latest_result") or {})
        latest["legacy_retirement"] = payload["legacy_retirement"]
        task_control.finish(
            state=str(snapshot.get("state") or "recorded"),
            result=latest,
        )
        payload["control"] = task_control.read()
    return payload


def record_published_operator_closure(
    *,
    checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
) -> dict[str, Any]:
    """Unique owner entry for leftover-entry closure and M4 backlog."""

    publication = load_publication_control(checkpoint_root)
    if publication is None:
        raise ValueError(
            "research publication cutover is required before operator closure"
        )
    report = record_operator_closure_report(publication)
    path = persist_operator_closure_report(report, checkpoint_root)
    task_control = CompanyProfileTaskControl(checkpoint_root)
    payload = {
        "action": "operator_closure",
        "state": "recorded",
        "operator_closure": report.model_dump(mode="json"),
        "operator_closure_path": str(path),
        "production_authorization": PRODUCTION_AUTHORIZATION,
        "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
        "writer": COMMON_CORE_WRITER_NAME,
        "legacy_writer_enabled": False,
        "database_deletion_authorized": False,
        "executed": False,
    }
    if task_control.path.exists():
        snapshot = task_control.read()
        latest = dict(snapshot.get("latest_result") or {})
        latest["operator_closure"] = payload["operator_closure"]
        task_control.finish(
            state=str(snapshot.get("state") or "recorded"),
            result=latest,
        )
        payload["control"] = task_control.read()
    return payload


def apply_published_publication(
    *,
    action: str,
    checkpoint_root: str | Path = DEFAULT_CHECKPOINT_ROOT,
) -> dict[str, Any]:
    """Unique owner entry for the new-contract research publication switch."""

    current = load_publication_control(checkpoint_root)
    publication = record_publication_control(action, current)
    path = persist_publication_control(publication, checkpoint_root)
    task_control = CompanyProfileTaskControl(checkpoint_root)
    payload = {
        "action": "publication",
        "state": publication.state,
        "publication": publication.model_dump(mode="json"),
        "publication_path": str(path),
        "production_authorization": PRODUCTION_AUTHORIZATION,
        "storage_namespace": COMMON_CORE_STORAGE_NAMESPACE,
        "writer": COMMON_CORE_WRITER_NAME,
        "legacy_writer_enabled": False,
    }
    if task_control.path.exists():
        snapshot = task_control.read()
        latest = dict(snapshot.get("latest_result") or {})
        latest["publication"] = payload["publication"]
        task_control.finish(
            state=str(snapshot.get("state") or publication.state),
            result=latest,
        )
        payload["control"] = task_control.read()
    return payload
