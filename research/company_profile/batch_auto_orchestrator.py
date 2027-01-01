"""Milestone 5 unified auto-batch orchestration helpers.

Cohesive single-responsibility module keeping ``batch_runner.py`` well under the
1,500-line architecture ratchet while preserving the single authoritative
execution chain (``batch_service -> batch_runner -> task_entry -> operations -> runtime``).

Owns:
- ``BatchRunFileLock``: OS-level non-blocking ``fcntl.flock`` lock (Plan A).
- ``resolve_target_fiscal_years`` & ``normalize_change_tiers``.
- ``build_auto_company_execution_context``: 0-LLM triage -> ``initial``/``I1``/``F1``/``F2``
  strategy, overlays, ``BusinessRegime`` metadata, and mode-specific budgets.
- ``RevisionAndReconcileProvider`` & ``run_auto_revision_prepass``: integrated
  S4 ``R0 -> R1 -> F1`` funnel and S4b standalone correction notice handling.
- ``reconcile_published_cross_year_snapshot``: decoupled post-publish cross-year
  evolution persistence (never rolls back a published V3 snapshot on error).
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import json
import logging
import os
import sqlite3
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from utils.date_utils import get_shanghai_time
from utils.llm.budget import (
    DEVELOPMENT_UNPRICED_BILLING,
    LlmRunBudget,
    LogicalRecoveryPolicy,
)

from .audit_opinion import build_regime_metadata, detect_restructuring_transition_year
from .batch_candidates import (
    COMPANY_BUDGET,
    COMPLETE_REVIEW_STATUSES,
    BatchCandidate,
    CompanyBatchOutcome,
    _EXCHANGE_ALIASES,
    _coerce_str_list,
    _normalize_exchanges,
    _resolve_path,
)
from .cross_year_reconciler import (
    extract_projected_effective_facts,
    persist_cross_year_evolution,
    reconcile_cross_year_profiles,
)
from .cross_year_strategy import build_cross_year_processing_context
from .lifecycle_overlay import resolve_domain_db_paths
from .logical_view import fiscal_year_from_period
from .read_plans import _record_processing_identity
from .record_models import COMMON_CORE_STORAGE_NAMESPACE, CompanyProfileRuntimeRecordV3
from .revision_diff import (
    consolidate_prior_snapshot_for_revision,
    extract_native_and_layout_pages_for_revision,
    screen_correction_notice_impact,
)
from .revision_executor import (
    discover_pending_revisions,
    execute_s4b_correction_addendum,
    run_same_year_revision,
)
from .runtime import CompanyProfileResearchWriter
from .workpaper_validation import workpaper_elements

logger = logging.getLogger("research.company_profile.batch_auto_orchestrator")

BATCH_LOCK_FILENAME = ".company_profile_batch.lock"
AUTO_ORCHESTRATOR_SCHEMA_VERSION = "company_profile_auto_orchestration.v1"
_RUN_AUTHORIZATION = "company_profile_workpaper_development.2026-11-11"
_DEFAULT_EXTRACT_PROFILE = "semantic_extraction"
_DEFAULT_REVIEW_PROFILE = "workpaper_review"

CHANGE_TIER_ALIASES: dict[str, str] = {
    "tier_1": "tier_1_routine",
    "tier_1_routine": "tier_1_routine",
    "tier_2": "tier_2_structural",
    "tier_2_structural": "tier_2_structural",
    "tier_3": "tier_3_regime_reset",
    "tier_3_regime_reset": "tier_3_regime_reset",
    "tier_4": "tier_4_revision",
    "tier_4_revision": "tier_4_revision",
    "initial": "initial",
}
VALID_CHANGE_TIERS = frozenset(CHANGE_TIER_ALIASES.values())

MODE_BUDGETS: dict[str, dict[str, Any]] = {
    "I1": {**COMPANY_BUDGET, "physical_requests": 20, "tokens": 8_000_000},
    "F1": {**COMPANY_BUDGET, "physical_requests": 35, "tokens": 15_000_000},
    "F2": {**COMPANY_BUDGET, "physical_requests": 35, "tokens": 15_000_000},
    "initial": {**COMPANY_BUDGET, "physical_requests": 35, "tokens": 15_000_000},
    "R1": {
        **COMPANY_BUDGET,
        "physical_requests": 10,
        "tokens": 3_000_000,
        "seconds": 7200.0,
        "recoveries": 6,
    },
    "reconcile": {
        **COMPANY_BUDGET,
        "physical_requests": 3,
        "tokens": 1_500_000,
        "seconds": 1800.0,
        "recoveries": 2,
    },
}


def budget_for_mode(mode: str) -> dict[str, Any]:
    """Return a mutable copy of the canonical budget dict for ``mode``."""
    return dict(MODE_BUDGETS.get(mode, MODE_BUDGETS["F1"]))


class BatchRunFileLock:
    """OS-level non-blocking exclusive lock (Plan A) on ``output_root``.

    Never unlinks the lock file on release so concurrent ``flock`` callers
    always synchronize on the same inode.
    """

    def __init__(self, output_root: Path, filename: str = BATCH_LOCK_FILENAME) -> None:
        self.output_root = Path(output_root)
        self.lock_path = self.output_root / filename
        self._fd: int | None = None
        self.holder: dict[str, Any] | None = None

    def acquire(
        self,
        *,
        run_id: str,
        fiscal_years: Sequence[int],
    ) -> tuple[bool, dict[str, Any] | None]:
        """Try to acquire ``LOCK_EX | LOCK_NB``; return ``(acquired, holder_info)``."""
        self.output_root.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in {errno.EACCES, errno.EAGAIN}:
                os.close(fd)
                raise
            holder = self._read_holder_fd(fd)
            os.close(fd)
            return False, holder

        holder = {
            "pid": os.getpid(),
            "run_id": str(run_id),
            "started_at": get_shanghai_time().isoformat(),
            "fiscal_years": [int(y) for y in fiscal_years],
            "output_root": str(self.output_root.resolve()),
        }
        payload = json.dumps(holder, ensure_ascii=False, indent=2).encode("utf-8")
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        os.write(fd, payload)
        os.fsync(fd)
        self._fd = fd
        self.holder = holder
        return True, holder

    @staticmethod
    def _read_holder_fd(fd: int) -> dict[str, Any]:
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            raw = os.read(fd, 8192).decode("utf-8", errors="replace").strip()
            data = json.loads(raw) if raw else {}
            return data if isinstance(data, dict) else {"raw": raw[:200]}
        except (OSError, ValueError):
            return {}

    def release(self) -> None:
        """Unlock and close fd WITHOUT unlinking the lock file."""
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            with contextlib.suppress(OSError):
                os.close(fd)

    def __enter__(self) -> BatchRunFileLock:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.release()


def format_skipped_lock_message(
    holder: Mapping[str, Any] | None,
    *,
    run_id: str,
    fiscal_years: Sequence[int],
) -> str:
    """Format a Telegram legacy-Markdown safe reminder for Plan A lock skips."""
    info = holder or {}
    fy_text = ",".join(str(y) for y in fiscal_years)
    return "\n".join(
        [
            "⏭️ *公司画像批量处理跳过* (`skipped_already_running`)",
            f"本次触发: `{run_id}` | 目标财年: `{fy_text}`",
            (
                f"当前持有者: `{info.get('run_id', 'unknown')}` | "
                f"PID: `{info.get('pid', '?')}` | 开始于: `{info.get('started_at', '?')}`"
            ),
            "策略: Plan A（不并发抢锁、不覆盖 `batch_progress.json`，新到达年报将由下次调度幂等拾取）",
        ]
    )


def _parse_single_fy(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError(f"Invalid fiscal year value: {value!r}")
    fy = int(str(value).strip())
    if fy < 2000 or fy > 2100:
        raise ValueError(f"Fiscal year out of valid range [2000, 2100]: {fy}")
    return fy


def resolve_target_fiscal_years(
    fiscal_year: int | str | None = None,
    fiscal_years: str | Sequence[int | str] | None = None,
    *,
    db_dir: str | Path = "data",
    output_root: Path | None = None,
    now_sh: datetime | None = None,
    base_dir: Path | None = None,
) -> list[int]:
    """Resolve explicit single/multi fiscal years or dynamic ``fiscal_year='auto'``."""
    now = now_sh or get_shanghai_time()

    if fiscal_years is not None:
        raw_items = (
            [part.strip() for part in fiscal_years.replace(";", ",").split(",")]
            if isinstance(fiscal_years, str)
            else list(fiscal_years)
        )
        parsed = sorted({_parse_single_fy(x) for x in raw_items if str(x).strip()})
        if parsed:
            return parsed

    if isinstance(fiscal_year, str) and ("," in fiscal_year or ";" in fiscal_year):
        parts = [p.strip() for p in fiscal_year.replace(";", ",").split(",") if p.strip()]
        parsed = sorted({_parse_single_fy(p) for p in parts})
        if parsed:
            return parsed

    is_auto = fiscal_year is None or (
        isinstance(fiscal_year, str) and fiscal_year.strip().lower() in {"", "auto"}
    )
    if not is_auto:
        return [_parse_single_fy(fiscal_year)]

    resolved_db_dir = _resolve_path(db_dir, base_dir=base_dir)
    _, r_path, _ = resolve_domain_db_paths(
        output_root if output_root is not None else Path("."), db_dir=resolved_db_dir
    )
    if r_path is not None and r_path.is_file():
        try:
            with contextlib.closing(
                sqlite3.connect(f"{r_path.resolve().as_uri()}?mode=ro", uri=True)
            ) as conn:
                conn.execute("PRAGMA query_only=ON")
                has_tbl = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='effective_annual_reports' LIMIT 1"
                ).fetchone()
                if has_tbl is not None:
                    cols = {
                        str(r[1])
                        for r in conn.execute("PRAGMA table_info(effective_annual_reports)").fetchall()
                    }
                    dec_clause = (
                        "AND decision_state = 'current'" if "decision_state" in cols else ""
                    )
                    row = conn.execute(
                        "SELECT MAX(fiscal_year) FROM effective_annual_reports"
                        " WHERE visibility_state = 'production' AND availability = 'local_valid'"
                        "   AND document_family = 'annual_report' AND is_full_report = 1"
                        f"   {dec_clause}"
                    ).fetchone()
                    if row and row[0] is not None:
                        return [_parse_single_fy(row[0])]
        except sqlite3.Error as exc:
            logger.warning("[AutoOrchestrator] fiscal_year=auto DB query failed: %s", exc)
    return [int(now.year) - 1]


def normalize_change_tiers(value: Any) -> frozenset[str] | None:
    """Normalize ``change_tiers`` filter (supports short aliases ``tier_1``..``tier_4``)."""
    if value is None:
        return None
    if isinstance(value, str):
        raw_items = [part.strip() for part in value.replace(";", ",").split(",")]
    elif isinstance(value, Sequence):
        raw_items = [str(part).strip() for part in value]
    else:
        raw_items = [str(value).strip()]
    items = [item.lower() for item in raw_items if item]
    if not items:
        return None
    out: set[str] = set()
    for item in items:
        canonical = CHANGE_TIER_ALIASES.get(item)
        if canonical is None:
            allowed = ", ".join(sorted(CHANGE_TIER_ALIASES))
            raise ValueError(f"Unsupported change_tier {item!r}; allowed: {allowed}")
        out.add(canonical)
    return frozenset(out)


class _RevisionPatchModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    new_evidence: list[dict[str, Any]] = Field(default_factory=list, description="Verbatim quotes: [{evidence_id, section_path, source_spans: [{page, quote}]}]")
    updated_facts: list[dict[str, Any]] = Field(default_factory=list, description="Updated facts: [{element, fact: {fact_id, text, period, subject_scope, evidence_ids, metrics}}]")
    added_facts: list[dict[str, Any]] = Field(default_factory=list, description="Added facts: [{element, fact: {fact_id, text, period, subject_scope, evidence_ids, metrics}}]")
    withdraw_fact_ids: list[str] = Field(default_factory=list, description="Fact IDs to withdraw")


class _RevisionVerifyModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    accepted_fact_ids: list[str] = Field(default_factory=list, description="Fact IDs verified consistent with source_pages")
    rejected_fact_ids: list[str] = Field(default_factory=list, description="Fact IDs failing source verification")
    notes: list[str] = Field(default_factory=list, description="Verification notes")


class RevisionAndReconcileProvider:
    """Bounded ``LlmClient`` + ``CommonGatewaySemanticProvider`` adapter for ``R1`` / S4b / reconcile."""

    def __init__(
        self, llm_config: Any, *, mode: str = "R1", report: Any = None, document_version: str = "",
        ledger_path: Path, approval_reference: str = "auto_batch:company_profile_annual_batch_sync",
        extract_profile: str = _DEFAULT_EXTRACT_PROFILE, review_profile: str = _DEFAULT_REVIEW_PROFILE,
    ) -> None:
        import asyncio
        from .gateway_provider import CommonGatewaySemanticProvider
        from .task_entry import _build_task_llm_client

        b = budget_for_mode(mode)
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        self._budget = LlmRunBudget(
            deadline=time.monotonic() + float(b["seconds"]), prices={}, max_tokens=int(b["tokens"]),
            max_requests=int(b["physical_requests"]), max_cost_cny=Decimal(str(b["priced_cost_cny"])),
            ledger_path=ledger_path, billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            recovery_policy=LogicalRecoveryPolicy(int(b["recoveries"]), int(b["max_per_logical_request"])),
            run_authorization=_RUN_AUTHORIZATION,
        )
        self._runner: asyncio.Runner | None = asyncio.Runner()
        self._client = _build_task_llm_client(llm_config, physical_budget=self._budget)
        self._gw = CommonGatewaySemanticProvider(
            client=self._client, profile=extract_profile, max_output_tokens=12000,
            timeout_seconds=float(b["logical_seconds"]), runner=self._runner,
            execution_authorization={
                "status": "authorized", "approval_reference": approval_reference, "document_version": document_version,
            },
        )
        self._report, self._doc_ver = report, document_version
        self._extract_profile, self._review_profile = extract_profile, review_profile
        self._logical_seconds = float(b["logical_seconds"])

    def _req_tag(self, payload: Mapping[str, Any]) -> str:
        ver_tag = str(self._doc_ver or "")[:12] or "nov"
        nt = str(payload.get("announcement_id") or payload.get("notice_document_version") or "")[:12]
        return f"{payload.get('instrument_id', 'unknown')}-{ver_tag}" + (f"-{nt}" if nt else "")

    def repair(self, payload: dict[str, Any]) -> dict[str, Any]:
        resp = self._gw.workpaper_request(
            request_id=f"auto-s4-repair-{self._req_tag(payload)}", purpose="repair_profile_workpaper",
            report=self._report, payload=payload,
            instructions=(
                "Patch only affected facts using verbatim quotes from source_pages/notice_pages. Return JSON with: "
                "new_evidence ([{evidence_id, section_path, source_spans: [{page, quote}]}] verbatim from source), "
                "updated_facts/added_facts ([{element, fact: {fact_id, text, period, subject_scope, evidence_ids, metrics}}]), "
                "withdraw_fact_ids (list of fact_id strings)."
            ),
            response_model=_RevisionPatchModel, max_output_tokens=12000,
            timeout_seconds=self._logical_seconds, profile_override=self._extract_profile,
        )
        return dict(resp.get("response_payload") or resp)

    def verify(self, payload: dict[str, Any]) -> dict[str, Any]:
        resp = self._gw.workpaper_request(
            request_id=f"auto-s4-verify-{self._req_tag(payload)}", purpose="verify_profile_workpaper_repair",
            report=self._report, payload=payload,
            instructions=(
                "Independently verify updated_facts, added_facts and new_evidence against source_pages/notice_text "
                "and return JSON with accepted_fact_ids, rejected_fact_ids, notes."
            ),
            response_model=_RevisionVerifyModel, max_output_tokens=8192,
            timeout_seconds=self._logical_seconds, profile_override=self._review_profile,
        )
        return dict(resp.get("response_payload") or resp)

    def usage_snapshot(self) -> dict[str, Any]:
        return dict(self._budget.snapshot())

    def close(self) -> None:
        runner, self._runner = self._runner, None
        if runner is not None:
            try:
                runner.run(self._client.close())
            finally:
                with contextlib.suppress(Exception):
                    runner.close()

    async def aclose(self) -> None:
        await self._client.close()


class _LazyRevisionProvider:
    """Defer ``LlmClient`` & ``budget.json`` creation until ``repair``/``verify`` actually runs."""

    def __init__(self, factory: Callable[[], RevisionAndReconcileProvider]) -> None:
        self._factory, self._inner = factory, None

    def _get(self) -> RevisionAndReconcileProvider:
        if self._inner is None:
            self._inner = self._factory()
        return self._inner

    def repair(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._get().repair(payload)

    def verify(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._get().verify(payload)

    def usage_snapshot(self) -> dict[str, Any]:
        return self._inner.usage_snapshot() if self._inner is not None else {}

    def close(self) -> None:
        if self._inner is not None:
            self._inner.close()

    async def aclose(self) -> None:
        if self._inner is not None:
            await self._inner.aclose()


def _ensure_live_llm_config(llm_config: Any) -> Any:
    if llm_config is not None:
        return llm_config
    from utils.config_manager import UnifiedConfigManager
    from utils.llm import load_project_environment

    load_project_environment()
    return UnifiedConfigManager("config").get_llm_config()


def _load_records_for_instrument_fy(
    output_root: Path,
    instrument_id: str,
    fiscal_year: int | None = None,
    *,
    before_fiscal_year: int | None = None,
    document_version: str | None = None,
) -> list[CompanyProfileRuntimeRecordV3]:
    """Load valid V3 records for ``instrument_id`` filtered by FY / version (read-only)."""
    from .read_index import _CompanyProfileReadIndex

    ns_dir = output_root / COMMON_CORE_STORAGE_NAMESPACE
    if not ns_dir.is_dir():
        return []
    filenames: list[str] = []
    index_queried_ok = False
    idx = _CompanyProfileReadIndex(output_root)
    if idx.db_path.is_file():
        with contextlib.suppress(OSError, sqlite3.Error):
            idx.sync_with_details()
        try:
            conn = idx._connect(idx.db_path, wal=False, readonly=True)
            try:
                clauses = ["parse_status = 'valid_header'", "instrument_id = ?"]
                params: list[Any] = [instrument_id.upper()]
                if fiscal_year is not None:
                    clauses.append("fiscal_year = ?")
                    params.append(int(fiscal_year))
                if before_fiscal_year is not None:
                    clauses.append("fiscal_year < ?")
                    params.append(int(before_fiscal_year))
                if document_version is not None:
                    clauses.append("document_version = ?")
                    params.append(str(document_version))
                sql = (
                    "SELECT filename FROM record_files WHERE "
                    + " AND ".join(clauses)
                    + " ORDER BY fiscal_year DESC, effective_knowledge_date DESC, filename ASC"
                )
                filenames = [str(r["filename"]) for r in conn.execute(sql, params).fetchall()]
                index_queried_ok = True
            finally:
                conn.close()
        except sqlite3.Error:
            filenames = []
            index_queried_ok = False
    if not index_queried_ok:
        filenames = [p.name for p in sorted(ns_dir.glob("*.json"))]
    elif not filenames:
        return []

    records: list[CompanyProfileRuntimeRecordV3] = []
    inst_upper = instrument_id.upper()
    for fname in filenames:
        fpath = ns_dir / fname
        if not fpath.is_file():
            continue
        try:
            raw_bytes = fpath.read_bytes()
            if inst_upper.encode("utf-8") not in raw_bytes:
                continue
            rec = CompanyProfileRuntimeRecordV3.model_validate_json(raw_bytes)
        except Exception:  # noqa: BLE001 - tolerate corrupt/partial unrelated file
            continue
        if rec.report.instrument_id.upper() != inst_upper:
            continue
        rfy = fiscal_year_from_period(rec.report.report_period)
        if fiscal_year is not None and rfy != int(fiscal_year):
            continue
        if before_fiscal_year is not None and (rfy is None or rfy >= int(before_fiscal_year)):
            continue
        if document_version is not None and rec.report.document_version != str(document_version):
            continue
        records.append(rec)
    return records


def _select_reviewed_base_root(
    records: Sequence[CompanyProfileRuntimeRecordV3],
) -> CompanyProfileRuntimeRecordV3 | None:
    """Pick the latest reviewed base snapshot (excluding enrichment/recovery children)."""
    reviewed = [
        r
        for r in records
        if r.workpaper.quality_review is not None
        and r.workpaper.quality_review.status in COMPLETE_REVIEW_STATUSES
    ]
    if not reviewed:
        return None
    bases = [
        r
        for r in reviewed
        if not (
            _record_processing_identity(r).get("workpaper_enrichment")
            or _record_processing_identity(r).get("workpaper_review_recovery")
            or _record_processing_identity(r).get("independent_research_release")
        )
    ]
    pool = bases or reviewed
    return sorted(
        pool,
        key=lambda r: (
            fiscal_year_from_period(r.report.report_period) or 0,
            str(r.report.published_at or ""),
            str(r.work_id),
        ),
    )[-1]


def _extract_open_gaps(rec: CompanyProfileRuntimeRecordV3) -> list[str]:
    qr = rec.workpaper.quality_review
    gaps: list[str] = []
    if qr is not None:
        resolved = {o.request_id for o in qr.source_request_outcomes if o.status == "resolved"}
        for sr in qr.source_requests:
            if sr.request_id not in resolved:
                gaps.append(sr.question)
    if not gaps:
        gaps.extend(list(rec.workpaper.limitations or ())[:10])
    return gaps


@dataclass(frozen=True)
class AutoCompanyExecutionContext:
    """Per-company strategy, overlays, metadata, and budget resolved just-in-time."""

    update_mode: str  # "initial" | "I1" | "F1" | "F2"
    change_tier: str  # "initial" | "tier_1_routine" | "tier_2_structural" | "tier_3_regime_reset" | "tier_4_revision"
    cross_year_strategy: dict[str, Any] | None
    update_metadata: dict[str, Any]
    company_budget: dict[str, Any]
    prior_record: CompanyProfileRuntimeRecordV3 | None = None
    regime_summary: dict[str, Any] | None = None


def build_auto_company_execution_context(
    candidate: BatchCandidate,
    *,
    output_root: Path,
    db_dir: str | Path,
    include_delisted_backfill: bool = False,
    forced_update_mode: str | None = None,
    forced_change_tier: str | None = None,
    base_dir: Path | None = None,
) -> AutoCompanyExecutionContext:
    """Determine ``initial`` / ``I1`` / ``F1`` / ``F2`` strategy and budget (0 LLM)."""
    from .change_triage import ChangeTriageEngine

    resolved_db_dir = _resolve_path(db_dir, base_dir=base_dir)
    prior_recs = _load_records_for_instrument_fy(
        output_root, candidate.instrument_id, before_fiscal_year=candidate.fiscal_year
    )
    prior_root = _select_reviewed_base_root(prior_recs)

    if forced_update_mode == "F1" and forced_change_tier == "tier_4_revision":
        cy_ctx = build_cross_year_processing_context("F1")
        return AutoCompanyExecutionContext(
            update_mode="F1",
            change_tier="tier_4_revision",
            cross_year_strategy={
                "mode": "F1",
                "selection_overlay": cy_ctx.selection_overlay,
                "extraction_overlay": cy_ctx.extraction_overlay,
            },
            update_metadata={"actual_update_mode": "F1", "change_tier": "tier_4_revision"},
            company_budget=budget_for_mode("F1"),
            prior_record=prior_root,
        )

    if prior_root is None:
        return AutoCompanyExecutionContext(
            update_mode="initial",
            change_tier="initial",
            cross_year_strategy=None,
            update_metadata={"actual_update_mode": "initial", "change_tier": "initial"},
            company_budget=budget_for_mode("initial"),
            prior_record=None,
        )

    engine = ChangeTriageEngine(db_dir=resolved_db_dir, output_root=output_root)
    reports = engine.triage_batch(
        [candidate.instrument_id],
        fiscal_year=candidate.fiscal_year,
        include_delisted_backfill=include_delisted_backfill,
    )
    report = reports[0] if reports else None
    if report is None:
        return AutoCompanyExecutionContext(
            update_mode="F1",
            change_tier="tier_2_structural",
            cross_year_strategy={
                "mode": "F1",
                "selection_overlay": build_cross_year_processing_context("F1").selection_overlay,
                "extraction_overlay": build_cross_year_processing_context("F1").extraction_overlay,
            },
            update_metadata={"actual_update_mode": "F1", "change_tier": "tier_2_structural"},
            company_budget=budget_for_mode("F1"),
            prior_record=prior_root,
        )
    planned = str(report.planned_update_mode or "F1")
    tier = str(report.change_tier or "tier_2_structural")
    if planned == "I1":
        mode = "I1"
        tier = "tier_1_routine" if tier == "initial" else tier
    elif planned == "F2":
        mode = "F2"
        tier = "tier_3_regime_reset"
    else:
        mode = "F1"
        if tier in {"tier_1_routine", "initial"}:
            tier = "tier_2_structural"

    regime_summary: dict[str, Any] | None = None
    if mode == "F2":
        is_trans, ttype = detect_restructuring_transition_year(
            fiscal_year=candidate.fiscal_year,
            titles=tuple(report.reasons or ()),
            restructuring_announced=True,
        )
        regime_summary = build_regime_metadata(
            candidate.instrument_id,
            candidate.fiscal_year,
            regime_transition_type=ttype or "major_asset_restructuring",
            effective_date=str(candidate.published_at or "")[:10] or None,
            is_transition_year=is_trans,
        ).model_dump(mode="json")

    cy_ctx = build_cross_year_processing_context(
        mode,  # type: ignore[arg-type]
        prior_paper=prior_root.workpaper if mode == "I1" else None,
        prior_open_gaps=_extract_open_gaps(prior_root) if mode == "I1" else (),
        regime_id=regime_summary["regime_id"] if regime_summary else None,
        is_transition_year=bool(regime_summary["is_transition_year"]) if regime_summary else False,
        transition_year_warning=(
            regime_summary.get("transition_year_warning") if regime_summary else None
        ),
    )
    cy_payload: dict[str, Any] = {
        "mode": mode,
        "selection_overlay": cy_ctx.selection_overlay,
        "extraction_overlay": cy_ctx.extraction_overlay,
    }
    if regime_summary is not None:
        cy_payload["regime"] = regime_summary
    if mode == "I1":
        cy_payload["prior_sections"] = [
            s.model_dump(mode="json") for s in prior_root.workpaper.reading_scope.sections
        ]
        cy_payload["prior_fact_texts"] = [
            f.text
            for el in workpaper_elements(prior_root.workpaper).values()
            for f in el.facts
        ]
        if cy_ctx.i1_prior_context is not None:
            cy_payload["i1_prior_context"] = cy_ctx.i1_prior_context.as_payload()

    return AutoCompanyExecutionContext(
        update_mode=mode,
        change_tier=tier,
        cross_year_strategy=cy_payload,
        update_metadata={"actual_update_mode": mode, "change_tier": tier},
        company_budget=budget_for_mode(mode),
        prior_record=prior_root,
        regime_summary=regime_summary,
    )


@dataclass
class AutoRevisionPrepassResult:
    """Structured outcome of the S4 ``R0 -> R1 -> F1`` + S4b pre-pass inside ``auto``."""

    completed_keys: set[tuple[str, int, str]] = field(default_factory=set)
    escalated_overrides: dict[tuple[str, int], tuple[str, str]] = field(default_factory=dict)
    extra_candidates: list[BatchCandidate] = field(default_factory=list)
    outcomes: list[CompanyBatchOutcome] = field(default_factory=list)
    st_succeeded_count: int = 0
    summary: dict[str, Any] = field(default_factory=dict)


def _extract_pages_safe(
    pdf_path: Path,
    *,
    sel_pages: Sequence[int] = (),
    target_sections: Sequence[Any] = (),
    preserve_note_markers: bool = False,
    prior_page_count: int | None = None,
) -> list[dict[str, Any]]:
    return extract_native_and_layout_pages_for_revision(
        pdf_path,
        sel_pages=sel_pages,
        target_sections=target_sections,
        preserve_note_markers=preserve_note_markers,
        prior_page_count=prior_page_count,
    )


def _extract_full_plain_pages(pdf_path: Path) -> list[dict[str, Any]]:
    from pypdf import PdfReader

    from research.document_processing.pdf import extract_selected_native_pages

    raw = pdf_path.read_bytes()
    total = len(PdfReader(str(pdf_path)).pages)
    res = extract_selected_native_pages(
        raw, target_pages=list(range(1, total + 1)), extraction_mode="plain"
    )
    return [{"page": p.page_number, "text": p.text} for p in res.pages]


def run_auto_revision_prepass(
    *,
    target_fiscal_years: Sequence[int],
    db_dir: str | Path,
    output_root: Path,
    checkpoint_root: Path,
    instrument_ids: Sequence[str] = (),
    exchanges: frozenset[str] | None = None,
    include_correction_notices: bool = True,
    include_prior_year_revisions: bool = True,
    change_tiers: frozenset[str] | None = None,
    max_items: int = 0,
    revision_provider: Any = None,
    allow_live_provider: bool = False,
    llm_config: Any = None,
    page_extractor: Callable[..., list[dict[str, Any]]] | None = None,
    base_dir: Path | None = None,
) -> AutoRevisionPrepassResult:
    """Execute S4 ``R0 -> R1 -> F1`` revisions & S4b notices before full worker dispatch."""
    result = AutoRevisionPrepassResult()
    if change_tiers is not None and "tier_4_revision" not in change_tiers:
        result.summary = {"skipped_by_change_tiers": True}
        return result

    resolved_db_dir = _resolve_path(db_dir, base_dir=base_dir)
    q_path, r_path, _ = resolve_domain_db_paths(output_root, db_dir=resolved_db_dir)
    max_fy = max(target_fiscal_years) if target_fiscal_years else get_shanghai_time().year - 1
    writer = CompanyProfileResearchWriter(output_root)
    extract_fn = page_extractor or _extract_pages_safe
    counts: Counter[str] = Counter()
    lazy_cfg = llm_config
    executed_items = 0
    st_flags: dict[str, bool] = {}

    def _get_cfg() -> Any:
        nonlocal lazy_cfg
        lazy_cfg = _ensure_live_llm_config(lazy_cfg)
        return lazy_cfg

    def _is_st_inst(code: str) -> bool:
        if code in st_flags:
            return st_flags[code]
        flag = False
        if q_path is not None and q_path.is_file():
            with contextlib.suppress(sqlite3.Error):
                with contextlib.closing(
                    sqlite3.connect(f"{q_path.resolve().as_uri()}?mode=ro", uri=True)
                ) as qconn:
                    qconn.execute("PRAGMA query_only=ON")
                    row = qconn.execute(
                        "SELECT is_st, name FROM instruments WHERE instrument_id = ? LIMIT 1",
                        (code,),
                    ).fetchone()
                    if row:
                        flag = bool(row[0]) or ("ST" in str(row[1] or "").upper())
        st_flags[code] = flag
        return flag

    seen_full: set[tuple[str, int, str]] = set()
    seen_notices: set[tuple[str, str]] = set()
    for fy in sorted(target_fiscal_years):
        disc = discover_pending_revisions(
            fiscal_year=fy,
            db_dir=resolved_db_dir,
            output_root=output_root,
            instrument_ids=instrument_ids,
            include_correction_notices=include_correction_notices,
            include_prior_year_revisions=include_prior_year_revisions,
        )
        counts["skipped_current"] += int(disc.get("skipped_current") or 0)
        for item in disc.get("pending_full_revisions") or ():
            if max_items > 0 and executed_items >= max_items:
                break
            code = str(item["instrument_id"]).upper()
            row_fy = int(item["fiscal_year"])
            new_hash = str(item["content_hash"])
            key = (code, row_fy, new_hash)
            if key in seen_full:
                continue
            seen_full.add(key)
            if exchanges and _exchange_code(code) not in exchanges:
                continue
            prior_pdf_s = item.get("prior_pdf_path")
            new_pdf_s = item.get("new_pdf_path")
            recs = _load_records_for_instrument_fy(output_root, code, row_fy)
            pred_h = item.get("predecessor_content_hash")
            pred_recs = [r for r in recs if pred_h and r.report.document_version == pred_h]
            root = _select_reviewed_base_root(pred_recs or recs)
            if root is None or not prior_pdf_s or not new_pdf_s:
                result.escalated_overrides[(code, row_fy)] = ("F1", "tier_4_revision")
                counts["escalated_f1"] += 1
                if row_fy < max_fy and new_pdf_s and Path(new_pdf_s).is_file():
                    result.extra_candidates.append(_candidate_from_revision_item(item, root))
                continue

            t0 = time.monotonic()
            cons = consolidate_prior_snapshot_for_revision(
                recs, root, record_identity_fn=_record_processing_identity
            )
            sel_pages = sorted({s.page for e in cons.paper.evidence for s in e.source_spans})
            gen = cons.paper.generation
            pre_ver = str(getattr(gen, "preprocessing_version", "") or "") if gen else ""
            trans_ver = str(getattr(cons.paper.reading_scope, "transcription_version", "") or "")
            preserve_notes = "structured-note" in pre_ver or "structured-notes" in trans_ver
            prior_pages = extract_fn(
                Path(prior_pdf_s), sel_pages=sel_pages, preserve_note_markers=preserve_notes
            )
            new_pages = extract_fn(
                Path(new_pdf_s),
                sel_pages=sel_pages,
                target_sections=cons.paper.reading_scope.sections,
                preserve_note_markers=preserve_notes,
                prior_page_count=len(prior_pages),
            )
            new_report = cons.paper.report.model_copy(
                update={
                    "document_version": new_hash,
                    "document_type": "annual_report_correction",
                    "published_at": str(item.get("published_at") or cons.paper.report.published_at),
                }
            )
            active_provider = revision_provider
            owned_provider: _LazyRevisionProvider | None = None
            if active_provider is None and allow_live_provider:
                owned_provider = _LazyRevisionProvider(
                    lambda cfg_fn=_get_cfg, rep=new_report, dv=new_hash, lp=checkpoint_root / "revisions" / f"{code}-{row_fy}" / "budget.json": (
                        RevisionAndReconcileProvider(cfg_fn(), mode="R1", report=rep, document_version=dv, ledger_path=lp)
                    )
                )
                active_provider = owned_provider
            try:
                res = run_same_year_revision(
                    cons,
                    new_report=new_report,
                    prior_pages=prior_pages,
                    new_pages=new_pages,
                    writer=writer,
                    provider=active_provider,
                    companion_notices_absorbed=item.get("companion_notices") or (),
                    skipped_intermediate_versions=item.get("skipped_intermediate_versions") or (),
                    asset_decision_id=item.get("asset_decision_id"),
                    is_retroactive_prior_year=bool(item.get("is_retroactive_prior_year")),
                )
            finally:
                snap = owned_provider.usage_snapshot() if owned_provider is not None else {}
                if owned_provider is not None:
                    _close_provider_sync(owned_provider)

            if res.status == "completed" and res.actual_mode in {"R0", "R1"}:
                executed_items += 1
                result.completed_keys.add(key)
                counts[f"completed_{res.actual_mode.lower()}"] += 1
                if _is_st_inst(code):
                    result.st_succeeded_count += 1
                result.outcomes.append(
                    CompanyBatchOutcome(
                        instrument_id=code,
                        name=code,
                        outcome="succeeded",
                        elapsed_seconds=round(time.monotonic() - t0, 3),
                        physical_requests=int(snap.get("physical_requests") or res.llm_calls or 0),
                        conservative_tokens=int(snap.get("charged_tokens") or 0),
                        recoveries=int(snap.get("recoveries") or 0),
                        review_status="completed",
                        fiscal_year=row_fy,
                        update_mode=res.actual_mode,
                        change_tier="tier_4_revision",
                        evolution_id=res.evolution_id,
                        reconciliation_status=res.reconciliation_status,
                    )
                )
            else:
                result.escalated_overrides[(code, row_fy)] = ("F1", "tier_4_revision")
                counts["escalated_f1"] += 1
                if row_fy < max_fy and new_pdf_s and Path(new_pdf_s).is_file():
                    result.extra_candidates.append(_candidate_from_revision_item(item, root))

        for notice in disc.get("pending_standalone_notices") or ():
            if max_items > 0 and executed_items >= max_items:
                break
            code = str(notice["instrument_id"]).upper()
            ann_id = str(notice.get("announcement_id") or "")
            nkey = (code, ann_id)
            if nkey in seen_notices:
                continue
            seen_notices.add(nkey)
            if exchanges and _exchange_code(code) not in exchanges:
                continue
            notice_pdf_s = notice.get("canonical_path")
            notice_pages = (
                _extract_full_plain_pages(Path(notice_pdf_s))
                if (notice_pdf_s and Path(notice_pdf_s).is_file())
                else None
            )
            notice_text = "\n".join(str(p.get("text") or "") for p in (notice_pages or ()))
            screened = screen_correction_notice_impact(
                notice_text, local_pdf_exists=bool(notice_pages)
            )
            disp = screened["disposition"]
            if disp == "no_profile_impact":
                counts["s4b_no_impact_skipped"] += 1
                continue
            if disp == "pending_pdf_acquisition":
                counts["s4b_pending_pdf"] += 1
                continue
            row_fy = int(notice["fiscal_year"])
            recs = _load_records_for_instrument_fy(output_root, code, row_fy)
            root = _select_reviewed_base_root(recs)
            if root is None:
                counts["s4b_pending_escalation"] += 1
                continue
            active_provider = revision_provider
            owned_s4b: RevisionAndReconcileProvider | None = None
            if active_provider is None and allow_live_provider:
                owned_s4b = RevisionAndReconcileProvider(
                    _get_cfg(),
                    mode="R1",
                    report=root.report,
                    document_version=root.report.document_version,
                    ledger_path=checkpoint_root / "revisions" / f"{code}-{row_fy}-s4b" / "budget.json",
                )
                active_provider = owned_s4b
            if active_provider is None:
                counts["s4b_pending_escalation"] += 1
                continue
            cons = consolidate_prior_snapshot_for_revision(
                recs, root, record_identity_fn=_record_processing_identity
            )
            sel_pages = sorted({s.page for e in cons.paper.evidence for s in e.source_spans})
            primary_pdf = _resolve_blob_path_ro(r_path, cons.paper.report.document_version)
            primary_pages = extract_fn(primary_pdf, sel_pages=sel_pages) if primary_pdf else []
            try:
                s4b_res = execute_s4b_correction_addendum(
                    cons,
                    notice=notice,
                    primary_pages=primary_pages,
                    notice_pages=notice_pages,
                    provider=active_provider,
                    writer=writer,
                    is_retroactive_prior_year=row_fy < max_fy,
                )
            finally:
                if owned_s4b is not None:
                    _close_provider_sync(owned_s4b)
            if s4b_res.status == "completed":
                executed_items += 1
                counts["s4b_completed"] += 1
            else:
                counts["s4b_pending_escalation"] += 1

    result.summary = dict(counts)
    return result


def _exchange_code(instrument_id: str) -> str:
    suffix = instrument_id.rsplit(".", 1)[-1].upper() if "." in instrument_id else ""
    return _EXCHANGE_ALIASES.get(suffix, suffix)


def _resolve_blob_path_ro(research_db: Path | None, content_hash: str) -> Path | None:
    if research_db is None or not research_db.is_file() or not content_hash:
        return None
    try:
        with contextlib.closing(
            sqlite3.connect(f"{research_db.resolve().as_uri()}?mode=ro", uri=True)
        ) as conn:
            conn.execute("PRAGMA query_only=ON")
            row = conn.execute(
                "SELECT canonical_path FROM official_document_blobs WHERE content_hash = ? LIMIT 1",
                (content_hash,),
            ).fetchone()
            if row and row[0]:
                p = Path(str(row[0]))
                return p if p.is_file() else None
    except sqlite3.Error:
        return None
    return None


def _candidate_from_revision_item(
    item: Mapping[str, Any],
    root: CompanyProfileRuntimeRecordV3 | None,
) -> BatchCandidate:
    code = str(item["instrument_id"]).upper()
    row_fy = int(item["fiscal_year"])
    pdf_path = Path(str(item["new_pdf_path"]))
    return BatchCandidate(
        instrument_id=code,
        name=code,
        exchange=_exchange_code(code),
        fiscal_year=row_fy,
        asset_id=str(item.get("asset_decision_id") or f"rev-{code}-{row_fy}"),
        report_period=f"{row_fy}-12-31",
        announcement_id=str(item.get("asset_decision_id") or ""),
        attachment_id="",
        version_id="",
        content_hash=str(item["content_hash"]),
        source="cninfo",
        source_announcement_id="",
        published_at=str(item.get("published_at") or (root.report.published_at if root else "")),
        variant="correction",
        canonical_path=str(pdf_path),
        content_length=pdf_path.stat().st_size if pdf_path.is_file() else 0,
        integrity_status="valid",
        signature_status="valid_pdf",
        first_available_at=str(item.get("published_at") or ""),
    )


def _close_provider_sync(provider: Any) -> None:
    if hasattr(provider, "close") and callable(provider.close):
        provider.close()
        return
    import asyncio
    try:
        asyncio.run(provider.aclose())
    except RuntimeError:
        logger.debug("[AutoOrchestrator] skipped async close inside active loop")


def reconcile_published_cross_year_snapshot(
    candidate: BatchCandidate,
    *,
    output_root: Path,
    update_mode: str = "I1",
    regime_summary: Mapping[str, Any] | None = None,
    reconciler_provider: Any = None,
    new_full_pages: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Decoupled post-publish cross-year evolution writer; never rolls back V3 snapshots."""
    prior_recs = _load_records_for_instrument_fy(
        output_root, candidate.instrument_id, before_fiscal_year=candidate.fiscal_year
    )
    prior_root = _select_reviewed_base_root(prior_recs)
    if prior_root is None:
        return {"reconciliation_status": "not_applicable", "evolution_id": None, "error": None}
    cur_recs = _load_records_for_instrument_fy(
        output_root,
        candidate.instrument_id,
        fiscal_year=candidate.fiscal_year,
        document_version=candidate.content_hash,
    )
    cur_root = _select_reviewed_base_root(cur_recs) or (cur_recs[-1] if cur_recs else None)
    if cur_root is None:
        return {"reconciliation_status": "not_applicable", "evolution_id": None, "error": None}
    try:
        pages = list(new_full_pages) if new_full_pages is not None else (
            _extract_full_plain_pages(Path(candidate.canonical_path))
            if candidate.canonical_path and Path(candidate.canonical_path).is_file()
            else []
        )
        p_paper, p_wid, p_eff = extract_projected_effective_facts(prior_recs, prior_root)
        c_paper, c_wid, c_eff = extract_projected_effective_facts(cur_recs, cur_root)
        evo = reconcile_cross_year_profiles(
            instrument_id=candidate.instrument_id,
            from_work_id=p_wid,
            from_paper=p_paper,
            to_work_id=c_wid,
            to_paper=c_paper,
            from_effective_facts=p_eff,
            to_effective_facts=c_eff,
            new_full_pages=pages,
            update_mode=update_mode if update_mode in {"I1", "F1", "F2"} else "I1",
            regime_transition_summary=regime_summary,
            provider=reconciler_provider,
        )
        writer = CompanyProfileResearchWriter(output_root)
        evo_id, _path, recon_status, recon_err = persist_cross_year_evolution(writer, evo)
        return {
            "reconciliation_status": recon_status,
            "evolution_id": evo_id,
            "error": recon_err,
        }
    except Exception as exc:  # noqa: BLE001 - decoupled reconciliation must NEVER fail snapshot
        err = f"{type(exc).__name__}: {str(exc)[:240]}"
        logger.warning(
            "[AutoOrchestrator] post-publish reconciliation failed for %s FY%s: %s",
            candidate.instrument_id,
            candidate.fiscal_year,
            err,
        )
        return {"reconciliation_status": "failed_pending_retry", "evolution_id": None, "error": err}


def format_orchestration_summary_lines(snapshot: Mapping[str, Any]) -> list[str]:
    """Append concise Phase 2 orchestration stats to Telegram progress cards."""
    lines: list[str] = []
    fys = snapshot.get("fiscal_years")
    if fys:
        lines.append(f"财年: `{','.join(str(y) for y in fys)}` | 策略: `{snapshot.get('update_strategy', 'auto')}`")
    tiers = snapshot.get("change_tiers")
    if tiers:
        lines.append(f"分层过滤: `{','.join(str(t) for t in tiers)}`")
    mode_counts = snapshot.get("mode_counts")
    if isinstance(mode_counts, Mapping) and mode_counts:
        parts = [f"{k}=`{v}`" for k, v in sorted(mode_counts.items())]
        lines.append("模式分布: " + " | ".join(parts))
    rev_sum = snapshot.get("auto_revisions_summary")
    if isinstance(rev_sum, Mapping) and rev_sum:
        if rev_sum.get("dry_run_preview"):
            lines.append(
                f"S4预通道(预演): 待修全文 `{rev_sum.get('pending_full_revisions', 0)}` | "
                f"独立更正 `{rev_sum.get('pending_standalone_notices', 0)}`"
            )
        elif not rev_sum.get("skipped_by_change_tiers"):
            lines.append(
                f"S4预通道: R0 `{rev_sum.get('completed_r0', 0)}` | R1 `{rev_sum.get('completed_r1', 0)}` | "
                f"S4b `{rev_sum.get('s4b_completed', 0)}` | 升F1 `{rev_sum.get('escalated_f1', 0)}`"
            )
    rv = snapshot.get("revisions_summary")
    if isinstance(rv, Mapping) and rv:
        if rv.get("dry_run"):
            lines.append(f"修订扫描(预演): 待修全文 `{rv.get('pending_full_revision_count', 0)}` | 独立更正 `{rv.get('pending_standalone_notice_count', 0)}` | 已最新 `{rv.get('skipped_current', 0)}`")
        else:
            lines.append(f"修订执行: 待修全文 `{rv.get('pending_full_revision_count', 0)}` | R0 `{rv.get('executed_r0_count', 0)}` | R1 `{rv.get('executed_r1_count', 0)}` | S4b `{int((rv.get('summary') or {}).get('s4b_completed', 0))}` | 升F1 `{rv.get('escalated_f1_count', 0)}` | 已最新 `{rv.get('skipped_current', 0)}`")
    rc = snapshot.get("reconciliation_summary")
    if isinstance(rc, Mapping) and rc:
        lines.append(f"跨期对账: 候选 `{rc.get('candidate_count', 0)}` | 已补跑 `{rc.get('reconciled_count', 0)}` | 已最新 `{rc.get('skipped_up_to_date', 0)}` | 失败 `{rc.get('failed_count', 0)}`")
    recon_fail = int(snapshot.get("reconciliation_failed_count", 0) or 0)
    if recon_fail:
        lines.append(f"跨期对账待补跑: `{recon_fail}` (`failed_pending_retry`)")
    return lines


def build_sequenced_fy_queues(
    pending: Sequence[BatchCandidate],
) -> tuple[dict[str, list[BatchCandidate]], list[str]]:
    """Group pending candidates by ``instrument_id`` sorted ascending by ``fiscal_year``."""
    queues: dict[str, list[BatchCandidate]] = {}
    order: list[str] = []
    for cand in pending:
        inst = cand.instrument_id
        if inst not in queues:
            queues[inst] = []
            order.append(inst)
        queues[inst].append(cand)
    for items in queues.values():
        items.sort(key=lambda c: int(c.fiscal_year))
    return queues, order


def pop_next_eligible_candidate(
    queues: dict[str, list[BatchCandidate]],
    order: Sequence[str],
    active_insts: set[str],
) -> BatchCandidate | None:
    """Return next eligible candidate respecting per-company ascending-FY serialization."""
    for inst in order:
        if inst in active_insts:
            continue
        items = queues.get(inst)
        if items:
            active_insts.add(inst)
            return items.pop(0)
    return None


def drain_skipped_after_failure(
    queues: dict[str, list[BatchCandidate]],
    inst: str,
    failed_fy: int,
) -> list[CompanyBatchOutcome]:
    """Skip all remaining ``fy > failed_fy`` for ``inst`` after FY ``failed_fy`` failed."""
    remaining = queues.get(inst)
    if not remaining:
        return []
    skipped_outcomes: list[CompanyBatchOutcome] = []
    keep: list[BatchCandidate] = []
    for cand in remaining:
        if int(cand.fiscal_year) > int(failed_fy):
            skipped_outcomes.append(
                CompanyBatchOutcome(
                    instrument_id=cand.instrument_id,
                    name=cand.name,
                    outcome="failed",
                    elapsed_seconds=0.0,
                    fiscal_year=int(cand.fiscal_year),
                    error=f"prior_fy_failed:FY{int(failed_fy)}",
                )
            )
        else:
            keep.append(cand)
    queues[inst] = keep
    return skipped_outcomes


def has_queued_candidates(queues: Mapping[str, Sequence[BatchCandidate]]) -> bool:
    return any(bool(items) for items in queues.values())


def run_revisions_only_multi_fy(
    *,
    target_fys: Sequence[int],
    db_dir: Path,
    output_root: Path,
    checkpoint_root: Path,
    instrument_ids: Sequence[str],
    include_correction_notices: bool,
    include_prior_year_revisions: bool,
    dry_run: bool,
    exchanges: frozenset[str] | None = None,
    max_items: int = 0,
    revision_provider: Any = None,
    allow_live_provider: bool = False,
    llm_config: Any = None,
) -> dict[str, Any]:
    """Run ``revisions_only`` across ``target_fys`` without double-counting prior years."""
    from .revision_executor import discover_and_run_revisions_batch

    eff_fys = [max(target_fys)] if (include_prior_year_revisions and target_fys) else list(target_fys)
    if not dry_run and revision_provider is None and allow_live_provider:
        pre = run_auto_revision_prepass(
            target_fiscal_years=eff_fys, db_dir=db_dir, output_root=output_root,
            checkpoint_root=checkpoint_root, instrument_ids=instrument_ids, exchanges=exchanges,
            include_correction_notices=include_correction_notices,
            include_prior_year_revisions=include_prior_year_revisions,
            max_items=max_items, allow_live_provider=True, llm_config=llm_config,
        )
        return {
            "schema_version": "company_profile_revisions_batch.v1",
            "fiscal_years": list(target_fys), "dry_run": False,
            "pending_full_revision_count": len(pre.outcomes) + int(pre.summary.get("escalated_f1", 0)),
            "pending_standalone_notice_count": int(pre.summary.get("s4b_completed", 0)) + int(pre.summary.get("s4b_pending_escalation", 0)),
            "skipped_current": int(pre.summary.get("skipped_current", 0)), "executed_r0_count": int(pre.summary.get("completed_r0", 0)),
            "executed_r1_count": int(pre.summary.get("completed_r1", 0)),
            "escalated_f1_count": int(pre.summary.get("escalated_f1", 0)), "summary": pre.summary,
        }
    items = [
        discover_and_run_revisions_batch(
            fiscal_year=tfy, db_dir=db_dir, output_root=output_root, instrument_ids=instrument_ids,
            include_correction_notices=include_correction_notices,
            include_prior_year_revisions=include_prior_year_revisions,
            dry_run=dry_run, provider=revision_provider,
        )
        for tfy in eff_fys
    ]
    return {
        **items[-1], "fiscal_years": list(target_fys),
        "pending_full_revision_count": sum(int(r.get("pending_full_revision_count", 0)) for r in items),
        "pending_standalone_notice_count": sum(int(r.get("pending_standalone_notice_count", 0)) for r in items),
        "skipped_current": sum(int(r.get("skipped_current", 0)) for r in items),
        "executed_r0_count": sum(int(r.get("executed_r0_count", 0)) for r in items),
        "executed_r1_count": sum(int(r.get("executed_r1_count", 0)) for r in items),
        "escalated_f1_count": sum(int(r.get("escalated_f1_count", 0)) for r in items),
    }


def prepare_batch_worklist(
    *,
    target_fys: Sequence[int],
    db_dir: str | Path,
    exchanges: Any,
    instrument_ids: Any,
    st_policy: str,
    delisted_backfill: bool,
    existing_versions: Mapping[str, set[str]],
    skip_exist: bool,
    strategy: str,
    tier_filter: frozenset[str] | None,
    with_correction_notices: bool,
    with_prior_year_revisions: bool,
    is_dry_run: bool,
    lim: int,
    output_root: Path,
    checkpoint_root: Path,
    revision_provider: Any,
    allow_live_rev_provider: bool,
    llm_config: Any,
    base_dir: Path | None,
) -> dict[str, Any]:
    """Discover multi-FY candidates, run S4 pre-pass (auto), and filter ``change_tiers``."""
    from .batch_candidates import discover_batch_candidates
    from .cross_year_reconciler import filter_candidates_by_update_strategy

    norm_exchanges = _normalize_exchanges(exchanges)
    norm_insts = _coerce_str_list(instrument_ids, upper=True)
    candidates: list[BatchCandidate] = []
    for tfy in target_fys:
        candidates.extend(
            discover_batch_candidates(
                fiscal_year=tfy,
                db_dir=db_dir,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                st_inclusion_policy=st_policy,
                include_delisted_backfill=delisted_backfill,
                existing_profiled_instruments=(
                    existing_versions.keys() if st_policy == "existing_profiled_st" else None
                ),
                base_dir=base_dir,
            )
        )
    prepass = AutoRevisionPrepassResult()
    if strategy == "auto" and is_dry_run and (tier_filter is None or "tier_4_revision" in tier_filter):
        n_full = n_notices = 0
        seen_f: set[tuple[str, int, str]] = set()
        seen_n: set[tuple[str, str]] = set()
        resolved_db = _resolve_path(db_dir, base_dir=base_dir)
        for tfy in sorted(target_fys):
            disc = discover_pending_revisions(
                fiscal_year=tfy,
                db_dir=resolved_db,
                output_root=output_root,
                instrument_ids=norm_insts,
                include_correction_notices=with_correction_notices,
                include_prior_year_revisions=with_prior_year_revisions,
            )
            for it in disc.get("pending_full_revisions") or ():
                code = str(it["instrument_id"]).upper()
                k = (code, int(it["fiscal_year"]), str(it["content_hash"]))
                if k not in seen_f and (not norm_exchanges or _exchange_code(code) in norm_exchanges):
                    seen_f.add(k)
                    n_full += 1
            for n in disc.get("pending_standalone_notices") or ():
                code = str(n["instrument_id"]).upper()
                k2 = (code, str(n.get("announcement_id") or ""))
                if k2 not in seen_n and (not norm_exchanges or _exchange_code(code) in norm_exchanges):
                    seen_n.add(k2)
                    n_notices += 1
        prepass.summary = {
            "dry_run_preview": True,
            "pending_full_revisions": n_full,
            "pending_standalone_notices": n_notices,
        }
    elif strategy == "auto" and not is_dry_run:
        prepass = run_auto_revision_prepass(
            target_fiscal_years=target_fys,
            db_dir=db_dir,
            output_root=output_root,
            checkpoint_root=checkpoint_root,
            instrument_ids=norm_insts,
            exchanges=norm_exchanges,
            include_correction_notices=with_correction_notices,
            include_prior_year_revisions=with_prior_year_revisions,
            change_tiers=tier_filter,
            max_items=lim,
            revision_provider=revision_provider,
            allow_live_provider=allow_live_rev_provider,
            llm_config=llm_config,
            base_dir=base_dir,
        )
        seen_c = {(c.instrument_id, int(c.fiscal_year), c.content_hash) for c in candidates}
        for extra in prepass.extra_candidates:
            ek = (extra.instrument_id, int(extra.fiscal_year), extra.content_hash)
            if ek not in seen_c:
                candidates.append(extra)
                seen_c.add(ek)

    pending: list[BatchCandidate] = []
    skipped_existing = 0
    st_skipped_existing = 0
    for cand in candidates:
        ck = (cand.instrument_id, int(cand.fiscal_year), cand.content_hash)
        if ck in prepass.completed_keys:
            continue
        if skip_exist and cand.content_hash in existing_versions.get(cand.instrument_id, set()):
            skipped_existing += 1
            if cand.is_st:
                st_skipped_existing += 1
            continue
        pending.append(cand)

    if strategy in {"incremental_only", "full_only"} and pending:
        resolved_db = _resolve_path(db_dir, base_dir=base_dir)
        by_fy: dict[int, list[BatchCandidate]] = {}
        for cand in pending:
            by_fy.setdefault(int(cand.fiscal_year), []).append(cand)
        allowed_keys: set[tuple[str, int, str]] = set()
        for grp_fy, grp_cands in by_fy.items():
            for kept_c in filter_candidates_by_update_strategy(
                grp_cands,
                strategy=strategy,
                fiscal_year=grp_fy,
                db_dir=resolved_db,
                output_root=output_root,
            ):
                allowed_keys.add((kept_c.instrument_id, int(kept_c.fiscal_year), kept_c.content_hash))
        pending = [c for c in pending if (c.instrument_id, int(c.fiscal_year), c.content_hash) in allowed_keys]

    if tier_filter is not None and pending:
        min_fy_by_inst: dict[str, int] = {}
        for cand in pending:
            cur = min_fy_by_inst.get(cand.instrument_id)
            if cur is None or int(cand.fiscal_year) < cur:
                min_fy_by_inst[cand.instrument_id] = int(cand.fiscal_year)
        kept: list[BatchCandidate] = []
        for cand in pending:
            # Defer tier check when an earlier FY for the same company is queued in this batch.
            if int(cand.fiscal_year) > min_fy_by_inst[cand.instrument_id]:
                kept.append(cand)
                continue
            ov = prepass.escalated_overrides.get((cand.instrument_id, int(cand.fiscal_year)))
            ctx = build_auto_company_execution_context(
                cand,
                output_root=output_root,
                db_dir=db_dir,
                include_delisted_backfill=delisted_backfill,
                forced_update_mode=ov[0] if ov else None,
                forced_change_tier=ov[1] if ov else None,
                base_dir=base_dir,
            )
            if ctx.change_tier in tier_filter:
                kept.append(cand)
        pending = kept

    if lim > 0:
        pending = pending[: max(0, lim - len(prepass.outcomes))]
    return {
        "candidates": candidates,
        "pending": pending,
        "skipped_existing": skipped_existing,
        "st_skipped_existing": st_skipped_existing,
        "prepass": prepass,
    }
