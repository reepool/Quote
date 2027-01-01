"""Authoritative full-market annual company-profile batch service.

Single application owner for full-market / subset batch runs triggered manually
via Telegram ``/run company_profile_annual_batch_sync`` or CLI/tests.

Responsibilities:
- Read-only candidate discovery against ``data/research.db`` + ``data/quotes.db``.
- Idempotent skipping of companies already persisted in ``output_root`` with a
  valid ``CompanyProfileRuntimeRecordV3`` matching the same ``document_version``.
- Bounded local PDF pre-parsing (``pdfium_native``) with zero-text scanned PDF
  detection (``6.HM1``) and bounded GPU-first OCR fallback
  (``pdfium_paddleocr_gpu`` when available, else ``pdfium_paddleocr_cpu``).
- Bounded company-level concurrency (default 16, clamped 1..20) with launch
  stagger, delegating every company directly to the single authoritative owner
  ``research.company_profile.task_entry.execute_configured_task`` (never
  duplicating extraction/review/writer loops).
- Atomic ``batch_progress.json`` checkpointing, structured ``logging``,
  ``worker_context.yield_checkpoint`` integration (for Telegram ``/status`` and
  ``/stop``), periodic Telegram progress cards, and consecutive-failure circuit
  breaking.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import fcntl
import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from research.company_profile import task_entry
from research.company_profile.operations import DEFAULT_OUTPUT_ROOT, OfficialAnnualReportPageSource
from research.company_profile.reads import (
    CompanyProfileReadService,
    READ_INDEX_FILENAME,
    _CompanyProfileReadIndex,
)
from research.company_profile.record_models import COMMON_CORE_STORAGE_NAMESPACE
from research.company_profile.task_entry import CompanyProfileTaskPlan, logical_route_snapshot
from research.company_profile.work_infra import (
    BusinessProfileWorkRepository,
    register_business_profile_shared_annual_report_asset,
)
from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY
from research.company_profile.workpaper_llm import FOCUSED_REVIEW_SECTION_GUIDE_VERSION
from research.company_profile.workpaper_metric_format import EXACT_DECIMAL_METRIC_FORMAT_POLICY
from research.company_profile.workpaper_review import (
    DEFAULT_FOCUSED_REVIEW_SHARD_SIZE,
    REVIEW_LOCAL_ADDITIONS_POLICY,
)
from research.company_profile.workpaper_semantic_policy import SEMANTIC_BOUNDARY_POLICY
from research.document_processing.annual_report_pdf_artifacts import (
    BusinessProfilePdfArtifact,
    BusinessProfilePdfArtifactExtractor,
    BusinessProfilePdfArtifactStore,
    merge_business_profile_pdf_artifacts,
)
from research.storage import ResearchStorageManager
from typing import Any
from utils import worker_context
from utils.config_manager import ResearchConfig, ResearchStorageConfig, UnifiedConfigManager
from utils.date_utils import get_shanghai_time
from utils.llm.models import project_root

from .batch_candidates import (
    BAD_FOLLOW_UP_STATES,
    BATCH_PROGRESS_SCHEMA_VERSION,
    BatchCandidate,
    COMPANY_BUDGET,
    COMPLETE_REVIEW_STATUSES,
    CompanyBatchOutcome,
    CompanyExecutor,
    DEFAULT_APPROVAL_REFERENCE,
    DEFAULT_BATCH_CHECKPOINT_ROOT,
    DEFAULT_CONCURRENCY,
    DEFAULT_FISCAL_YEAR,
    DEFAULT_LAUNCH_STAGGER_SECONDS,
    DEFAULT_LOG_EVERY_COMPANIES,
    DEFAULT_LOG_INTERVAL_SECONDS,
    DEFAULT_MAX_CONSECUTIVE_FAILURES,
    DEFAULT_PDF_WORKERS,
    DEFAULT_PROGRESS_EVERY_COMPANIES,
    DEFAULT_PROGRESS_INTERVAL_SECONDS,
    DEFAULT_ST_INCLUSION_POLICY,
    DEFAULT_SUBPROCESS_TERMINATE_TIMEOUT_SECONDS,
    DEFAULT_UPDATE_STRATEGY,
    MAX_CONCURRENCY,
    MAX_PDF_WORKERS,
    MIN_CONCURRENCY,
    MIN_PDF_WORKERS,
    PdfPreparser,
    ProgressCallback,
    REQUIRED_BATCH_POLICIES,
    ST_INCLUSION_POLICIES,
    UPDATE_STRATEGIES,
    WORKER_SPEC_SCHEMA_VERSION,
    _CANONICAL_A_SHARE_RE,
    _EXCHANGE_ALIASES,
    _PinnedPdfArtifactStore,
    _SingleCandidateAssetAccess,
    _coerce_bool,
    _coerce_float,
    _coerce_int,
    _coerce_str_list,
    _extract_budget_metrics,
    _normalize_exchanges,
    _normalize_st_inclusion_policy,
    _normalize_update_strategy,
    _open_readonly_sqlite,
    _preparse_candidate_pdf,
    _publish_staged_v3_outputs,
    _resolve_ocr_engine_profile,
    _resolve_path,
    _sha256_file,
    _write_bytes_atomic,
    _write_json_atomic,
    build_company_task_plan,
    discover_batch_candidates,
    discover_triage_universe,
    find_existing_document_versions,
    resolve_default_output_root,
)
from .batch_auto_orchestrator import (
    BATCH_LOCK_FILENAME,
    CHANGE_TIER_ALIASES,
    MODE_BUDGETS,
    AutoCompanyExecutionContext,
    AutoRevisionPrepassResult,
    BatchRunFileLock,
    RevisionAndReconcileProvider,
    budget_for_mode,
    build_auto_company_execution_context,
    normalize_change_tiers,
    reconcile_published_cross_year_snapshot,
    resolve_target_fiscal_years,
    run_auto_revision_prepass,
)
from .batch_runner import (
    _build_worker_subprocess_env,
    _coerce_outcome,
    _emit_progress,
    _execute_single_company_default,
    _execute_worker_spec,
    _format_duration,
    _main,
    _read_log_tail,
    _run_single_company_worker,
    _terminate_subprocess,
    format_batch_progress_message,
    run_company_profile_annual_batch,
)
__all__ = [
    "Any",
    "Awaitable",
    "BAD_FOLLOW_UP_STATES",
    "BATCH_LOCK_FILENAME",
    "BATCH_PROGRESS_SCHEMA_VERSION",
    "AutoCompanyExecutionContext",
    "AutoRevisionPrepassResult",
    "BatchCandidate",
    "BatchRunFileLock",
    "CHANGE_TIER_ALIASES",
    "MODE_BUDGETS",
    "RevisionAndReconcileProvider",
    "budget_for_mode",
    "build_auto_company_execution_context",
    "normalize_change_tiers",
    "reconcile_published_cross_year_snapshot",
    "resolve_target_fiscal_years",
    "run_auto_revision_prepass",
    "BusinessProfilePdfArtifact",
    "BusinessProfilePdfArtifactExtractor",
    "BusinessProfilePdfArtifactStore",
    "BusinessProfileWorkRepository",
    "COMMON_CORE_STORAGE_NAMESPACE",
    "COMPANY_BUDGET",
    "COMPLETE_REVIEW_STATUSES",
    "Callable",
    "Collection",
    "CompanyBatchOutcome",
    "CompanyExecutor",
    "CompanyProfileReadService",
    "CompanyProfileTaskPlan",
    "DEFAULT_APPROVAL_REFERENCE",
    "DEFAULT_BATCH_CHECKPOINT_ROOT",
    "DEFAULT_CONCURRENCY",
    "DEFAULT_FISCAL_YEAR",
    "DEFAULT_FOCUSED_REVIEW_SHARD_SIZE",
    "DEFAULT_LAUNCH_STAGGER_SECONDS",
    "DEFAULT_LOG_EVERY_COMPANIES",
    "DEFAULT_LOG_INTERVAL_SECONDS",
    "DEFAULT_MAX_CONSECUTIVE_FAILURES",
    "DEFAULT_OUTPUT_ROOT",
    "DEFAULT_PDF_WORKERS",
    "DEFAULT_PROGRESS_EVERY_COMPANIES",
    "DEFAULT_PROGRESS_INTERVAL_SECONDS",
    "DEFAULT_ST_INCLUSION_POLICY",
    "DEFAULT_SUBPROCESS_TERMINATE_TIMEOUT_SECONDS",
    "DEFAULT_UPDATE_STRATEGY",
    "EXACT_DECIMAL_METRIC_FORMAT_POLICY",
    "FOCUSED_REVIEW_SECTION_GUIDE_VERSION",
    "MAX_CONCURRENCY",
    "MAX_PDF_WORKERS",
    "MIN_CONCURRENCY",
    "MIN_PDF_WORKERS",
    "Mapping",
    "OfficialAnnualReportPageSource",
    "Path",
    "PdfPreparser",
    "ProgressCallback",
    "READ_INDEX_FILENAME",
    "REQUIRED_BATCH_POLICIES",
    "REVIEW_LOCAL_ADDITIONS_POLICY",
    "ResearchConfig",
    "ResearchStorageConfig",
    "ResearchStorageManager",
    "SEMANTIC_BOUNDARY_POLICY",
    "ST_INCLUSION_POLICIES",
    "Sequence",
    "UPDATE_STRATEGIES",
    "UnifiedConfigManager",
    "WORKER_SPEC_SCHEMA_VERSION",
    "WORKPAPER_FOCUSED_REVIEW_POLICY",
    "_CANONICAL_A_SHARE_RE",
    "_CompanyProfileReadIndex",
    "_EXCHANGE_ALIASES",
    "_PinnedPdfArtifactStore",
    "_SingleCandidateAssetAccess",
    "_build_worker_subprocess_env",
    "_coerce_bool",
    "_coerce_float",
    "_coerce_int",
    "_coerce_outcome",
    "_coerce_str_list",
    "_emit_progress",
    "_execute_single_company_default",
    "_execute_worker_spec",
    "_extract_budget_metrics",
    "_format_duration",
    "_main",
    "_normalize_exchanges",
    "_normalize_st_inclusion_policy",
    "_normalize_update_strategy",
    "_open_readonly_sqlite",
    "_preparse_candidate_pdf",
    "_publish_staged_v3_outputs",
    "_read_log_tail",
    "_resolve_ocr_engine_profile",
    "_resolve_path",
    "_run_single_company_worker",
    "_sha256_file",
    "_terminate_subprocess",
    "_write_bytes_atomic",
    "_write_json_atomic",
    "argparse",
    "asdict",
    "asyncio",
    "build_company_task_plan",
    "contextlib",
    "dataclass",
    "date",
    "discover_batch_candidates",
    "discover_triage_universe",
    "fcntl",
    "find_existing_document_versions",
    "format_batch_progress_message",
    "get_shanghai_time",
    "hashlib",
    "json",
    "logging",
    "logical_route_snapshot",
    "merge_business_profile_pdf_artifacts",
    "os",
    "project_root",
    "re",
    "register_business_profile_shared_annual_report_asset",
    "resolve_default_output_root",
    "run_company_profile_annual_batch",
    "shutil",
    "sqlite3",
    "sys",
    "task_entry",
    "tempfile",
    "time",
    "worker_context",
]

if __name__ == "__main__":
    raise SystemExit(_main())
