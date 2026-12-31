"""Narrow shared storage, queue, frontier, and asset primitives for company profiles.

Extracted from ``research/business_profile_async_production.py``,
``research/business_profile_production_operations.py``,
``research/business_profile_documents.py``,
``research/business_profile_checkpoint_lifecycle.py``, and
``research/business_profile_source_assets.py`` (ARCH-17).

Contains zero legacy semantic-pipeline imports, zero import-time side effects,
and zero hardcoded ``/tmp`` paths.
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import logging
import re
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from research.announcement_assets import EnsureRequest
from research.announcements import (
    AnnouncementAttachment,
    AnnouncementRecord,
    build_announcement_key,
)
from typing import Any, List, Optional
from utils.date_utils import get_shanghai_time

from .asset_registry import (
    ASYNC_REPORT_SCHEMA_VERSION,
    AUTOMATIC_DOCUMENT_TYPES,
    BUSINESS_PROFILE_FRONTIER_SCHEMA_VERSION,
    BUSINESS_PROFILE_SOURCE_ASSET_SCHEMA_VERSION,
    BUSINESS_PROFILE_USABLE_SOURCE_ASSET_STATUSES,
    BusinessProfileAnnouncementFrontierRepository,
    BusinessProfileDocumentClassification,
    CHECKPOINT_FILE_PREFIX,
    CHECKPOINT_FILE_SUFFIX,
    CLAIMABLE_STATUSES,
    FORCE_REPLAYABLE_STATUSES,
    TERMINAL_STATUSES,
    WORK_SCHEMA_VERSION,
    WORK_STAGES,
    _FULL_REPORT_SUFFIX_RE,
    _PERIODIC_REPORT_TITLE_RE,
    _SPACE_RE,
    _TAG_RE,
    _canonical_json,
    _checkpoint_knowledge_cutoff,
    _checkpoint_matches_work_scope,
    _classify_periodic_report,
    _date_text,
    _frontier_sort_key,
    _logical_scope_payload,
    _normalize_bound_shared_asset,
    _normalized_optional_date,
    _required_text,
    _rotated_checkpoint_path,
    _stable_hash,
    business_profile_document_family,
    classify_business_profile_document,
    delete_owned_checkpoint_file,
    infer_business_profile_report_period,
    infer_profile_change_event_hints,
    normalize_announcement_title,
    owned_checkpoint_path,
    project_bound_business_profile_source_asset,
    register_business_profile_shared_annual_report_asset,
)
from .work_repository import (
    BusinessProfileWorkRepository,
    _decode_work_row,
    _identity_filter,
    _stage,
    versioned_work_identity_hash,
)
from .stage_queue import (
    BusinessProfileStorageReadiness,
    BusinessProfileWriteCoordinator,
    CompanyProfileWorkQueueRunner,
    StageBudget,
    _ASYNC_IO_EXECUTOR,
    _ASYNC_IO_EXECUTOR_LOCK,
    _WRITE_COORDINATOR_CREATION_LOCK,
    _get_async_io_executor,
    _is_provider_congestion_error,
    _migrate_unfinished_legacy_publish_items,
    _percentile,
    _retryable,
    _run_thread_call,
    ensure_business_profile_storage_ready,
    get_business_profile_write_coordinator,
)
__all__ = [
    "ASYNC_REPORT_SCHEMA_VERSION",
    "AUTOMATIC_DOCUMENT_TYPES",
    "AnnouncementAttachment",
    "AnnouncementRecord",
    "Any",
    "Awaitable",
    "BUSINESS_PROFILE_FRONTIER_SCHEMA_VERSION",
    "BUSINESS_PROFILE_SOURCE_ASSET_SCHEMA_VERSION",
    "BUSINESS_PROFILE_USABLE_SOURCE_ASSET_STATUSES",
    "BusinessProfileAnnouncementFrontierRepository",
    "BusinessProfileDocumentClassification",
    "BusinessProfileStorageReadiness",
    "BusinessProfileWorkRepository",
    "BusinessProfileWriteCoordinator",
    "CHECKPOINT_FILE_PREFIX",
    "CHECKPOINT_FILE_SUFFIX",
    "CLAIMABLE_STATUSES",
    "Callable",
    "CompanyProfileWorkQueueRunner",
    "EnsureRequest",
    "FORCE_REPLAYABLE_STATUSES",
    "Iterable",
    "List",
    "Mapping",
    "Optional",
    "Path",
    "Sequence",
    "StageBudget",
    "TERMINAL_STATUSES",
    "ThreadPoolExecutor",
    "WORK_SCHEMA_VERSION",
    "WORK_STAGES",
    "_ASYNC_IO_EXECUTOR",
    "_ASYNC_IO_EXECUTOR_LOCK",
    "_FULL_REPORT_SUFFIX_RE",
    "_PERIODIC_REPORT_TITLE_RE",
    "_SPACE_RE",
    "_TAG_RE",
    "_WRITE_COORDINATOR_CREATION_LOCK",
    "_canonical_json",
    "_checkpoint_knowledge_cutoff",
    "_checkpoint_matches_work_scope",
    "_classify_periodic_report",
    "_date_text",
    "_decode_work_row",
    "_frontier_sort_key",
    "_get_async_io_executor",
    "_identity_filter",
    "_is_provider_congestion_error",
    "_logical_scope_payload",
    "_migrate_unfinished_legacy_publish_items",
    "_normalize_bound_shared_asset",
    "_normalized_optional_date",
    "_percentile",
    "_required_text",
    "_retryable",
    "_rotated_checkpoint_path",
    "_run_thread_call",
    "_stable_hash",
    "_stage",
    "asyncio",
    "build_announcement_key",
    "business_profile_document_family",
    "classify_business_profile_document",
    "contextmanager",
    "dataclass",
    "datetime",
    "delete_owned_checkpoint_file",
    "deque",
    "ensure_business_profile_storage_ready",
    "field",
    "functools",
    "get_business_profile_write_coordinator",
    "get_shanghai_time",
    "hashlib",
    "infer_business_profile_report_period",
    "infer_profile_change_event_hints",
    "json",
    "logging",
    "normalize_announcement_title",
    "owned_checkpoint_path",
    "project_bound_business_profile_source_asset",
    "re",
    "register_business_profile_shared_annual_report_asset",
    "sqlite3",
    "threading",
    "time",
    "timedelta",
    "versioned_work_identity_hash",
]
