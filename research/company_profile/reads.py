"""Read published common-core profiles, templates, and structured exports.

This is the unique read owner for query/export. It does not enqueue work or
call Stage 5 writers. One completed company can be delivered immediately.
Commodity associations reuse the published assessment schema and keep DCF,
trading, and price-sensitivity consumers unauthorized.
"""

from __future__ import annotations

import contextlib
import csv
import errno
import fcntl
import hashlib
import json
import logging
import os
import re
import sqlite3
import stat
import tempfile
import threading
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from html import escape
from pathlib import Path
from pydantic import TypeAdapter
from research.company_profile.execution import default_processing_identity
from research.company_profile.models import PRODUCTION_AUTHORIZATION, ReportIdentity, SemanticRecord
from research.company_profile.record_models import (
    COMMON_CORE_STORAGE_NAMESPACE,
    COMMON_CORE_WRITER_NAME,
    CompanyProfileRuntimeRecord,
    CompanyProfileRuntimeRecordV3,
    json_compatible,
)
from typing import Any

from .read_index import (
    READ_INDEX_FILENAME,
    READ_INDEX_SCHEMA_VERSION,
    _CompanyProfileReadIndex,
    _EXCHANGE_ALIASES,
    _FISCAL_YEAR_RE,
    _INDEX_LOCK_GUARD,
    _INDEX_THREAD_LOCKS,
    _PARALLEL_PARSE_THRESHOLD,
    _PARALLEL_PARSE_WORKERS,
    _RECORD_FILE_COLUMNS,
    _RECORD_FILE_COLUMN_SET,
    _REVIEWED_STATUSES,
    _SAFE_NAME,
    _UPSERT_SQL,
    _create_index_schema,
    _exchange_from_instrument_id,
    _fiscal_year_from_report_period,
    _index_thread_lock,
    _is_locked_sqlite_error,
    _is_readonly_sqlite_error,
    _normalize_exchange,
    _parse_record_file,
)
from .logical_view import parse_shanghai_date, validate_as_of_date
from .read_plans import (
    COMMODITY_CONSUMER_AUTHORIZATION,
    COMMODITY_EXPOSURE_READ_OWNER,
    COMMODITY_EXPOSURE_SCHEMA_VERSION,
    EXPORT_SCHEMA_VERSION,
    PROFILE_SCHEMA_VERSION,
    _EXPORT_THREAD_GUARD,
    _EXPORT_THREAD_LOCKS,
    _RECORD_ADAPTER,
    _accepted_facts,
    _append_fact,
    _commodity_exposure_view,
    _dimension_view,
    _exclusive_export,
    _export_manifest,
    _export_thread_lock,
    _gaps,
    _is_relative_to,
    _iter_accepted_raw,
    _profile_filename,
    _record_processing_identity,
    _record_sort_key,
    _reject_existing_export,
    _reject_protected_export,
    _resolve_export_directory,
    _write_profile_csv,
    _write_profile_export,
    _write_profile_overview,
    commodity_consumer_authorized,
)
from .read_projections import CompanyProfileReadService

_RUNTIME_ADAPTER = TypeAdapter(
    CompanyProfileRuntimeRecordV3 | CompanyProfileRuntimeRecord
)

__all__ = [
    "Any",
    "COMMODITY_CONSUMER_AUTHORIZATION",
    "COMMODITY_EXPOSURE_READ_OWNER",
    "COMMODITY_EXPOSURE_SCHEMA_VERSION",
    "COMMON_CORE_STORAGE_NAMESPACE",
    "COMMON_CORE_WRITER_NAME",
    "CompanyProfileReadService",
    "CompanyProfileRuntimeRecord",
    "CompanyProfileRuntimeRecordV3",
    "Counter",
    "EXPORT_SCHEMA_VERSION",
    "Iterator",
    "Mapping",
    "PRODUCTION_AUTHORIZATION",
    "PROFILE_SCHEMA_VERSION",
    "Path",
    "READ_INDEX_FILENAME",
    "READ_INDEX_SCHEMA_VERSION",
    "ReportIdentity",
    "SemanticRecord",
    "Sequence",
    "ThreadPoolExecutor",
    "TypeAdapter",
    "_CompanyProfileReadIndex",
    "_EXCHANGE_ALIASES",
    "_EXPORT_THREAD_GUARD",
    "_EXPORT_THREAD_LOCKS",
    "_FISCAL_YEAR_RE",
    "_INDEX_LOCK_GUARD",
    "_INDEX_THREAD_LOCKS",
    "_PARALLEL_PARSE_THRESHOLD",
    "_PARALLEL_PARSE_WORKERS",
    "_RECORD_ADAPTER",
    "_RECORD_FILE_COLUMNS",
    "_RECORD_FILE_COLUMN_SET",
    "_REVIEWED_STATUSES",
    "_RUNTIME_ADAPTER",
    "_SAFE_NAME",
    "_UPSERT_SQL",
    "_accepted_facts",
    "_append_fact",
    "_commodity_exposure_view",
    "_create_index_schema",
    "_dimension_view",
    "_exchange_from_instrument_id",
    "_exclusive_export",
    "_export_manifest",
    "_export_thread_lock",
    "_fiscal_year_from_report_period",
    "_gaps",
    "_index_thread_lock",
    "_is_locked_sqlite_error",
    "_is_readonly_sqlite_error",
    "_is_relative_to",
    "_iter_accepted_raw",
    "_normalize_exchange",
    "_parse_record_file",
    "_profile_filename",
    "_record_processing_identity",
    "_record_sort_key",
    "_reject_existing_export",
    "_reject_protected_export",
    "_resolve_export_directory",
    "_write_profile_csv",
    "_write_profile_export",
    "_write_profile_overview",
    "commodity_consumer_authorized",
    "contextlib",
    "contextmanager",
    "csv",
    "datetime",
    "default_processing_identity",
    "errno",
    "escape",
    "fcntl",
    "hashlib",
    "json",
    "json_compatible",
    "logging",
    "os",
    "parse_shanghai_date",
    "re",
    "sqlite3",
    "stat",
    "tempfile",
    "threading",
    "timezone",
    "validate_as_of_date",
]
