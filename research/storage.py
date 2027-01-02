"""Transition aggregate delegate shell for the four research SQLite databases.

Owns database routing scopes, connection lifecycle, pinned read-connection reuse,
coordinated writer locking, and scoped schema initialization/migration hooks.
Domain persistence methods are thin delegates to narrow repositories under
``research/repositories/`` (see ``COMPAT_STORAGE_DELEGATE_REGISTRY``; scheduled
for caller cleanup in Stage 4B).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sqlite3
import threading
from contextlib import ExitStack, closing, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Generator, List, Optional, Sequence, Tuple

from research.announcements.models import (
    AnnouncementRecord,
    AnnouncementScanResult,
    ProviderCursor,
)
from research.change_watermarks import append_change_record, ensure_change_log_schema
from research.financial_fact_aliases import (
    describe_core_financial_fact_alias,
    get_core_financial_fact_derivation_rules,
)
from research.financial_source_field_mapping import FinancialSourceFieldMapping
from research.migrations.announcement_legacy_cleanup import (
    create_verified_backup_if_needed,
    migrate_reconcile_and_drop,
)
from research.official_shenwan_mapping import OfficialShenwanCodeMapping
from research.providers.base import (
    AnalystForecastSnapshot,
    CompanyProfileSnapshot,
    FinancialFactsSnapshot,
    FinancialIndicatorSnapshot,
    FinancialNumericFactSnapshot,
    FinancialSourceFileManifest,
    FinancialStatementBundle,
    FinancialStatementRawSnapshot,
    FinancialSummarySnapshot,
    IndustryClassificationHistorySnapshot,
    IndustryIndexAnalysisSnapshot,
    IndustrySnapshot,
    IndustrySourceFileSnapshot,
    IndustryTaxonomySnapshot,
    OfficialIndustryClassificationSnapshot,
    OfficialIndustryHistorySnapshot,
    ResearchReportSnapshot,
    RiskSnapshot,
    SentimentEventSnapshot,
    ShareholderSnapshot,
    TechnicalIndicatorLatestSnapshot,
    ValuationHistorySnapshot,
    ValuationInputSnapshot,
)
from research.repositories.financial_read_repository import (
    _FINANCIAL_MAPPING_REGISTRY_CACHE,
    _FINANCIAL_MAPPING_REGISTRY_LOCK,
    _FINANCIAL_MAPPING_REGISTRY_TTL_SECONDS,
    _REGISTRY_WARNING_KEYS,
    _REGISTRY_WARNING_KEYS_CAP,
    FinancialReadRepository,
    FinancialStatementStorageRepository,
)
from research.repositories.financial_tier_repository import FinancialTierRepository
from research.repositories.financial_write_repository import FinancialWriteRepository
from research.repositories.industry_mapping_repository import IndustryMappingRepository
from research.repositories.industry_repository import IndustryRepository
from research.repositories.ingestion_watermark_repository import (
    IngestionWatermarkRepository,
)
from research.repositories.interests_repository import InterestsRepository
from research.repositories.research_core_repository import ResearchCoreRepository
from research.repositories.schemas import (
    DOMAIN_SCHEMA_OWNERS,
    ORDERED_RESEARCH_DOMAINS,
    create_shared_tables_for_scope,
    migrate_scoped_schema,
)
from research.repositories.schemas.common import (
    ensure_column,
    parse_db_scope_domains,
    rename_column_if_needed,
    sqlite_object_type,
)
from research.repositories.shareholder_repository import ShareholderRepository
from research.repositories.valuation_payload_codec import (
    VALUATION_HISTORY_DETAILS_COMPACT_VERSION,
    VALUATION_HISTORY_INPUT_DETAIL_KEY_MAP,
    VALUATION_HISTORY_METRIC_DETAIL_KEY_MAP,
)
from research.repositories.valuation_repository import ValuationRepository
from research.storage_schema_meta import (
    compute_research_primary_db_scope,
    execute_ddl_for_scope,
    initialize_research_database,
    scope_includes_domain,
)
from utils import db_logger
from utils.config_manager import ResearchConfig, config_manager
from utils.date_utils import get_shanghai_time

logger = logging.getLogger(__name__)

_SQLITE_MUTATING_PREFIXES = (
    "ALTER",
    "CREATE",
    "DELETE",
    "DROP",
    "INSERT",
    "REINDEX",
    "REPLACE",
    "UPDATE",
    "VACUUM",
)


def _sqlite_statement_requires_writer(sql: Any) -> bool:
    statement = str(sql or "").lstrip()
    if not statement:
        return False
    upper = statement.upper()
    if upper.startswith("BEGIN IMMEDIATE") or upper.startswith("BEGIN EXCLUSIVE"):
        return True
    return upper.startswith(_SQLITE_MUTATING_PREFIXES)


class _CoordinatedSQLiteCursor:
    """Delegate a cursor while preserving lazy write-gate acquisition."""

    def __init__(
        self, connection: "_CoordinatedSQLiteConnection", cursor: sqlite3.Cursor
    ):
        self._connection = connection
        self._cursor = cursor

    def execute(self, sql: Any, parameters: Any = ()) -> "_CoordinatedSQLiteCursor":
        self._connection._ensure_writer(sql)
        self._cursor.execute(sql, parameters)
        return self

    def executemany(self, sql: Any, parameters: Any) -> "_CoordinatedSQLiteCursor":
        self._connection._ensure_writer(sql)
        self._cursor.executemany(sql, parameters)
        return self

    def executescript(self, sql_script: str) -> "_CoordinatedSQLiteCursor":
        self._connection._ensure_writer("CREATE" if sql_script.strip() else "")
        self._cursor.executescript(sql_script)
        return self

    def __iter__(self):
        return iter(self._cursor)

    def __enter__(self) -> "_CoordinatedSQLiteCursor":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self._cursor.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cursor, name)


class _CoordinatedSQLiteConnection:
    """Acquire one shared writer gate only for the transaction's write phase."""

    def __init__(self, connection: sqlite3.Connection, coordinator: Any):
        self._connection = connection
        self._coordinator = coordinator
        self._writer_scope: Any = None

    def _ensure_writer(self, sql: Any) -> None:
        if self._writer_scope is not None or not _sqlite_statement_requires_writer(sql):
            return
        scope = self._coordinator.write_scope()
        scope.__enter__()
        self._writer_scope = scope

    def _release_writer(self, exc_info: Any = (None, None, None)) -> None:
        scope = self._writer_scope
        self._writer_scope = None
        if scope is not None:
            scope.__exit__(*exc_info)

    def execute(self, sql: Any, parameters: Any = ()) -> _CoordinatedSQLiteCursor:
        self._ensure_writer(sql)
        return _CoordinatedSQLiteCursor(self, self._connection.execute(sql, parameters))

    def executemany(self, sql: Any, parameters: Any) -> _CoordinatedSQLiteCursor:
        self._ensure_writer(sql)
        return _CoordinatedSQLiteCursor(
            self, self._connection.executemany(sql, parameters)
        )

    def executescript(self, sql_script: str) -> _CoordinatedSQLiteCursor:
        self._ensure_writer("CREATE" if sql_script.strip() else "")
        return _CoordinatedSQLiteCursor(
            self, self._connection.executescript(sql_script)
        )

    def cursor(self, *args: Any, **kwargs: Any) -> _CoordinatedSQLiteCursor:
        return _CoordinatedSQLiteCursor(self, self._connection.cursor(*args, **kwargs))

    def commit(self) -> None:
        try:
            self._connection.commit()
        except Exception:
            try:
                self._connection.rollback()
            finally:
                self._release_writer()
            raise
        else:
            self._release_writer()

    def rollback(self) -> None:
        try:
            self._connection.rollback()
        finally:
            self._release_writer()

    def close(self) -> None:
        try:
            self._connection.close()
        finally:
            self._release_writer()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)


@dataclass(frozen=True)
class IngestionRunRecord:
    """Simple value object for ingestion run status."""

    run_id: int
    status: str


_FinancialProfileInputs = Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]


@dataclass
class _ReadConnectionScope:
    storage: ResearchStorageManager
    worker: Tuple[int, Optional[asyncio.Task]]
    cleanup: ExitStack
    connections: Dict[str, sqlite3.Connection] = field(default_factory=dict)
    profile_inputs: Dict[str, Tuple[int, Dict[str, _FinancialProfileInputs]]] = field(
        default_factory=dict
    )


_READ_CONNECTION_SCOPE: ContextVar[Optional[_ReadConnectionScope]] = ContextVar(
    "financial_read_connection_scope",
    default=None,
)
_PINNED_READ_CONNECTION: ContextVar[Optional[Tuple[_ReadConnectionScope, str]]] = (
    ContextVar(
        "pinned_financial_read_connection",
        default=None,
    )
)


def _read_worker() -> Tuple[int, Optional[asyncio.Task]]:
    # Context variables propagate to asyncio child tasks and to_thread; the
    # owner check prevents those workers from inheriting a usable connection.
    try:
        task = asyncio.current_task()
    except RuntimeError:
        task = None
    return threading.get_ident(), task


_REPO_FACTORIES: Dict[str, Callable[[Any], Any]] = {
    "financial_write_repo": FinancialWriteRepository,
    "financial_read_repo": FinancialReadRepository,
    "financial_tier_repo": FinancialTierRepository,
    "valuation_repo": ValuationRepository,
    "interests_repo": InterestsRepository,
    "industry_mapping_repo": IndustryMappingRepository,
    "industry_repo": lambda storage: IndustryRepository(
        storage, mapping=_resolve_repo(storage, "industry_mapping_repo")
    ),
    "shareholder_repo": ShareholderRepository,
    "ingestion_watermark_repo": IngestionWatermarkRepository,
    "research_core_repo": ResearchCoreRepository,
}


def _resolve_repo(storage: Any, attr: str) -> Any:
    """Return memoized repository on a manager, or build one for unbound-method stubs."""
    repo = getattr(storage, attr, None)
    if repo is not None:
        return repo
    return _REPO_FACTORIES[attr](storage)


class ResearchStorageManager:
    """Manage the isolated research SQLite databases via narrow repository delegates."""

    def __init__(self, research_config: Optional[ResearchConfig] = None):
        self.research_config = research_config or config_manager.get_research_config()
        db_settings = config_manager.get_settings().database
        default_research = db_settings.research_db_path
        default_financials = db_settings.financials_db_path
        default_valuation = db_settings.valuation_db_path
        default_interests = db_settings.interests_db_path
        self.db_path = self.research_config.storage.db_path
        self.financials_db_path = self.research_config.storage.financials_db_path
        self.valuation_db_path = self.research_config.storage.valuation_db_path
        if (
            os.path.normpath(self.financials_db_path) == os.path.normpath(default_financials)
            and os.path.normpath(self.db_path) != os.path.normpath(default_research)
        ):
            self.financials_db_path = os.path.join(
                os.path.dirname(self.db_path),
                os.path.basename(default_financials),
            )
            self.research_config.storage.financials_db_path = self.financials_db_path
        if (
            os.path.normpath(self.valuation_db_path) == os.path.normpath(default_valuation)
            and os.path.normpath(self.db_path) != os.path.normpath(default_research)
        ):
            self.valuation_db_path = os.path.join(
                os.path.dirname(self.db_path),
                os.path.basename(default_valuation),
            )
            self.research_config.storage.valuation_db_path = self.valuation_db_path
        self.interests_db_path = getattr(
            self.research_config.storage, "interests_db_path", default_interests
        )
        if (
            os.path.normpath(self.interests_db_path) == os.path.normpath(default_interests)
            and os.path.normpath(self.db_path) != os.path.normpath(default_research)
        ):
            self.interests_db_path = os.path.join(
                os.path.dirname(self.db_path),
                os.path.basename(default_interests),
            )
            if hasattr(self.research_config.storage, "interests_db_path"):
                self.research_config.storage.interests_db_path = self.interests_db_path
        self.quotes_db_path = self.research_config.storage.quotes_db_path
        self.quotes_db_alias = self.research_config.storage.quotes_db_alias
        self._db_route_state = threading.local()
        self._active_db_path: Optional[str] = None
        self._financial_ingestion_run_ids: set[int] = set()
        self._valuation_ingestion_run_ids: set[int] = set()
        self.change_watermark_config = self.research_config.modules.get(
            "change_watermark", {}
        )
        # Narrow readiness row fetch (accelerate-financial-readiness-queries);
        # enabled only after the frozen-sample dual-run equivalence gate.
        self.financial_readiness_narrow_rows = bool(
            db_settings.financial_readiness_narrow_rows
        )
        self._repo_cache: Dict[str, Any] = {}
        self.financial_statements = FinancialStatementStorageRepository(self)

    def _get_repo(self, name: str, factory: Callable[[], Any]) -> Any:
        cache = self.__dict__.get("_repo_cache")
        if cache is None:
            cache = {}
            self.__dict__["_repo_cache"] = cache
        repo = cache.get(name)
        if repo is None:
            repo = factory()
            cache[name] = repo
        return repo

    @property
    def financial_write_repo(self) -> FinancialWriteRepository:
        return self._get_repo("financial_write_repo", lambda: FinancialWriteRepository(self))

    @property
    def financial_read_repo(self) -> FinancialReadRepository:
        return self._get_repo("financial_read_repo", lambda: FinancialReadRepository(self))

    @property
    def financial_tier_repo(self) -> FinancialTierRepository:
        return self._get_repo("financial_tier_repo", lambda: FinancialTierRepository(self))

    @property
    def valuation_repo(self) -> ValuationRepository:
        return self._get_repo("valuation_repo", lambda: ValuationRepository(self))

    @property
    def interests_repo(self) -> InterestsRepository:
        return self._get_repo("interests_repo", lambda: InterestsRepository(self))

    @property
    def industry_mapping_repo(self) -> IndustryMappingRepository:
        return self._get_repo("industry_mapping_repo", lambda: IndustryMappingRepository(self))

    @property
    def industry_repo(self) -> IndustryRepository:
        return self._get_repo(
            "industry_repo",
            lambda: IndustryRepository(self, mapping=self.industry_mapping_repo),
        )

    @property
    def shareholder_repo(self) -> ShareholderRepository:
        return self._get_repo("shareholder_repo", lambda: ShareholderRepository(self))

    @property
    def ingestion_watermark_repo(self) -> IngestionWatermarkRepository:
        return self._get_repo(
            "ingestion_watermark_repo", lambda: IngestionWatermarkRepository(self)
        )

    @property
    def research_core_repo(self) -> ResearchCoreRepository:
        return self._get_repo("research_core_repo", lambda: ResearchCoreRepository(self))

    @property
    def _active_db_path(self) -> Optional[str]:
        """Return the active database route for the current worker thread."""
        state = self.__dict__.get("_db_route_state")
        return getattr(state, "active_db_path", None) if state is not None else None

    @_active_db_path.setter
    def _active_db_path(self, value: Optional[str]) -> None:
        # API storage calls run through asyncio.to_thread, so route state must
        # not leak between concurrent workers sharing this manager instance.
        state = self.__dict__.get("_db_route_state")
        if state is None:
            state = threading.local()
            self.__dict__["_db_route_state"] = state
        state.active_db_path = value

    def initialize(self, *, read_only: bool = False) -> None:
        """Ensure database file, pragmas, and scoped base tables exist."""
        primary_scope = compute_research_primary_db_scope(
            separate_financial=self._uses_separate_financial_database(),
            separate_valuation=self._uses_separate_valuation_database(),
            separate_interests=self._uses_separate_interests_database(),
        )
        post_init = (
            self._attach_quotes_db if self.research_config.storage.attach_quotes_db else None
        )
        cleanup_result = initialize_research_database(
            self,
            self.db_path,
            primary_scope,
            read_only=read_only,
            backup_fn=create_verified_backup_if_needed,
            reconcile_fn=migrate_reconcile_and_drop,
            change_log_fn=ensure_change_log_schema,
            now_fn=lambda: get_shanghai_time().isoformat(),
            post_init_fn=post_init,
        )
        if cleanup_result is not None:
            db_logger.info(
                "[ResearchStorage] Legacy announcement cleanup completed: db=%s state_rows=%s audit_rows=%s backup=%s",
                self.db_path,
                cleanup_result["legacy_state_rows"],
                cleanup_result["legacy_audit_rows"],
                cleanup_result["backup"]["path"],
            )
        db_logger.info(f"[ResearchStorage] Initialized research database at {self.db_path}")
        for enabled, path, scope, scope_ctx, label in (
            (
                self._uses_separate_financial_database(),
                self.financials_db_path,
                "financials",
                self.financial_database_scope,
                "financial",
            ),
            (
                self._uses_separate_valuation_database(),
                self.valuation_db_path,
                "valuation",
                self.valuation_database_scope,
                "valuation",
            ),
            (
                self._uses_separate_interests_database(),
                self.interests_db_path,
                "interests",
                self.interests_database_scope,
                "interests",
            ),
        ):
            if not enabled:
                continue
            with scope_ctx():
                initialize_research_database(
                    self,
                    path,
                    scope,
                    read_only=read_only,
                    backup_fn=create_verified_backup_if_needed,
                    reconcile_fn=migrate_reconcile_and_drop,
                    change_log_fn=ensure_change_log_schema,
                    now_fn=lambda: get_shanghai_time().isoformat(),
                )
            db_logger.info("[ResearchStorage] Initialized %s database at %s", label, path)

    @contextmanager
    def reusable_read_connections(self) -> Generator[None, None, None]:
        """Own idle readers for a loop; only explicit pins can borrow them."""
        worker = _read_worker()
        current = _READ_CONNECTION_SCOPE.get()
        if current is not None and current.storage is self and current.worker == worker:
            yield
            return
        with ExitStack() as cleanup:
            scope = _ReadConnectionScope(self, worker, cleanup)
            token = _READ_CONNECTION_SCOPE.set(scope)
            try:
                yield
            finally:
                _READ_CONNECTION_SCOPE.reset(token)

    @contextmanager
    def pinned_financial_read_connection(self) -> Generator[None, None, None]:
        """Pin reads to this route; same-path nested calls borrow the reader."""
        with self.reusable_read_connections():
            scope = _READ_CONNECTION_SCOPE.get()
            path = os.path.abspath(self.active_storage_db_path())
            token = _PINNED_READ_CONNECTION.set((scope, path))
            try:
                yield
            finally:
                _PINNED_READ_CONNECTION.reset(token)

    def _pinned_read_scope(self) -> Optional[Tuple[_ReadConnectionScope, str]]:
        pin = _PINNED_READ_CONNECTION.get()
        if pin is not None and pin[0].storage is self and pin[0].worker == _read_worker():
            if pin[1] == os.path.abspath(self.active_storage_db_path()):
                return pin
        return None

    def _apply_read_pragmas(self, conn: sqlite3.Connection) -> None:
        # Scoped connections are opened in mode=ro and configured once.
        if self._pinned_read_scope() is None:
            self._apply_pragmas(conn)

    @contextmanager
    def get_connection(self) -> Generator[sqlite3.Connection, None, None]:
        """Yield a sqlite3 connection for the active storage route."""
        pin = self._pinned_read_scope()
        if pin is not None:
            scope, path = pin
            conn = scope.connections.get(path)
            if conn is None:
                conn = scope.cleanup.enter_context(
                    closing(
                        sqlite3.connect(
                            Path(path).as_uri() + "?mode=ro",
                            uri=True,
                            isolation_level=None,
                        )
                    )
                )
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA query_only=ON").close()
                scope.connections[path] = conn
            yield conn
            return
        raw_conn = sqlite3.connect(self._active_db_path or self.db_path)
        raw_conn.row_factory = sqlite3.Row
        coordinator = getattr(self._db_route_state, "write_coordinator", None)
        conn = (
            _CoordinatedSQLiteConnection(raw_conn, coordinator)
            if coordinator is not None
            else raw_conn
        )
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def coordinated_writes(self, coordinator: Any) -> Generator[None, None, None]:
        """Route writes in the current worker through a shared transaction gate."""
        previous = getattr(self._db_route_state, "write_coordinator", None)
        self._db_route_state.write_coordinator = coordinator
        try:
            yield
        finally:
            self._db_route_state.write_coordinator = previous

    @contextmanager
    def financial_database_scope(self) -> Generator[None, None, None]:
        """Route storage operations inside this block to the financial database."""
        previous_db_path = self._active_db_path
        self._active_db_path = self.financials_db_path or self.db_path
        try:
            yield
        finally:
            self._active_db_path = previous_db_path

    @contextmanager
    def valuation_database_scope(self) -> Generator[None, None, None]:
        """Route storage operations inside this block to the valuation database."""
        previous_db_path = self._active_db_path
        self._active_db_path = self.valuation_db_path or self.db_path
        try:
            yield
        finally:
            self._active_db_path = previous_db_path

    @contextmanager
    def interests_database_scope(self) -> Generator[None, None, None]:
        """Route storage operations inside this block to the interests (rates) database."""
        previous_db_path = self._active_db_path
        self._active_db_path = self.interests_db_path or self.db_path
        try:
            yield
        finally:
            self._active_db_path = previous_db_path

    def active_storage_db_path(self) -> str:
        """Return the SQLite path currently used by storage operations."""
        return self._active_db_path or self.db_path

    def _uses_separate_financial_database(self) -> bool:
        return bool(self.financials_db_path) and (
            os.path.abspath(self.financials_db_path) != os.path.abspath(self.db_path)
        )

    def _uses_separate_valuation_database(self) -> bool:
        return bool(self.valuation_db_path) and (
            os.path.abspath(self.valuation_db_path) != os.path.abspath(self.db_path)
        )

    def _uses_separate_interests_database(self) -> bool:
        return bool(self.interests_db_path) and (
            os.path.abspath(self.interests_db_path) != os.path.abspath(self.db_path)
        )

    @classmethod
    def _drop_financial_tables_from_research_database(cls, conn: sqlite3.Connection) -> None:
        """Remove financial-domain physical tables from the non-financial research DB."""
        for table_name in cls._financial_table_names():
            conn.execute(f"DROP TABLE IF EXISTS {table_name}")

    @classmethod
    def _drop_valuation_tables_from_research_database(cls, conn: sqlite3.Connection) -> None:
        """Remove valuation-domain physical tables from the non-valuation research DB."""
        for table_name in cls._valuation_table_names():
            conn.execute(f"DROP TABLE IF EXISTS {table_name}")

    @classmethod
    def _drop_interests_tables_from_research_database(cls, conn: sqlite3.Connection) -> None:
        """Remove interests(rates)-domain physical tables from the non-interests research DB."""
        for table_name in cls._interests_table_names():
            conn.execute(f"DROP TABLE IF EXISTS {table_name}")

    @staticmethod
    def _interests_table_names() -> tuple[str, ...]:
        return (
            "risk_free_rate_series",
            "risk_free_rate_observations",
        )

    @staticmethod
    def _financial_table_names() -> tuple[str, ...]:
        return (
            "financial_core_facts_history",
            "financial_core_facts_hot",
            "financial_disclosure_event_state",
            "financial_facts",
            "financial_indicator_snapshots",
            "financial_indicator_snapshots_history",
            "financial_indicator_snapshots_hot",
            "financial_numeric_facts",
            "financial_numeric_facts_history",
            "financial_numeric_facts_hot",
            "financial_source_fact_comparison_results",
            "financial_source_field_mappings",
            "financial_source_files",
            "financial_source_mapping_audits",
            "financial_statements_raw",
            "financial_summaries",
        )

    @staticmethod
    def _valuation_table_names() -> tuple[str, ...]:
        return (
            "valuation_history",
            "valuation_inputs",
        )

    @staticmethod
    def _apply_pragmas(conn: sqlite3.Connection) -> None:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")

    @staticmethod
    def _deserialize_json(value: Optional[str]) -> Optional[Dict[str, Any]]:
        if not value:
            return None
        data = json.loads(value)
        if isinstance(data, dict):
            return ResearchStorageManager.expand_valuation_history_details_payload(data)
        return data

    @staticmethod
    def _json_text(value: Dict[str, Any]) -> str:
        return json.dumps(value or {}, ensure_ascii=False, sort_keys=True)

    @staticmethod
    def _semantic_hash(value: Dict[str, Any]) -> str:
        raw = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def _attach_quotes_db(self, conn: sqlite3.Connection) -> None:
        if not os.path.exists(self.quotes_db_path):
            db_logger.warning(
                "[ResearchStorage] Quotes database not found for attach: "
                f"{self.quotes_db_path}"
            )
            return
        conn.execute(
            f"ATTACH DATABASE ? AS {self.quotes_db_alias}",
            (self.quotes_db_path,),
        )

    @staticmethod
    def _sqlite_object_type(conn: sqlite3.Connection, object_name: str) -> Optional[str]:
        return sqlite_object_type(conn, object_name)

    @staticmethod
    def _ensure_column(
        conn: sqlite3.Connection,
        table_name: str,
        column_name: str,
        column_sql: str,
    ) -> None:
        ensure_column(conn, table_name, column_name, column_sql)

    @staticmethod
    def _rename_column_if_needed(
        conn: sqlite3.Connection,
        table_name: str,
        old_column_name: str,
        new_column_name: str,
    ) -> None:
        rename_column_if_needed(conn, table_name, old_column_name, new_column_name)

    @classmethod
    def _migrate_tables(cls, conn: sqlite3.Connection, db_scope: str = "all") -> None:
        """Delegate additive migrations to the scoped schema owners."""
        migrate_scoped_schema(conn, db_scope=db_scope)

    @staticmethod
    def _create_tables(conn: sqlite3.Connection, db_scope: str = "all") -> None:
        """Delegate scoped DDL creation to the scoped schema owners (schema_meta is recorded by initialize)."""
        domains = parse_db_scope_domains(db_scope)
        create_shared_tables_for_scope(conn, db_scope)
        for domain in ORDERED_RESEARCH_DOMAINS:
            if domain in domains:
                DOMAIN_SCHEMA_OWNERS[domain].create(conn)

    # --- Thin compatibility delegates to narrow repositories (Stage 4B cleanup) ---

    def start_ingestion_run(self, *, domain: str, job_name: str, market: Optional[str]=None, source: Optional[str]=None, mode: Optional[str]=None, metadata: Optional[Dict[str, Any]]=None) -> int:
        return _resolve_repo(self, "ingestion_watermark_repo").start_ingestion_run(domain=domain, job_name=job_name, market=market, source=source, mode=mode, metadata=metadata)

    def finish_ingestion_run(self, run_id: int, *, status: str, rows_written: int=0, error_message: Optional[str]=None, metadata: Optional[Dict[str, Any]]=None) -> IngestionRunRecord:
        return _resolve_repo(self, "ingestion_watermark_repo").finish_ingestion_run(run_id, status=status, rows_written=rows_written, error_message=error_message, metadata=metadata)

    def finalize_stale_ingestion_runs(self, *, domain: str, job_names: Sequence[str], stale_before: str) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "ingestion_watermark_repo").finalize_stale_ingestion_runs(domain=domain, job_names=job_names, stale_before=stale_before)

    def get_latest_successful_ingestion_run(self, *, domain: str, job_name: str, market: Optional[str]=None) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "ingestion_watermark_repo").get_latest_successful_ingestion_run(domain=domain, job_name=job_name, market=market)

    def store_raw_payload(self, *, domain: str, instrument_id: Optional[str], source: str, source_mode: str, payload: Dict[str, Any], payload_hash: str, ingestion_run_id: Optional[int]=None) -> int:
        return _resolve_repo(self, "ingestion_watermark_repo").store_raw_payload(domain=domain, instrument_id=instrument_id, source=source, source_mode=source_mode, payload=payload, payload_hash=payload_hash, ingestion_run_id=ingestion_run_id)

    @staticmethod
    def _is_financial_domain(domain: Optional[str]) -> bool:
        return IngestionWatermarkRepository._is_financial_domain(domain)

    @staticmethod
    def _is_valuation_domain(domain: Optional[str]) -> bool:
        return IngestionWatermarkRepository._is_valuation_domain(domain)

    def upsert_company_profile(self, snapshot: CompanyProfileSnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "research_core_repo").upsert_company_profile(snapshot, ingestion_run_id=ingestion_run_id)

    def upsert_financial_summary(self, snapshot: FinancialSummarySnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_summary(snapshot, ingestion_run_id=ingestion_run_id)

    def upsert_shareholder_snapshot(self, snapshot: ShareholderSnapshot, *, ingestion_run_id: Optional[int]=None, return_stats: bool=False) -> Optional[Dict[str, int]]:
        return _resolve_repo(self, "shareholder_repo").upsert_shareholder_snapshot(snapshot, ingestion_run_id=ingestion_run_id, return_stats=return_stats)

    def upsert_shareholder_control_changes(self, records: List[Dict[str, Any]], *, ingestion_run_id: Optional[int]=None) -> int:
        return _resolve_repo(self, "shareholder_repo").upsert_shareholder_control_changes(records, ingestion_run_id=ingestion_run_id)

    def list_shareholder_control_changes(self, instrument_id: str) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "shareholder_repo").list_shareholder_control_changes(instrument_id)

    def get_shareholder_profile_projection(self, instrument_id: str, *, knowledge_cutoff: str) -> Dict[str, Any]:
        return _resolve_repo(self, "shareholder_repo").get_shareholder_profile_projection(instrument_id, knowledge_cutoff=knowledge_cutoff)

    def merge_shareholder_ownership_clues(self, instrument_id: str, clues: Dict[str, Any], *, ingestion_run_id: Optional[int]=None, source_key: str='cninfo:direct') -> bool:
        return _resolve_repo(self, "shareholder_repo").merge_shareholder_ownership_clues(instrument_id, clues, ingestion_run_id=ingestion_run_id, source_key=source_key)

    def upsert_financial_statement_bundle(self, bundle: FinancialStatementBundle, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_statement_bundle(bundle, ingestion_run_id=ingestion_run_id)

    def upsert_financial_statement_raw(self, snapshot: FinancialStatementRawSnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_statement_raw(snapshot, ingestion_run_id=ingestion_run_id)

    def upsert_financial_source_file_manifest(self, manifest: FinancialSourceFileManifest, *, ingestion_run_id: Optional[int]=None) -> str:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_source_file_manifest(manifest, ingestion_run_id=ingestion_run_id)

    def upsert_financial_source_field_mappings(self, mappings: List[FinancialSourceFieldMapping], *, ingestion_run_id: Optional[int]=None) -> int:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_source_field_mappings(mappings, ingestion_run_id=ingestion_run_id)

    def get_financial_source_field_mappings(self, *, profile: Optional[str]=None, approved_for_core: Optional[bool]=None, mapping_version: Optional[str]=None) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_source_field_mappings(profile=profile, approved_for_core=approved_for_core, mapping_version=mapping_version)

    def _read_financial_source_field_mappings(self, *, profile: Optional[str]=None, approved_for_core: Optional[bool]=None, mapping_version: Optional[str]=None) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo")._read_financial_source_field_mappings(profile=profile, approved_for_core=approved_for_core, mapping_version=mapping_version)

    def upsert_financial_mapping_audit_result(self, audit_result: Dict[str, Any], *, ingestion_run_id: Optional[int]=None) -> str:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_mapping_audit_result(audit_result, ingestion_run_id=ingestion_run_id)

    def get_financial_mapping_audit_results(self, *, profile: Optional[str]=None, mapping_version: Optional[str]=None, limit: int=20) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_mapping_audit_results(profile=profile, mapping_version=mapping_version, limit=limit)

    def _row_to_financial_source_field_mapping(self, row: sqlite3.Row) -> Dict[str, Any]:
        return _resolve_repo(self, "financial_read_repo")._row_to_financial_source_field_mapping(row)

    def _row_to_financial_mapping_audit(self, row: sqlite3.Row) -> Dict[str, Any]:
        return _resolve_repo(self, "financial_read_repo")._row_to_financial_mapping_audit(row)

    @staticmethod
    def _numeric_fact_has_local_core_lineage(row: Dict[str, Any], *, profile: Optional[str], mapping_version: Optional[str]) -> bool:
        return FinancialReadRepository._numeric_fact_has_local_core_lineage(row, profile=profile, mapping_version=mapping_version)

    def get_financial_source_file_manifests(self, *, instrument_id: Optional[str]=None, exchange: Optional[str]=None, report_period: Optional[str]=None, source: Optional[str]=None, report_types: Optional[Sequence[str]]=None, filing_id: Optional[str]=None, schema_version: Optional[str]=None, statuses: Optional[Sequence[str]]=None, published_before: Optional[str]=None) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_source_file_manifests(instrument_id=instrument_id, exchange=exchange, report_period=report_period, source=source, report_types=report_types, filing_id=filing_id, schema_version=schema_version, statuses=statuses, published_before=published_before)

    def upsert_financial_numeric_facts(self, facts: List[FinancialNumericFactSnapshot], *, ingestion_run_id: Optional[int]=None, tier: str='hot') -> int:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_numeric_facts(facts, ingestion_run_id=ingestion_run_id, tier=tier)

    def replace_financial_numeric_facts_for_source_file(self, source_file_id: str, facts: List[FinancialNumericFactSnapshot], *, ingestion_run_id: Optional[int]=None, tier: str='hot', parser_version: Optional[str]=None, statement_family: Optional[str]=None) -> Dict[str, int]:
        return _resolve_repo(self, "financial_write_repo").replace_financial_numeric_facts_for_source_file(source_file_id, facts, ingestion_run_id=ingestion_run_id, tier=tier, parser_version=parser_version, statement_family=statement_family)

    def get_financial_numeric_facts(self, instrument_id: str, *, include_history: bool=False, report_period: Optional[str]=None, fact_name: Optional[str]=None, canonical_fact_name: Optional[str]=None, limit: Optional[int]=None) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_numeric_facts(instrument_id, include_history=include_history, report_period=report_period, fact_name=fact_name, canonical_fact_name=canonical_fact_name, limit=limit)

    def _query_financial_numeric_facts(self, instrument_id: str, *, include_history: bool, report_period: Optional[str], fact_name: Optional[str]=None, canonical_fact_name: Optional[str]=None, canonical_facts: Sequence[str]=(), limit: Optional[int]=None) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo")._query_financial_numeric_facts(instrument_id, include_history=include_history, report_period=report_period, fact_name=fact_name, canonical_fact_name=canonical_fact_name, canonical_facts=canonical_facts, limit=limit)

    def _has_financial_numeric_fact_source(self, instrument_id: str, *, report_period: str, checked_canonical_facts: Sequence[str], is_official: Callable[[Dict[str, Any]], bool]) -> bool:
        return _resolve_repo(self, "financial_read_repo")._has_financial_numeric_fact_source(instrument_id, report_period=report_period, checked_canonical_facts=checked_canonical_facts, is_official=is_official)

    def get_financial_core_fact_readiness_rows(self, instrument_id: str, *, report_period: Optional[str]=None, canonical_facts: Sequence[str], include_history: bool=True) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_core_fact_readiness_rows(instrument_id, report_period=report_period, canonical_facts=canonical_facts, include_history=include_history)

    def get_financial_local_core_facts(self, instrument_id: str, *, report_period: Optional[str]=None, requested_canonical_facts: Optional[List[str]]=None, profile: Optional[str]=None, mapping_version: Optional[str]=None, include_history: bool=False) -> Dict[str, Any]:
        return _resolve_repo(self, "financial_read_repo").get_financial_local_core_facts(instrument_id, report_period=report_period, requested_canonical_facts=requested_canonical_facts, profile=profile, mapping_version=mapping_version, include_history=include_history)

    @staticmethod
    def _warn_balance_identity_mismatch(snapshot: FinancialFactsSnapshot) -> None:
        return FinancialWriteRepository._warn_balance_identity_mismatch(snapshot)

    def upsert_financial_facts(self, snapshot: FinancialFactsSnapshot, *, ingestion_run_id: Optional[int]=None, return_stats: bool=False) -> Optional[Dict[str, int]]:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_facts(snapshot, ingestion_run_id=ingestion_run_id, return_stats=return_stats)

    def upsert_financial_indicator_snapshot(self, snapshot: FinancialIndicatorSnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "financial_write_repo").upsert_financial_indicator_snapshot(snapshot, ingestion_run_id=ingestion_run_id)

    def upsert_valuation_history(self, snapshot: ValuationHistorySnapshot, *, ingestion_run_id: Optional[int]=None, return_stats: bool=False) -> Optional[Dict[str, int]]:
        return _resolve_repo(self, "valuation_repo").upsert_valuation_history(snapshot, ingestion_run_id=ingestion_run_id, return_stats=return_stats)

    def upsert_valuation_history_many(self, snapshots: list[ValuationHistorySnapshot], *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "valuation_repo").upsert_valuation_history_many(snapshots, ingestion_run_id=ingestion_run_id)

    def get_existing_valuation_history_dates(self, instrument_id: str, *, start_date: Optional[str], end_date: Optional[str], calc_method: str, calc_version: str, parameter_hash: str, parameter_hashes: Optional[List[str]]=None) -> set[str]:
        return _resolve_repo(self, "valuation_repo").get_existing_valuation_history_dates(instrument_id, start_date=start_date, end_date=end_date, calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    def upsert_valuation_input(self, snapshot: ValuationInputSnapshot, *, ingestion_run_id: Optional[int]=None, return_stats: bool=False) -> Optional[Dict[str, int]]:
        return _resolve_repo(self, "valuation_repo").upsert_valuation_input(snapshot, ingestion_run_id=ingestion_run_id, return_stats=return_stats)

    def upsert_analyst_forecast(self, snapshot: AnalystForecastSnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "research_core_repo").upsert_analyst_forecast(snapshot, ingestion_run_id=ingestion_run_id)

    def upsert_research_report(self, snapshot: ResearchReportSnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "research_core_repo").upsert_research_report(snapshot, ingestion_run_id=ingestion_run_id)

    def upsert_sentiment_event(self, snapshot: SentimentEventSnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "research_core_repo").upsert_sentiment_event(snapshot, ingestion_run_id=ingestion_run_id)

    def upsert_risk_snapshot(self, snapshot: RiskSnapshot, *, ingestion_run_id: Optional[int]=None, return_stats: bool=False) -> Optional[Dict[str, int]]:
        return _resolve_repo(self, "research_core_repo").upsert_risk_snapshot(snapshot, ingestion_run_id=ingestion_run_id, return_stats=return_stats)

    def upsert_technical_indicator_latest(self, snapshot: TechnicalIndicatorLatestSnapshot, *, ingestion_run_id: Optional[int]=None, return_stats: bool=False) -> Optional[Dict[str, int]]:
        return _resolve_repo(self, "research_core_repo").upsert_technical_indicator_latest(snapshot, ingestion_run_id=ingestion_run_id, return_stats=return_stats)

    def upsert_industry_membership(self, snapshot: IndustrySnapshot, *, ingestion_run_id: Optional[int]=None, return_stats: bool=False) -> Optional[Dict[str, int]]:
        return _resolve_repo(self, "industry_repo").upsert_industry_membership(snapshot, ingestion_run_id=ingestion_run_id, return_stats=return_stats)

    def upsert_industry_index_analysis(self, snapshot: IndustryIndexAnalysisSnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "industry_mapping_repo").upsert_industry_index_analysis(snapshot, ingestion_run_id=ingestion_run_id)

    def summarize_industry_index_analysis_daily(self, *, taxonomy_system: str, taxonomy_version: str) -> Dict[str, Any]:
        return _resolve_repo(self, "industry_mapping_repo").summarize_industry_index_analysis_daily(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version)

    def get_latest_industry_index_analysis(self, *, taxonomy_system: str, taxonomy_version: str, sw_index_code: str, include_payload: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").get_latest_industry_index_analysis(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, sw_index_code=sw_index_code, include_payload=include_payload)

    def list_industry_index_analysis_daily(self, *, taxonomy_system: str, taxonomy_version: str, sw_index_code: Optional[str]=None, index_type: Optional[str]=None, trade_date: Optional[str]=None, start_date: Optional[str]=None, end_date: Optional[str]=None, limit: Optional[int]=100, offset: int=0, include_payload: bool=True) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").list_industry_index_analysis_daily(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, sw_index_code=sw_index_code, index_type=index_type, trade_date=trade_date, start_date=start_date, end_date=end_date, limit=limit, offset=offset, include_payload=include_payload)

    def count_industry_index_analysis_daily(self, *, taxonomy_system: str, taxonomy_version: str, sw_index_code: Optional[str]=None, index_type: Optional[str]=None, trade_date: Optional[str]=None, start_date: Optional[str]=None, end_date: Optional[str]=None) -> int:
        return _resolve_repo(self, "industry_mapping_repo").count_industry_index_analysis_daily(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, sw_index_code=sw_index_code, index_type=index_type, trade_date=trade_date, start_date=start_date, end_date=end_date)

    def _industry_index_analysis_filter_sql(self, *, taxonomy_system: str, taxonomy_version: str, sw_index_code: Optional[str]=None, index_type: Optional[str]=None, trade_date: Optional[str]=None, start_date: Optional[str]=None, end_date: Optional[str]=None) -> tuple[str, list[Any]]:
        return _resolve_repo(self, "industry_mapping_repo")._industry_index_analysis_filter_sql(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, sw_index_code=sw_index_code, index_type=index_type, trade_date=trade_date, start_date=start_date, end_date=end_date)

    def delete_industry_memberships(self, *, taxonomy_system: str, taxonomy_version: str, instrument_ids: List[str], ingestion_run_id: Optional[int]=None) -> int:
        return _resolve_repo(self, "industry_repo").delete_industry_memberships(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, instrument_ids=instrument_ids, ingestion_run_id=ingestion_run_id)

    def upsert_industry_source_file(self, snapshot: IndustrySourceFileSnapshot, *, ingestion_run_id: Optional[int]=None) -> int:
        return _resolve_repo(self, "industry_repo").upsert_industry_source_file(snapshot, ingestion_run_id=ingestion_run_id)

    def get_latest_industry_source_file(self, *, source: str, source_mode: str, artifact_kind: str) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "industry_repo").get_latest_industry_source_file(source=source, source_mode=source_mode, artifact_kind=artifact_kind)

    def get_latest_industry_source_files(self, *, source: str, source_mode: str, artifact_kinds: List[str]) -> Dict[str, Dict[str, Any]]:
        return _resolve_repo(self, "industry_repo").get_latest_industry_source_files(source=source, source_mode=source_mode, artifact_kinds=artifact_kinds)

    def replace_industry_classification_history(self, rows: List[IndustryClassificationHistorySnapshot], *, taxonomy_system: str, taxonomy_version: str, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "industry_repo").replace_industry_classification_history(rows, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, ingestion_run_id=ingestion_run_id)

    def clear_industry_standard_slice(self, *, taxonomy_system: str, taxonomy_version: str, include_source_files: bool=False, preserve_change_tracked: bool=False) -> Dict[str, int]:
        return _resolve_repo(self, "industry_repo").clear_industry_standard_slice(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, include_source_files=include_source_files, preserve_change_tracked=preserve_change_tracked)

    def deactivate_missing_industry_taxonomy(self, *, taxonomy_system: str, taxonomy_version: str, active_industry_codes: List[str], ingestion_run_id: Optional[int]=None) -> int:
        return _resolve_repo(self, "industry_repo").deactivate_missing_industry_taxonomy(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, active_industry_codes=active_industry_codes, ingestion_run_id=ingestion_run_id)

    def delete_industry_memberships_outside_universe(self, *, taxonomy_system: str, taxonomy_version: str, exchanges: List[str], active_instrument_ids: List[str], ingestion_run_id: Optional[int]=None) -> int:
        return _resolve_repo(self, "industry_repo").delete_industry_memberships_outside_universe(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, exchanges=exchanges, active_instrument_ids=active_instrument_ids, ingestion_run_id=ingestion_run_id)

    def summarize_industry_classification_history(self, *, taxonomy_system: str, taxonomy_version: str) -> Dict[str, Any]:
        return _resolve_repo(self, "industry_repo").summarize_industry_classification_history(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version)

    def list_latest_industry_classification_history(self, *, taxonomy_system: str, taxonomy_version: str, exchange: Optional[str]=None, instrument_ids: Optional[List[str]]=None, symbols: Optional[List[str]]=None) -> List[OfficialIndustryHistorySnapshot]:
        return _resolve_repo(self, "industry_repo").list_latest_industry_classification_history(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, exchange=exchange, instrument_ids=instrument_ids, symbols=symbols)

    def upsert_official_industry_classification(self, snapshot: OfficialIndustryClassificationSnapshot, *, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "industry_mapping_repo").upsert_official_industry_classification(snapshot, ingestion_run_id=ingestion_run_id)

    def replace_official_industry_code_mappings(self, mappings: list[OfficialShenwanCodeMapping], *, taxonomy_system: str, taxonomy_version: str, source: str, source_mode: str, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "industry_mapping_repo").replace_official_industry_code_mappings(mappings, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source, source_mode=source_mode, ingestion_run_id=ingestion_run_id)

    def replace_industry_component_sets(self, component_sets: Dict[str, set[str]], *, taxonomy_system: str, taxonomy_version: str, source: str, source_mode: str, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "industry_mapping_repo").replace_industry_component_sets(component_sets, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source, source_mode=source_mode, ingestion_run_id=ingestion_run_id)

    def get_industry_component_sets(self, *, taxonomy_system: str, taxonomy_version: str, max_age_days: Optional[int]=None) -> Dict[str, set[str]]:
        return _resolve_repo(self, "industry_mapping_repo").get_industry_component_sets(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, max_age_days=max_age_days)

    def list_industry_component_set_records(self, *, taxonomy_system: str, taxonomy_version: str, industry_code: Optional[str]=None, max_age_days: Optional[int]=None, limit: Optional[int]=100, offset: int=0, include_symbols: bool=True) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").list_industry_component_set_records(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_code=industry_code, max_age_days=max_age_days, limit=limit, offset=offset, include_symbols=include_symbols)

    def list_industry_component_set_records_from_memberships(self, *, taxonomy_system: str, taxonomy_version: str, industry_code: Optional[str]=None, max_age_days: Optional[int]=None, limit: Optional[int]=100, offset: int=0, include_symbols: bool=True) -> tuple[list[Dict[str, Any]], int]:
        return _resolve_repo(self, "industry_mapping_repo").list_industry_component_set_records_from_memberships(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_code=industry_code, max_age_days=max_age_days, limit=limit, offset=offset, include_symbols=include_symbols)

    def count_industry_component_sets(self, *, taxonomy_system: str, taxonomy_version: str, industry_code: Optional[str]=None, max_age_days: Optional[int]=None) -> int:
        return _resolve_repo(self, "industry_mapping_repo").count_industry_component_sets(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_code=industry_code, max_age_days=max_age_days)

    def _industry_component_set_filter_sql(self, *, taxonomy_system: str, taxonomy_version: str, industry_code: Optional[str]=None, max_age_days: Optional[int]=None) -> tuple[str, list[Any]]:
        return _resolve_repo(self, "industry_mapping_repo")._industry_component_set_filter_sql(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_code=industry_code, max_age_days=max_age_days)

    def get_latest_industry_component_set_cache_info(self, *, taxonomy_system: str, taxonomy_version: str) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").get_latest_industry_component_set_cache_info(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version)

    def get_official_industry_code_mappings(self, *, taxonomy_system: str, taxonomy_version: str, max_age_days: Optional[int]=None) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").get_official_industry_code_mappings(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, max_age_days=max_age_days)

    def list_official_industry_code_mappings(self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str]=None, source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None, limit: Optional[int]=100, offset: int=0, include_mapping: bool=True) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").list_official_industry_code_mappings(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status=mapping_status, source=source, source_mode=source_mode, max_age_days=max_age_days, limit=limit, offset=offset, include_mapping=include_mapping)

    def count_official_industry_code_mappings(self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str]=None, source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None) -> int:
        return _resolve_repo(self, "industry_mapping_repo").count_official_industry_code_mappings(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status=mapping_status, source=source, source_mode=source_mode, max_age_days=max_age_days)

    def summarize_official_industry_code_mappings(self, *, taxonomy_system: str, taxonomy_version: str, source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None) -> Dict[str, int]:
        return _resolve_repo(self, "industry_mapping_repo").summarize_official_industry_code_mappings(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source, source_mode=source_mode, max_age_days=max_age_days)

    def get_latest_official_industry_code_mapping_cache_info(self, *, taxonomy_system: str, taxonomy_version: str) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").get_latest_official_industry_code_mapping_cache_info(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version)

    def summarize_official_industry_classifications(self, *, taxonomy_system: str, taxonomy_version: str) -> Dict[str, Any]:
        return _resolve_repo(self, "industry_mapping_repo").summarize_official_industry_classifications(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version)

    def summarize_industry_memberships(self, *, taxonomy_system: str, taxonomy_version: str) -> Dict[str, Any]:
        return _resolve_repo(self, "industry_repo").summarize_industry_memberships(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version)

    def count_industry_memberships_by_exchange(self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str]=None) -> Dict[str, int]:
        return _resolve_repo(self, "industry_repo").count_industry_memberships_by_exchange(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status=mapping_status)

    def list_industry_membership_instrument_ids(self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str]=None, exchange: Optional[str]=None) -> List[str]:
        return _resolve_repo(self, "industry_repo").list_industry_membership_instrument_ids(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status=mapping_status, exchange=exchange)

    def get_official_industry_code_mapping(self, official_industry_code: str, *, taxonomy_system: str, taxonomy_version: str, include_mapping: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").get_official_industry_code_mapping(official_industry_code, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, include_mapping=include_mapping)

    def list_unmapped_official_industry_code_backlog(self, *, taxonomy_system: str, taxonomy_version: str, source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None, limit: Optional[int]=100, offset: int=0, include_mapping: bool=True, sample_limit: int=5) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").list_unmapped_official_industry_code_backlog(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source, source_mode=source_mode, max_age_days=max_age_days, limit=limit, offset=offset, include_mapping=include_mapping, sample_limit=sample_limit)

    def summarize_unmapped_official_industry_code_backlog(self, *, taxonomy_system: str, taxonomy_version: str, source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None) -> Dict[str, int]:
        return _resolve_repo(self, "industry_mapping_repo").summarize_unmapped_official_industry_code_backlog(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, source=source, source_mode=source_mode, max_age_days=max_age_days)

    def _official_mapping_filter_sql(self, *, taxonomy_system: str, taxonomy_version: str, mapping_status: Optional[str]=None, source: Optional[str]=None, source_mode: Optional[str]=None, max_age_days: Optional[int]=None, table_alias: Optional[str]=None) -> tuple[str, list[Any]]:
        return _resolve_repo(self, "industry_mapping_repo")._official_mapping_filter_sql(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, mapping_status=mapping_status, source=source, source_mode=source_mode, max_age_days=max_age_days, table_alias=table_alias)

    def _get_official_classification_exchange_counts(self, *, taxonomy_system: str, taxonomy_version: str, official_codes: list[str]) -> Dict[str, Dict[str, int]]:
        return _resolve_repo(self, "industry_mapping_repo")._get_official_classification_exchange_counts(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, official_codes=official_codes)

    def _get_official_classification_sample_instruments(self, *, taxonomy_system: str, taxonomy_version: str, official_codes: list[str], sample_limit: int) -> Dict[str, list[str]]:
        return _resolve_repo(self, "industry_mapping_repo")._get_official_classification_sample_instruments(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, official_codes=official_codes, sample_limit=sample_limit)

    def upsert_industry_taxonomy(self, snapshot: IndustryTaxonomySnapshot, *, ingestion_run_id: Optional[int]=None, return_stats: bool=False) -> Optional[Dict[str, int]]:
        return _resolve_repo(self, "industry_repo").upsert_industry_taxonomy(snapshot, ingestion_run_id=ingestion_run_id, return_stats=return_stats)

    def list_industry_taxonomy(self, *, taxonomy_system: str, taxonomy_version: Optional[str]=None, active_only: bool=True) -> List[IndustryTaxonomySnapshot]:
        return _resolve_repo(self, "industry_mapping_repo").list_industry_taxonomy(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, active_only=active_only)

    def list_industry_taxonomy_records(self, *, taxonomy_system: str, taxonomy_version: Optional[str]=None, industry_level: Optional[int]=None, parent_code: Optional[str]=None, industry_code: Optional[str]=None, sw_index_code: Optional[str]=None, active_only: bool=True, limit: Optional[int]=100, offset: int=0) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").list_industry_taxonomy_records(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_level=industry_level, parent_code=parent_code, industry_code=industry_code, sw_index_code=sw_index_code, active_only=active_only, limit=limit, offset=offset)

    def count_industry_taxonomy_records(self, *, taxonomy_system: str, taxonomy_version: Optional[str]=None, industry_level: Optional[int]=None, parent_code: Optional[str]=None, industry_code: Optional[str]=None, sw_index_code: Optional[str]=None, active_only: bool=True) -> int:
        return _resolve_repo(self, "industry_mapping_repo").count_industry_taxonomy_records(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_level=industry_level, parent_code=parent_code, industry_code=industry_code, sw_index_code=sw_index_code, active_only=active_only)

    def _industry_taxonomy_filter_sql(self, *, taxonomy_system: str, taxonomy_version: Optional[str]=None, industry_level: Optional[int]=None, parent_code: Optional[str]=None, industry_code: Optional[str]=None, sw_index_code: Optional[str]=None, active_only: bool=True) -> tuple[str, list[Any]]:
        return _resolve_repo(self, "industry_mapping_repo")._industry_taxonomy_filter_sql(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_level=industry_level, parent_code=parent_code, industry_code=industry_code, sw_index_code=sw_index_code, active_only=active_only)

    def get_reconciliation_profile_inputs(self, instrument_id: str) -> _FinancialProfileInputs:
        return _resolve_repo(self, "research_core_repo").get_reconciliation_profile_inputs(instrument_id)

    def get_company_profile(self, instrument_id: str, *, include_snapshot: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "research_core_repo").get_company_profile(instrument_id, include_snapshot=include_snapshot)

    def get_financial_summary(self, instrument_id: str, *, include_snapshot: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_summary(instrument_id, include_snapshot=include_snapshot)

    def get_financial_statement_bundle(self, instrument_id: str, *, include_statements: bool=True, include_details: bool=True, report_period: Optional[str]=None) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_statement_bundle(instrument_id, include_statements=include_statements, include_details=include_details, report_period=report_period)

    def get_financial_statement_bundles(self, instrument_id: str, *, include_statements: bool=True, include_details: bool=True, report_periods: Optional[List[str]]=None, limit: int=12) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_statement_bundles(instrument_id, include_statements=include_statements, include_details=include_details, report_periods=report_periods, limit=limit)

    def get_financial_core_facts(self, instrument_id: str, *, include_history: bool=False, report_period: Optional[str]=None, limit: Optional[int]=None) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "financial_read_repo").get_financial_core_facts(instrument_id, include_history=include_history, report_period=report_period, limit=limit)

    def summarize_financial_period_coverage(self, *, expected_periods: Optional[List[str]]=None, instrument_ids: Optional[List[str]]=None, include_history: bool=True) -> Dict[str, Any]:
        return _resolve_repo(self, "financial_tier_repo").summarize_financial_period_coverage(expected_periods=expected_periods, instrument_ids=instrument_ids, include_history=include_history)

    def detect_financial_coverage_gaps(self, *, expected_periods: List[str], instrument_ids: List[str], required_core_facts: List[str], include_history: bool=True, fallback_sources: Optional[List[str]]=None, detail_limit: int=50) -> Dict[str, Any]:
        return _resolve_repo(self, "financial_tier_repo").detect_financial_coverage_gaps(expected_periods=expected_periods, instrument_ids=instrument_ids, required_core_facts=required_core_facts, include_history=include_history, fallback_sources=fallback_sources, detail_limit=detail_limit)

    def validate_financial_statement_readiness(self, *, expected_periods: List[str], instrument_ids: List[str], required_core_facts: List[str], include_history: bool=True, fallback_sources: Optional[List[str]]=None, readiness_config: Optional[Dict[str, Any]]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "financial_tier_repo").validate_financial_statement_readiness(expected_periods=expected_periods, instrument_ids=instrument_ids, required_core_facts=required_core_facts, include_history=include_history, fallback_sources=fallback_sources, readiness_config=readiness_config)

    def summarize_financial_tier_coverage(self, *, instrument_ids: Optional[List[str]]=None, hot_quarter_window: Optional[int]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "financial_tier_repo").summarize_financial_tier_coverage(instrument_ids=instrument_ids, hot_quarter_window=hot_quarter_window)

    def clear_financial_source_fact_comparison_results(self) -> int:
        return _resolve_repo(self, "financial_write_repo").clear_financial_source_fact_comparison_results()

    def insert_financial_source_fact_comparison_records(self, records: List[Dict[str, Any]], *, run_id: Optional[int]=None) -> int:
        return _resolve_repo(self, "financial_write_repo").insert_financial_source_fact_comparison_records(records, run_id=run_id)

    def derive_financial_core_facts_from_numeric_facts(self, instrument_id: str, report_period: str, *, alias_mapping: Dict[str, List[str]], include_history: bool=True) -> Optional[FinancialFactsSnapshot]:
        return _resolve_repo(self, "financial_read_repo").derive_financial_core_facts_from_numeric_facts(instrument_id, report_period, alias_mapping=alias_mapping, include_history=include_history)

    @staticmethod
    def _derive_core_fact_from_components(core_field: str, facts_by_name: Dict[str, Dict[str, Any]], rules: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        return FinancialReadRepository._derive_core_fact_from_components(core_field, facts_by_name, rules)

    @staticmethod
    def _first_numeric_component(facts_by_name: Dict[str, Dict[str, Any]], aliases: List[str]) -> Optional[Dict[str, Any]]:
        return FinancialReadRepository._first_numeric_component(facts_by_name, aliases)

    def maintain_financial_hot_cold_tiers(self, *, instrument_id: Optional[str]=None, hot_quarter_window: Optional[int]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "financial_tier_repo").maintain_financial_hot_cold_tiers(instrument_id=instrument_id, hot_quarter_window=hot_quarter_window)

    def get_shareholder_snapshot(self, instrument_id: str, *, include_snapshot: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "shareholder_repo").get_shareholder_snapshot(instrument_id, include_snapshot=include_snapshot)

    def summarize_shareholder_snapshots(self) -> Dict[str, Any]:
        return _resolve_repo(self, "shareholder_repo").summarize_shareholder_snapshots()

    def summarize_shareholder_snapshots_by_exchanges(self, exchanges: List[str]) -> Dict[str, Any]:
        return _resolve_repo(self, "shareholder_repo").summarize_shareholder_snapshots_by_exchanges(exchanges)

    def _summarize_shareholder_snapshots(self, exchanges: Optional[List[str]]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "shareholder_repo")._summarize_shareholder_snapshots(exchanges)

    def count_shareholder_snapshots_by_exchange(self) -> Dict[str, int]:
        return _resolve_repo(self, "shareholder_repo").count_shareholder_snapshots_by_exchange()

    def get_shareholder_snapshots(self, instrument_ids: List[str], *, include_snapshot: bool=True) -> Dict[str, Dict[str, Any]]:
        return _resolve_repo(self, "shareholder_repo").get_shareholder_snapshots(instrument_ids, include_snapshot=include_snapshot)

    def get_announcement_scan_state(self, *, purpose_key: str, source: str, scope_key: str) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "ingestion_watermark_repo").get_announcement_scan_state(purpose_key=purpose_key, source=source, scope_key=scope_key)

    def upsert_announcement_scan_state(self, *, scan_result: AnnouncementScanResult, normalized_scope: Optional[Dict[str, Any]]=None, selected_announcements: Optional[int]=None, last_scan_started_at: Optional[str]=None, last_scan_completed_at: Optional[str]=None, attempts: Optional[List[Dict[str, Any]]]=None, metadata: Optional[Dict[str, Any]]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "ingestion_watermark_repo").upsert_announcement_scan_state(scan_result=scan_result, normalized_scope=normalized_scope, selected_announcements=selected_announcements, last_scan_started_at=last_scan_started_at, last_scan_completed_at=last_scan_completed_at, attempts=attempts, metadata=metadata)

    def store_announcement_audit(self, *, purpose_key: str, record: AnnouncementRecord, instrument_id: Optional[str]=None, symbol: Optional[str]=None, ingestion_run_id: Optional[int]=None, scope_key: Optional[str]=None, context_metadata: Optional[Dict[str, Any]]=None) -> None:
        return _resolve_repo(self, "ingestion_watermark_repo").store_announcement_audit(purpose_key=purpose_key, record=record, instrument_id=instrument_id, symbol=symbol, ingestion_run_id=ingestion_run_id, scope_key=scope_key, context_metadata=context_metadata)

    def list_announcement_audit(self, *, purpose_key: str, source: Optional[str]=None, instrument_ids: Optional[List[str]]=None, limit: int=100) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "ingestion_watermark_repo").list_announcement_audit(purpose_key=purpose_key, source=source, instrument_ids=instrument_ids, limit=limit)

    def reset_corporate_action_announcement_governance(self, *, purpose_key: str, instrument_ids: List[str], source_event_keys: List[str], preserve_instrument_ids: Optional[List[str]]=None, preserve_announcement_ids: Optional[List[str]]=None, dry_run: bool=True) -> Dict[str, int]:
        return _resolve_repo(self, "ingestion_watermark_repo").reset_corporate_action_announcement_governance(purpose_key=purpose_key, instrument_ids=instrument_ids, source_event_keys=source_event_keys, preserve_instrument_ids=preserve_instrument_ids, preserve_announcement_ids=preserve_announcement_ids, dry_run=dry_run)

    def upsert_financial_disclosure_event_state(self, *, instrument_id: str, report_period: str, announcement_id: str, symbol: Optional[str], exchange: Optional[str], status: str, classification: str, title: Optional[str], announcement_time: Optional[str], selection_reasons: Optional[List[str]]=None, missing_fields: Optional[List[Dict[str, Any]]]=None, first_pending_at: Optional[str]=None, pending_recheck_until: Optional[str]=None, processed_at: Optional[str]=None, metadata: Optional[Dict[str, Any]]=None, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "ingestion_watermark_repo").upsert_financial_disclosure_event_state(instrument_id=instrument_id, report_period=report_period, announcement_id=announcement_id, symbol=symbol, exchange=exchange, status=status, classification=classification, title=title, announcement_time=announcement_time, selection_reasons=selection_reasons, missing_fields=missing_fields, first_pending_at=first_pending_at, pending_recheck_until=pending_recheck_until, processed_at=processed_at, metadata=metadata, ingestion_run_id=ingestion_run_id)

    def list_financial_disclosure_event_states(self, *, statuses: Optional[List[str]]=None, limit: Optional[int]=None) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "ingestion_watermark_repo").list_financial_disclosure_event_states(statuses=statuses, limit=limit)

    def delete_financial_disclosure_event_state(self, *, instrument_id: str, report_period: str, announcement_id: str, statuses: Optional[List[str]]=None) -> int:
        return _resolve_repo(self, "ingestion_watermark_repo").delete_financial_disclosure_event_state(instrument_id=instrument_id, report_period=report_period, announcement_id=announcement_id, statuses=statuses)

    def get_shareholder_change_manifest(self, instrument_id: str) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "shareholder_repo").get_shareholder_change_manifest(instrument_id)

    def get_shareholder_change_manifests(self, instrument_ids: List[str]) -> Dict[str, Dict[str, Any]]:
        return _resolve_repo(self, "shareholder_repo").get_shareholder_change_manifests(instrument_ids)

    def list_pending_shareholder_rechecks(self, *, as_of: Optional[str]=None, limit: Optional[int]=None) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "shareholder_repo").list_pending_shareholder_rechecks(as_of=as_of, limit=limit)

    def upsert_shareholder_change_manifest(self, *, instrument_id: str, symbol: str, exchange: str, content_hash: Optional[str], top_holders_hash: Optional[str], holder_count_hash: Optional[str], ownership_hash: Optional[str], latest_report_date: Optional[str], coverage_scope: List[str], status: str, last_checked_at: Optional[str]=None, last_changed_at: Optional[str]=None, pending_recheck_until: Optional[str]=None, last_announcement_time: Optional[str]=None, reasons: Optional[List[str]]=None, metadata: Optional[Dict[str, Any]]=None, ingestion_run_id: Optional[int]=None) -> None:
        return _resolve_repo(self, "shareholder_repo").upsert_shareholder_change_manifest(instrument_id=instrument_id, symbol=symbol, exchange=exchange, content_hash=content_hash, top_holders_hash=top_holders_hash, holder_count_hash=holder_count_hash, ownership_hash=ownership_hash, latest_report_date=latest_report_date, coverage_scope=coverage_scope, status=status, last_checked_at=last_checked_at, last_changed_at=last_changed_at, pending_recheck_until=pending_recheck_until, last_announcement_time=last_announcement_time, reasons=reasons, metadata=metadata, ingestion_run_id=ingestion_run_id)

    def _decode_shareholder_manifest_row(self, row: sqlite3.Row) -> Dict[str, Any]:
        return _resolve_repo(self, "shareholder_repo")._decode_shareholder_manifest_row(row)

    def get_industry_membership(self, instrument_id: str, *, include_snapshot: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "industry_repo").get_industry_membership(instrument_id, include_snapshot=include_snapshot)

    def get_industry_membership_as_of(self, instrument_id: str, as_of_date: str, *, taxonomy_system: Optional[str]=None, include_snapshot: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "industry_repo").get_industry_membership_as_of(instrument_id, as_of_date, taxonomy_system=taxonomy_system, include_snapshot=include_snapshot)

    def industry_classification_history_blocks_current_membership(self, instrument_id: str, as_of_date: str, *, taxonomy_system: str | None=None) -> bool:
        return _resolve_repo(self, "industry_repo").industry_classification_history_blocks_current_membership(instrument_id, as_of_date, taxonomy_system=taxonomy_system)

    def resolve_industry_taxonomy_l1_name(self, *, taxonomy_system: str, taxonomy_version: str | None, industry_code: str) -> str | None:
        return _resolve_repo(self, "industry_repo").resolve_industry_taxonomy_l1_name(taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, industry_code=industry_code)

    def list_industry_memberships_as_of(self, as_of_date: str, *, taxonomy_system: Optional[str]=None, exchange: Optional[str]=None, resolve_l1_name: bool=True, limit: int=2000, offset: int=0) -> Dict[str, Any]:
        return _resolve_repo(self, "industry_repo").list_industry_memberships_as_of(as_of_date, taxonomy_system=taxonomy_system, exchange=exchange, resolve_l1_name=resolve_l1_name, limit=limit, offset=offset)

    def upsert_risk_free_rate_series(self, series: Dict[str, Any]) -> None:
        return _resolve_repo(self, "interests_repo").upsert_risk_free_rate_series(series)

    def upsert_risk_free_rate_observations(self, series_id: str, observations: List[Dict[str, Any]]) -> int:
        return _resolve_repo(self, "interests_repo").upsert_risk_free_rate_observations(series_id, observations)

    def list_risk_free_rate_series(self) -> List[Dict[str, Any]]:
        return _resolve_repo(self, "interests_repo").list_risk_free_rate_series()

    def get_risk_free_rate_observations(self, series_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None, revision_id: str='latest') -> List[Dict[str, Any]]:
        return _resolve_repo(self, "interests_repo").get_risk_free_rate_observations(series_id, start_date=start_date, end_date=end_date, revision_id=revision_id)

    def get_risk_free_rate_page(self, series_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None, order: str='desc', limit: int=100, offset: int=0) -> Dict[str, Any]:
        return _resolve_repo(self, "interests_repo").get_risk_free_rate_page(series_id, start_date=start_date, end_date=end_date, order=order, limit=limit, offset=offset)

    def get_official_industry_classification(self, instrument_id: str, *, include_snapshot: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "industry_mapping_repo").get_official_industry_classification(instrument_id, include_snapshot=include_snapshot)

    def get_latest_analyst_forecast(self, instrument_id: str, *, include_details: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "research_core_repo").get_latest_analyst_forecast(instrument_id, include_details=include_details)

    def summarize_analyst_forecasts(self) -> Dict[str, Any]:
        return _resolve_repo(self, "research_core_repo").summarize_analyst_forecasts()

    def count_analyst_forecasts_by_exchange(self) -> Dict[str, int]:
        return _resolve_repo(self, "research_core_repo").count_analyst_forecasts_by_exchange()

    def list_research_reports(self, instrument_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None, limit: int=20, include_details: bool=True) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "research_core_repo").list_research_reports(instrument_id, start_date=start_date, end_date=end_date, limit=limit, include_details=include_details)

    def summarize_research_reports(self) -> Dict[str, Any]:
        return _resolve_repo(self, "research_core_repo").summarize_research_reports()

    def count_research_reports_by_exchange(self) -> Dict[str, int]:
        return _resolve_repo(self, "research_core_repo").count_research_reports_by_exchange()

    def list_sentiment_events(self, instrument_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None, event_types: Optional[list[str]]=None, limit: int=50, include_details: bool=True) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "research_core_repo").list_sentiment_events(instrument_id, start_date=start_date, end_date=end_date, event_types=event_types, limit=limit, include_details=include_details)

    def summarize_sentiment_events(self) -> Dict[str, Any]:
        return _resolve_repo(self, "research_core_repo").summarize_sentiment_events()

    def count_sentiment_events_by_exchange(self) -> Dict[str, int]:
        return _resolve_repo(self, "research_core_repo").count_sentiment_events_by_exchange()

    def get_sentiment_event_count(self, instrument_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None, negative_only: bool=False) -> int:
        return _resolve_repo(self, "research_core_repo").get_sentiment_event_count(instrument_id, start_date=start_date, end_date=end_date, negative_only=negative_only)

    def _summarize_metadata_table(self, *, table_name: str, date_column: str, extra_group_columns: tuple[str, ...]) -> Dict[str, Any]:
        return _resolve_repo(self, "research_core_repo")._summarize_metadata_table(table_name=table_name, date_column=date_column, extra_group_columns=extra_group_columns)

    def _count_metadata_instruments_by_exchange(self, table_name: str) -> Dict[str, int]:
        return _resolve_repo(self, "research_core_repo")._count_metadata_instruments_by_exchange(table_name)

    def get_latest_technical_indicator_snapshot(self, instrument_id: str, *, period: str='1d', adjustment: Optional[str]=None, include_summary: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "research_core_repo").get_latest_technical_indicator_snapshot(instrument_id, period=period, adjustment=adjustment, include_summary=include_summary)

    def summarize_technical_indicator_latest(self, *, period: Optional[str]=None, adjustment: Optional[str]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "research_core_repo").summarize_technical_indicator_latest(period=period, adjustment=adjustment)

    def count_technical_indicator_latest_by_exchange(self, *, period: Optional[str]=None, adjustment: Optional[str]=None) -> Dict[str, int]:
        return _resolve_repo(self, "research_core_repo").count_technical_indicator_latest_by_exchange(period=period, adjustment=adjustment)

    def get_latest_risk_snapshot(self, instrument_id: str, *, include_details: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "research_core_repo").get_latest_risk_snapshot(instrument_id, include_details=include_details)

    def get_valuation_history_rows(self, instrument_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None, limit: int=120, include_details: bool=True, calc_method: Optional[str]=None, calc_version: Optional[str]=None, parameter_hash: Optional[str]=None, parameter_hashes: Optional[List[str]]=None) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "valuation_repo").get_valuation_history_rows(instrument_id, start_date=start_date, end_date=end_date, limit=limit, include_details=include_details, calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    def get_valuation_inputs(self, instrument_id: str, *, start_date: Optional[str]=None, end_date: Optional[str]=None, limit: int=0, include_diagnostics: bool=True) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "valuation_repo").get_valuation_inputs(instrument_id, start_date=start_date, end_date=end_date, limit=limit, include_diagnostics=include_diagnostics)

    def get_latest_valuation_input(self, instrument_id: str, *, as_of_date: str, include_diagnostics: bool=True) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "valuation_repo").get_latest_valuation_input(instrument_id, as_of_date=as_of_date, include_diagnostics=include_diagnostics)

    def get_latest_valuation_history_row(self, instrument_id: str, *, as_of_date: Optional[str]=None, include_details: bool=True, calc_method: Optional[str]=None, calc_version: Optional[str]=None, parameter_hash: Optional[str]=None, parameter_hashes: Optional[List[str]]=None) -> Optional[Dict[str, Any]]:
        return _resolve_repo(self, "valuation_repo").get_latest_valuation_history_row(instrument_id, as_of_date=as_of_date, include_details=include_details, calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    def summarize_valuation_history(self, *, calc_method: Optional[str]=None, calc_version: Optional[str]=None, parameter_hash: Optional[str]=None, parameter_hashes: Optional[List[str]]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "valuation_repo").summarize_valuation_history(calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    def summarize_valuation_history_for_identity(self, *, calc_method: Optional[str]=None, calc_version: Optional[str]=None, parameter_hash: Optional[str]=None, parameter_hashes: Optional[List[str]]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "valuation_repo").summarize_valuation_history_for_identity(calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    def count_valuation_history_by_exchange(self, *, calc_method: Optional[str]=None, calc_version: Optional[str]=None, parameter_hash: Optional[str]=None, parameter_hashes: Optional[List[str]]=None) -> Dict[str, int]:
        return _resolve_repo(self, "valuation_repo").count_valuation_history_by_exchange(calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    def count_valuation_history_by_exchange_for_identity(self, *, calc_method: Optional[str]=None, calc_version: Optional[str]=None, parameter_hash: Optional[str]=None, parameter_hashes: Optional[List[str]]=None) -> Dict[str, int]:
        return _resolve_repo(self, "valuation_repo").count_valuation_history_by_exchange_for_identity(calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    def summarize_valuation_input_coverage(self, *, instrument_ids: Optional[List[str]]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "valuation_repo").summarize_valuation_input_coverage(instrument_ids=instrument_ids)

    def summarize_valuation_metric_coverage(self, *, metric_fields: Optional[List[str]]=None, instrument_ids: Optional[List[str]]=None, calc_method: Optional[str]=None, calc_version: Optional[str]=None, parameter_hash: Optional[str]=None, parameter_hashes: Optional[List[str]]=None) -> Dict[str, Any]:
        return _resolve_repo(self, "valuation_repo").summarize_valuation_metric_coverage(metric_fields=metric_fields, instrument_ids=instrument_ids, calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    def get_latest_peer_valuation_rows(self, benchmark_code: str, *, exclude_instrument_id: Optional[str]=None, taxonomy_system: str='sw', taxonomy_version: Optional[str]=None, benchmark_field: str='sw_l2_code', as_of_date: Optional[str]=None, limit: Optional[int]=None, include_details: bool=False, calc_method: Optional[str]=None, calc_version: Optional[str]=None, parameter_hash: Optional[str]=None, parameter_hashes: Optional[List[str]]=None) -> list[Dict[str, Any]]:
        return _resolve_repo(self, "valuation_repo").get_latest_peer_valuation_rows(benchmark_code, exclude_instrument_id=exclude_instrument_id, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version, benchmark_field=benchmark_field, as_of_date=as_of_date, limit=limit, include_details=include_details, calc_method=calc_method, calc_version=calc_version, parameter_hash=parameter_hash, parameter_hashes=parameter_hashes)

    @staticmethod
    def _valuation_history_details_json(value: Dict[str, Any]) -> str:
        return ValuationRepository._valuation_history_details_json(value)

    @staticmethod
    def compact_valuation_history_details_payload(value: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        return ValuationRepository.compact_valuation_history_details_payload(value)

    @staticmethod
    def expand_valuation_history_details_payload(value: Dict[str, Any]) -> Dict[str, Any]:
        return ValuationRepository.expand_valuation_history_details_payload(value)

    @staticmethod
    def _compact_metric_detail(metric_detail: Dict[str, Any], *, shared_numerator: Any) -> Dict[str, Any]:
        return ValuationRepository._compact_metric_detail(metric_detail, shared_numerator=shared_numerator)

    @staticmethod
    def _expand_metric_detail(metric_name: str, metric_detail: Dict[str, Any], *, shared_numerator: Any) -> Dict[str, Any]:
        return ValuationRepository._expand_metric_detail(metric_name, metric_detail, shared_numerator=shared_numerator)

    @staticmethod
    def _map_compact_json_keys(value: Dict[str, Any], key_map: Dict[str, str]) -> Dict[str, Any]:
        return ValuationRepository._map_compact_json_keys(value, key_map)

    @staticmethod
    def _unmap_compact_json_keys(value: Dict[str, Any], key_map: Dict[str, str]) -> Dict[str, Any]:
        return ValuationRepository._unmap_compact_json_keys(value, key_map)

    @staticmethod
    def _first_metric_numerator(metrics: Dict[str, Any]) -> Optional[Any]:
        return ValuationRepository._first_metric_numerator(metrics)

    @staticmethod
    def _keep_compact_json_value(value: Any) -> bool:
        return ValuationRepository._keep_compact_json_value(value)

    @staticmethod
    def _industry_taxonomy_semantic_payload(snapshot: IndustryTaxonomySnapshot) -> Dict[str, Any]:
        return IndustryRepository._industry_taxonomy_semantic_payload(snapshot)

    @classmethod
    def _industry_taxonomy_row_semantic_payload(cls, row: sqlite3.Row) -> Dict[str, Any]:
        return IndustryRepository(cls)._industry_taxonomy_row_semantic_payload(row)

    @staticmethod
    def _industry_membership_semantic_payload(snapshot: IndustrySnapshot) -> Dict[str, Any]:
        return IndustryRepository._industry_membership_semantic_payload(snapshot)

    @classmethod
    def _industry_membership_row_semantic_payload(cls, row: sqlite3.Row) -> Dict[str, Any]:
        return IndustryRepository(cls)._industry_membership_row_semantic_payload(row)

    @staticmethod
    def _latest_industry_membership_version(conn: sqlite3.Connection, *, instrument_id: str, taxonomy_system: str, taxonomy_version: str) -> int:
        return IndustryRepository._latest_industry_membership_version(conn, instrument_id=instrument_id, taxonomy_system=taxonomy_system, taxonomy_version=taxonomy_version)

    @staticmethod
    def _is_share_unit(unit: Optional[str]) -> bool:
        return FinancialWriteRepository._is_share_unit(unit)

    @staticmethod
    def _build_financial_source_file_id(manifest: FinancialSourceFileManifest) -> str:
        return FinancialWriteRepository._build_financial_source_file_id(manifest)

    @staticmethod
    def _financial_dimensions_hash(dimensions_json: Dict[str, Any]) -> str:
        return FinancialWriteRepository._financial_dimensions_hash(dimensions_json)

    @classmethod
    def _financial_numeric_fact_row_hash(cls, row: sqlite3.Row) -> str:
        return FinancialWriteRepository._financial_numeric_fact_row_hash(row)

    @classmethod
    def _upsert_financial_numeric_fact_row(cls, conn: sqlite3.Connection, fact: FinancialNumericFactSnapshot, *, table_name: str, ingestion_run_id: Optional[int], change_watermark_config: Optional[Dict[str, Any]], now: str) -> Dict[str, int]:
        return FinancialWriteRepository._upsert_financial_numeric_fact_row(conn, fact, table_name=table_name, ingestion_run_id=ingestion_run_id, change_watermark_config=change_watermark_config, now=now)

    @classmethod
    def _decode_financial_numeric_fact_row(cls, row: sqlite3.Row) -> Dict[str, Any]:
        return FinancialReadRepository._decode_financial_numeric_fact_row(row)

    @classmethod
    def _upsert_financial_core_fact_row(cls, conn: sqlite3.Connection, snapshot: FinancialFactsSnapshot, *, table_name: str, facts_json: str, row_hash: str, row_version: int, ingestion_run_id: Optional[int], now: str) -> None:
        return FinancialWriteRepository._upsert_financial_core_fact_row(conn, snapshot, table_name=table_name, facts_json=facts_json, row_hash=row_hash, row_version=row_version, ingestion_run_id=ingestion_run_id, now=now)

    @classmethod
    def _decode_financial_core_fact_row(cls, row: sqlite3.Row) -> Dict[str, Any]:
        return FinancialReadRepository._decode_financial_core_fact_row(row)

    @classmethod
    def _upsert_financial_indicator_row(cls, conn: sqlite3.Connection, snapshot: FinancialIndicatorSnapshot, *, table_name: str, indicators_json: str, ingestion_run_id: Optional[int], now: str) -> None:
        return FinancialWriteRepository._upsert_financial_indicator_row(conn, snapshot, table_name=table_name, indicators_json=indicators_json, ingestion_run_id=ingestion_run_id, now=now)

    @staticmethod
    def _financial_core_fact_fields() -> set[str]:
        return FinancialTierRepository._financial_core_fact_fields()

    @staticmethod
    def _append_limited(items: List[Any], item: Any, limit: int) -> None:
        return FinancialTierRepository._append_limited(items, item, limit)

    def _fetch_financial_core_rows_for_gap_detection(self, *, expected_periods: List[str], instrument_ids: List[str], include_history: bool) -> List[sqlite3.Row]:
        return _resolve_repo(self, "financial_tier_repo")._fetch_financial_core_rows_for_gap_detection(expected_periods=expected_periods, instrument_ids=instrument_ids, include_history=include_history)

    def _fetch_financial_manifest_rows_for_gap_detection(self, *, expected_periods: List[str], instrument_ids: List[str]) -> List[sqlite3.Row]:
        return _resolve_repo(self, "financial_tier_repo")._fetch_financial_manifest_rows_for_gap_detection(expected_periods=expected_periods, instrument_ids=instrument_ids)

    @classmethod
    def _count_financial_tier_table(cls, conn: sqlite3.Connection, table_name: str, *, instrument_ids: Optional[List[str]]=None) -> Dict[str, int]:
        return FinancialTierRepository._count_financial_tier_table(conn, table_name, instrument_ids=instrument_ids)

    @staticmethod
    def _assert_financial_table_name(table_name: str, allowed: set[str]) -> None:
        return FinancialTierRepository._assert_financial_table_name(table_name, allowed)

    def _financial_hot_quarter_window(self) -> int:
        return _resolve_repo(self, "financial_tier_repo")._financial_hot_quarter_window()

    @staticmethod
    def _financial_tier_instruments(conn: sqlite3.Connection, *, instrument_id: Optional[str]) -> List[str]:
        return FinancialTierRepository._financial_tier_instruments(conn, instrument_id=instrument_id)

    @classmethod
    def _move_tier_rows(cls, conn: sqlite3.Connection, source_table: str, target_table: str, where_clause: str, params: tuple[Any, ...]) -> int:
        return FinancialTierRepository._move_tier_rows(conn, source_table, target_table, where_clause, params)

    @staticmethod
    def _count_stale_hot_rows(conn: sqlite3.Connection, instrument_id: str, keep_periods: set[str]) -> int:
        return FinancialTierRepository._count_stale_hot_rows(conn, instrument_id, keep_periods)

    @staticmethod
    def _count_duplicate_tier_conflicts(conn: sqlite3.Connection) -> Dict[str, int]:
        return FinancialTierRepository._count_duplicate_tier_conflicts(conn)

    def _upsert_industry_taxonomy_row(self, conn: sqlite3.Connection, snapshot: IndustryTaxonomySnapshot, *, ingestion_run_id: Optional[int], now: str) -> Dict[str, int]:
        return _resolve_repo(self, "industry_repo")._upsert_industry_taxonomy_row(conn, snapshot, ingestion_run_id=ingestion_run_id, now=now)


COMPAT_STORAGE_DELEGATE_REGISTRY: Dict[str, Tuple[str, str, str]] = {
    "start_ingestion_run": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "finish_ingestion_run": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "finalize_stale_ingestion_runs": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "get_latest_successful_ingestion_run": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "store_raw_payload": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "_is_financial_domain": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "_is_valuation_domain": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "upsert_company_profile": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "upsert_financial_summary": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "upsert_shareholder_snapshot": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "upsert_shareholder_control_changes": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "list_shareholder_control_changes": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "get_shareholder_profile_projection": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "merge_shareholder_ownership_clues": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "upsert_financial_statement_bundle": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "upsert_financial_statement_raw": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "upsert_financial_source_file_manifest": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "upsert_financial_source_field_mappings": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "get_financial_source_field_mappings": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_read_financial_source_field_mappings": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "upsert_financial_mapping_audit_result": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "get_financial_mapping_audit_results": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_row_to_financial_source_field_mapping": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_row_to_financial_mapping_audit": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_numeric_fact_has_local_core_lineage": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "get_financial_source_file_manifests": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "upsert_financial_numeric_facts": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "replace_financial_numeric_facts_for_source_file": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "get_financial_numeric_facts": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_query_financial_numeric_facts": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_has_financial_numeric_fact_source": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "get_financial_core_fact_readiness_rows": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "get_financial_local_core_facts": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_warn_balance_identity_mismatch": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "upsert_financial_facts": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "upsert_financial_indicator_snapshot": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "upsert_valuation_history": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "upsert_valuation_history_many": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "get_existing_valuation_history_dates": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "upsert_valuation_input": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "upsert_analyst_forecast": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "upsert_research_report": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "upsert_sentiment_event": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "upsert_risk_snapshot": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "upsert_technical_indicator_latest": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "upsert_industry_membership": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "upsert_industry_index_analysis": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "summarize_industry_index_analysis_daily": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "get_latest_industry_index_analysis": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "list_industry_index_analysis_daily": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "count_industry_index_analysis_daily": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "_industry_index_analysis_filter_sql": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "delete_industry_memberships": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "upsert_industry_source_file": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "get_latest_industry_source_file": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "get_latest_industry_source_files": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "replace_industry_classification_history": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "clear_industry_standard_slice": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "deactivate_missing_industry_taxonomy": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "delete_industry_memberships_outside_universe": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "summarize_industry_classification_history": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "list_latest_industry_classification_history": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "upsert_official_industry_classification": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "replace_official_industry_code_mappings": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "replace_industry_component_sets": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "get_industry_component_sets": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "list_industry_component_set_records": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "list_industry_component_set_records_from_memberships": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "count_industry_component_sets": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "_industry_component_set_filter_sql": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "get_latest_industry_component_set_cache_info": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "get_official_industry_code_mappings": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "list_official_industry_code_mappings": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "count_official_industry_code_mappings": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "summarize_official_industry_code_mappings": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "get_latest_official_industry_code_mapping_cache_info": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "summarize_official_industry_classifications": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "summarize_industry_memberships": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "count_industry_memberships_by_exchange": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "list_industry_membership_instrument_ids": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "get_official_industry_code_mapping": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "list_unmapped_official_industry_code_backlog": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "summarize_unmapped_official_industry_code_backlog": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "_official_mapping_filter_sql": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "_get_official_classification_exchange_counts": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "_get_official_classification_sample_instruments": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "upsert_industry_taxonomy": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "list_industry_taxonomy": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "list_industry_taxonomy_records": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "count_industry_taxonomy_records": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "_industry_taxonomy_filter_sql": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "get_reconciliation_profile_inputs": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "get_company_profile": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "get_financial_summary": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "get_financial_statement_bundle": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "get_financial_statement_bundles": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "get_financial_core_facts": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "summarize_financial_period_coverage": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "detect_financial_coverage_gaps": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "validate_financial_statement_readiness": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "summarize_financial_tier_coverage": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "clear_financial_source_fact_comparison_results": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "insert_financial_source_fact_comparison_records": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "derive_financial_core_facts_from_numeric_facts": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_derive_core_fact_from_components": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_first_numeric_component": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "maintain_financial_hot_cold_tiers": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "get_shareholder_snapshot": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "summarize_shareholder_snapshots": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "summarize_shareholder_snapshots_by_exchanges": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "_summarize_shareholder_snapshots": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "count_shareholder_snapshots_by_exchange": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "get_shareholder_snapshots": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "get_announcement_scan_state": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "upsert_announcement_scan_state": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "store_announcement_audit": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "list_announcement_audit": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "reset_corporate_action_announcement_governance": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "upsert_financial_disclosure_event_state": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "list_financial_disclosure_event_states": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "delete_financial_disclosure_event_state": ("ingestion_watermark_repo", "IngestionWatermarkRepository", "Stage 4B"),
    "get_shareholder_change_manifest": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "get_shareholder_change_manifests": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "list_pending_shareholder_rechecks": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "upsert_shareholder_change_manifest": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "_decode_shareholder_manifest_row": ("shareholder_repo", "ShareholderRepository", "Stage 4B"),
    "get_industry_membership": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "get_industry_membership_as_of": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "industry_classification_history_blocks_current_membership": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "resolve_industry_taxonomy_l1_name": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "list_industry_memberships_as_of": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "upsert_risk_free_rate_series": ("interests_repo", "InterestsRepository", "Stage 4B"),
    "upsert_risk_free_rate_observations": ("interests_repo", "InterestsRepository", "Stage 4B"),
    "list_risk_free_rate_series": ("interests_repo", "InterestsRepository", "Stage 4B"),
    "get_risk_free_rate_observations": ("interests_repo", "InterestsRepository", "Stage 4B"),
    "get_risk_free_rate_page": ("interests_repo", "InterestsRepository", "Stage 4B"),
    "get_official_industry_classification": ("industry_mapping_repo", "IndustryMappingRepository", "Stage 4B"),
    "get_latest_analyst_forecast": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "summarize_analyst_forecasts": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "count_analyst_forecasts_by_exchange": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "list_research_reports": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "summarize_research_reports": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "count_research_reports_by_exchange": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "list_sentiment_events": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "summarize_sentiment_events": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "count_sentiment_events_by_exchange": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "get_sentiment_event_count": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "_summarize_metadata_table": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "_count_metadata_instruments_by_exchange": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "get_latest_technical_indicator_snapshot": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "summarize_technical_indicator_latest": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "count_technical_indicator_latest_by_exchange": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "get_latest_risk_snapshot": ("research_core_repo", "ResearchCoreRepository", "Stage 4B"),
    "get_valuation_history_rows": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "get_valuation_inputs": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "get_latest_valuation_input": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "get_latest_valuation_history_row": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "summarize_valuation_history": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "summarize_valuation_history_for_identity": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "count_valuation_history_by_exchange": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "count_valuation_history_by_exchange_for_identity": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "summarize_valuation_input_coverage": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "summarize_valuation_metric_coverage": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "get_latest_peer_valuation_rows": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "_valuation_history_details_json": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "compact_valuation_history_details_payload": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "expand_valuation_history_details_payload": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "_compact_metric_detail": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "_expand_metric_detail": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "_map_compact_json_keys": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "_unmap_compact_json_keys": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "_first_metric_numerator": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "_keep_compact_json_value": ("valuation_repo", "ValuationRepository", "Stage 4B"),
    "_industry_taxonomy_semantic_payload": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "_industry_taxonomy_row_semantic_payload": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "_industry_membership_semantic_payload": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "_industry_membership_row_semantic_payload": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "_latest_industry_membership_version": ("industry_repo", "IndustryRepository", "Stage 4B"),
    "_is_share_unit": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "_build_financial_source_file_id": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "_financial_dimensions_hash": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "_financial_numeric_fact_row_hash": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "_upsert_financial_numeric_fact_row": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "_decode_financial_numeric_fact_row": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_upsert_financial_core_fact_row": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "_decode_financial_core_fact_row": ("financial_read_repo", "FinancialReadRepository", "Stage 4B"),
    "_upsert_financial_indicator_row": ("financial_write_repo", "FinancialWriteRepository", "Stage 4B"),
    "_financial_core_fact_fields": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_append_limited": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_fetch_financial_core_rows_for_gap_detection": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_fetch_financial_manifest_rows_for_gap_detection": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_count_financial_tier_table": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_assert_financial_table_name": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_financial_hot_quarter_window": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_financial_tier_instruments": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_move_tier_rows": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_count_stale_hot_rows": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_count_duplicate_tier_conflicts": ("financial_tier_repo", "FinancialTierRepository", "Stage 4B"),
    "_upsert_industry_taxonomy_row": ("industry_repo", "IndustryRepository", "Stage 4B"),
}


def _route_financial_method_to_financial_db(method_name: str) -> None:
    original = getattr(ResearchStorageManager, method_name)

    def wrapped(self: ResearchStorageManager, *args: Any, **kwargs: Any) -> Any:
        if self._active_db_path is not None:
            return original(self, *args, **kwargs)
        with self.financial_database_scope():
            return original(self, *args, **kwargs)

    wrapped.__name__ = original.__name__
    wrapped.__doc__ = original.__doc__
    setattr(ResearchStorageManager, method_name, wrapped)


def _route_interests_method_to_interests_db(method_name: str) -> None:
    original = getattr(ResearchStorageManager, method_name)

    def wrapped(self: ResearchStorageManager, *args: Any, **kwargs: Any) -> Any:
        if self._active_db_path is not None:
            return original(self, *args, **kwargs)
        with self.interests_database_scope():
            return original(self, *args, **kwargs)

    wrapped.__name__ = original.__name__
    wrapped.__doc__ = original.__doc__
    setattr(ResearchStorageManager, method_name, wrapped)


for _interests_method_name in (
    "get_risk_free_rate_page",
    "upsert_risk_free_rate_series",
    "upsert_risk_free_rate_observations",
    "list_risk_free_rate_series",
    "get_risk_free_rate_observations",
):
    _route_interests_method_to_interests_db(_interests_method_name)


for _financial_method_name in (
    "upsert_financial_summary",
    "get_financial_summary",
    "upsert_financial_statement_bundle",
    "upsert_financial_statement_raw",
    "upsert_financial_source_file_manifest",
    "get_financial_source_file_manifests",
    "upsert_financial_source_field_mappings",
    "get_financial_source_field_mappings",
    "upsert_financial_mapping_audit_result",
    "get_financial_mapping_audit_results",
    "upsert_financial_numeric_facts",
    "replace_financial_numeric_facts_for_source_file",
    "get_financial_numeric_facts",
    "get_financial_local_core_facts",
    "upsert_financial_facts",
    "upsert_financial_indicator_snapshot",
    "get_financial_statement_bundle",
    "get_financial_core_facts",
    "summarize_financial_period_coverage",
    "detect_financial_coverage_gaps",
    "validate_financial_statement_readiness",
    "summarize_financial_tier_coverage",
    "derive_financial_core_facts_from_numeric_facts",
    "maintain_financial_hot_cold_tiers",
):
    _route_financial_method_to_financial_db(_financial_method_name)
