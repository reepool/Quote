"""Explicit triple-gated maintenance service to prune misplaced empty research tables.

NEVER invoke this module automatically during process startup. Deletion runs
only when ``dry_run=False`` (CLI ``--apply``) AND all three hard gates pass:

1. Verified online backup exists, is non-empty, distinct from the target DB,
   within ``max_backup_age_hours``, matches manifest SHA-256 (if provided), and
   passes SQLite ``PRAGMA integrity_check``.
2. Target table has strictly zero rows (``SELECT COUNT(*) FROM "<table>" == 0``),
   re-verified inside the write transaction immediately before ``DROP TABLE``.
3. Target table is NOT owned by ``db_scope`` (nor a required shared table /
   ``schema_meta``) and has zero in-DB schema references or scoped static
   SQL/code references.
"""

from __future__ import annotations

import ast
import hashlib
import json
import logging
import re
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional, Sequence

from research.repositories.schemas.common import (
    RESEARCH_LEGACY_VIEW_NAME,
    canonical_db_scope,
    expected_tables_for_scope,
    parse_db_scope_domains,
    table_belongs_to_scope,
    table_domain,
)
from utils.sqlite_store_helper import open_readonly_connection, open_sqlite_connection

logger = logging.getLogger(__name__)

DEFAULT_MAX_BACKUP_AGE_HOURS = 24.0
_REPO_ROOT = Path(__file__).resolve().parents[2]
_SQL_COMMENT_LINE_RE = re.compile(r"--[^\n]*")
_SQL_COMMENT_BLOCK_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_SQL_KEYWORD_RE = re.compile(
    r"\b(?:SELECT|INSERT|UPDATE|DELETE|REPLACE|FROM|JOIN|INTO|TABLE|PRAGMA|"
    r"REFERENCES|ALTER|CREATE|DROP|VIEW|TRIGGER|INDEX)\b",
    re.IGNORECASE,
)
_SCOPE_CONTEXT_MANAGERS: dict[str, str] = {
    "financials": "financial_database_scope",
    "valuation": "valuation_database_scope",
    "interests": "interests_database_scope",
}
_ROUTED_METHOD_LOOP_VARS: dict[str, str] = {
    "financials": "_financial_method_name",
    "interests": "_interests_method_name",
}
_DEFAULT_EXCLUDED_REL_PATHS = frozenset(
    {
        "research/storage_schema_meta.py",
        "research/repositories/empty_table_pruner.py",
        "scripts/prune_misplaced_empty_research_tables.py",
    }
)
_DEFAULT_EXCLUDED_DIR_PARTS = frozenset({"__pycache__", "schemas", "tests", "openspec"})
_BACKUP_EXTENSIONS = (".bak", ".db", ".sqlite", ".sqlite3")


@dataclass(frozen=True)
class BackupVerificationResult:
    """Outcome of Hard Gate 1 (verified online backup check)."""

    verified: bool
    reason: str
    backup_path: Optional[str] = None
    manifest_path: Optional[str] = None
    size_bytes: int = 0
    sha256: Optional[str] = None
    integrity_check: Optional[str] = None
    backup_timestamp: Optional[str] = None
    age_hours: Optional[float] = None


@dataclass(frozen=True)
class TablePruneDecision:
    """Per-table audit decision produced by the triple-gated pruner."""

    table_name: str
    action: str
    reason: str
    owner_domain: Optional[str] = None
    row_count: Optional[int] = None
    references: tuple[str, ...] = ()


@dataclass(frozen=True)
class PruneReport:
    """Structured result returned by :func:`prune_misplaced_empty_tables`."""

    db_path: str
    db_scope: str
    dry_run: bool
    status: str
    backup: BackupVerificationResult
    refused_reason: Optional[str] = None
    decisions: tuple[TablePruneDecision, ...] = field(default_factory=tuple)
    dropped_tables: tuple[str, ...] = field(default_factory=tuple)
    would_drop_tables: tuple[str, ...] = field(default_factory=tuple)
    refused_non_empty_tables: tuple[str, ...] = field(default_factory=tuple)
    refused_referenced_tables: tuple[str, ...] = field(default_factory=tuple)
    skipped_owned_tables: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, object]:
        """Serialize this report into a JSON-compatible dictionary."""
        return asdict(self)


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _strip_sql_comments(sql: str) -> str:
    return _SQL_COMMENT_LINE_RE.sub(" ", _SQL_COMMENT_BLOCK_RE.sub(" ", sql))


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _parse_iso_timestamp(value: object) -> Optional[datetime]:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip()
    raw = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def _docstring_node_ids(tree: ast.AST) -> set[int]:
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.body and isinstance(node.body[0], ast.Expr):
                val = node.body[0].value
                if isinstance(val, ast.Constant) and isinstance(val.value, str):
                    ids.add(id(val))
    return ids


def create_online_backup(
    db_path: str | Path,
    backup_dir: str | Path,
    *,
    now: Optional[datetime] = None,
) -> BackupVerificationResult:
    """Create a verified SQLite online backup plus JSON manifest inside ``backup_dir``."""
    source_path = Path(db_path).resolve()
    target_dir = Path(backup_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    moment = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    stamp = moment.strftime("%Y%m%dT%H%M%SZ")
    backup_path = target_dir / f"{source_path.name}.pre_prune.{stamp}.bak"
    suffix = 1
    while backup_path.exists():
        backup_path = target_dir / f"{source_path.name}.pre_prune.{stamp}.{suffix}.bak"
        suffix += 1

    with closing(open_readonly_connection(source_path, row_factory=None)) as src, closing(
        sqlite3.connect(str(backup_path))
    ) as dst:
        src.backup(dst)
        integrity = ",".join(str(r[0]) for r in dst.execute("PRAGMA integrity_check").fetchall())

    if integrity.lower() != "ok":
        backup_path.unlink(missing_ok=True)
        return BackupVerificationResult(False, f"backup integrity_check failed: {integrity}", str(backup_path), integrity_check=integrity)

    size_bytes = backup_path.stat().st_size
    digest = _sha256_file(backup_path)
    manifest_path = backup_path.with_suffix(backup_path.suffix + ".manifest.json")
    manifest_path.write_text(
        json.dumps(
            {
                "source_db": str(source_path),
                "backup_path": str(backup_path),
                "size_bytes": size_bytes,
                "sha256": digest,
                "integrity_check": integrity,
                "created_at": moment.isoformat(),
            },
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    return BackupVerificationResult(
        True, "ok", str(backup_path), str(manifest_path), size_bytes, digest, integrity, moment.isoformat(), 0.0
    )


def _find_candidate_backup_in_dir(db_path: Path, backup_dir: Path) -> tuple[Optional[Path], Optional[Path]]:
    """Locate the newest matching backup file (and optional manifest) in ``backup_dir``."""
    db_name, db_stem = db_path.name.lower(), db_path.stem.lower()
    manifests: list[tuple[float, Path, Path]] = []
    for manifest_file in sorted(backup_dir.glob("*.json")):
        if db_name not in manifest_file.name.lower() and db_stem not in manifest_file.name.lower():
            continue
        try:
            payload = json.loads(manifest_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        raw_path = payload.get("backup_path") or payload.get("path") if isinstance(payload, dict) else None
        if not raw_path:
            continue
        resolved = Path(str(raw_path))
        if not resolved.is_absolute():
            resolved = backup_dir / resolved
        ts = _parse_iso_timestamp(payload.get("verified_at") or payload.get("created_at"))
        manifests.append((ts.timestamp() if ts else manifest_file.stat().st_mtime, resolved, manifest_file))
    if manifests:
        manifests.sort(key=lambda item: item[0], reverse=True)
        return manifests[0][1], manifests[0][2]

    candidates = [
        (entry.stat().st_mtime, entry)
        for entry in backup_dir.iterdir()
        if entry.is_file()
        and any(entry.name.lower().endswith(ext) for ext in _BACKUP_EXTENSIONS)
        and (
            entry.name.lower().startswith(db_name)
            or entry.name.lower().startswith(f"{db_stem}.")
            or entry.name.lower().startswith(f"{db_stem}_")
        )
        and entry.resolve() != db_path.resolve()
    ]
    if not candidates:
        return None, None
    candidates.sort(key=lambda item: item[0], reverse=True)
    return candidates[0][1], None


def verify_backup_gate(
    db_path: str | Path,
    *,
    backup_path: Optional[str | Path] = None,
    backup_dir: Optional[str | Path] = None,
    manifest_path: Optional[str | Path] = None,
    max_backup_age_hours: float = DEFAULT_MAX_BACKUP_AGE_HOURS,
    now: Optional[datetime] = None,
) -> BackupVerificationResult:
    """Enforce Hard Gate 1: confirm a fresh, non-empty, integrity-verified online backup."""
    if max_backup_age_hours is None or float(max_backup_age_hours) <= 0:
        return BackupVerificationResult(False, f"invalid max_backup_age_hours={max_backup_age_hours!r}")

    target_db = Path(db_path).resolve()
    resolved_manifest = Path(manifest_path) if manifest_path else None
    resolved_backup = Path(backup_path) if backup_path else None
    expected_sha256: Optional[str] = None
    manifest_ts: Optional[datetime] = None

    if resolved_backup is None and resolved_manifest is None and backup_dir is not None:
        bdir = Path(backup_dir)
        if not bdir.is_dir():
            return BackupVerificationResult(False, f"backup_dir does not exist or is not a directory: {bdir}")
        resolved_backup, resolved_manifest = _find_candidate_backup_in_dir(target_db, bdir)

    m_str = str(resolved_manifest) if resolved_manifest else None
    if resolved_manifest is not None:
        if not resolved_manifest.is_file():
            return BackupVerificationResult(False, f"backup manifest not found: {resolved_manifest}", manifest_path=m_str)
        try:
            payload = json.loads(resolved_manifest.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            return BackupVerificationResult(False, f"backup manifest unreadable: {exc}", manifest_path=m_str)
        if not isinstance(payload, dict):
            return BackupVerificationResult(False, "backup manifest must be a JSON object", manifest_path=m_str)
        if resolved_backup is None and (payload.get("backup_path") or payload.get("path")):
            cand = Path(str(payload.get("backup_path") or payload.get("path")))
            resolved_backup = cand if cand.is_absolute() else resolved_manifest.parent / cand
        if isinstance(payload.get("sha256"), str) and payload["sha256"].strip():
            expected_sha256 = payload["sha256"].strip().lower()
        manifest_ts = _parse_iso_timestamp(payload.get("verified_at") or payload.get("created_at"))
        reported_integrity = payload.get("integrity_check")
        if reported_integrity is not None and str(reported_integrity).strip().lower() != "ok":
            return BackupVerificationResult(
                False,
                f"backup manifest integrity_check is not ok: {reported_integrity!r}",
                str(resolved_backup) if resolved_backup else None,
                m_str,
                integrity_check=str(reported_integrity),
            )

    if resolved_backup is None:
        return BackupVerificationResult(
            False, "no verified online backup provided (pass --backup-path, --backup-dir, or --manifest-path)"
        )
    b_str = str(resolved_backup)
    if not resolved_backup.is_file():
        return BackupVerificationResult(False, f"backup file does not exist: {resolved_backup}", b_str, m_str)
    if resolved_backup.resolve() == target_db:
        return BackupVerificationResult(False, "backup file must be distinct from the target database", b_str, m_str)

    size_bytes = resolved_backup.stat().st_size
    if size_bytes <= 0:
        return BackupVerificationResult(False, f"backup file is empty: {resolved_backup}", b_str, m_str, size_bytes)

    moment = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    backup_ts = manifest_ts or datetime.fromtimestamp(resolved_backup.stat().st_mtime, tz=timezone.utc)
    age_hours = (moment - backup_ts).total_seconds() / 3600.0
    if age_hours > float(max_backup_age_hours):
        return BackupVerificationResult(
            False,
            f"backup is stale ({age_hours:.2f}h old > max {float(max_backup_age_hours):.2f}h): {resolved_backup}",
            b_str, m_str, size_bytes, backup_timestamp=backup_ts.isoformat(), age_hours=round(age_hours, 4),
        )

    actual_sha256: Optional[str] = None
    if expected_sha256 is not None:
        actual_sha256 = _sha256_file(resolved_backup).lower()
        if actual_sha256 != expected_sha256:
            return BackupVerificationResult(
                False,
                f"backup sha256 mismatch: expected={expected_sha256} actual={actual_sha256}",
                b_str, m_str, size_bytes, actual_sha256, backup_timestamp=backup_ts.isoformat(), age_hours=round(age_hours, 4),
            )

    try:
        with closing(open_readonly_connection(resolved_backup, row_factory=None)) as bconn:
            integrity = ",".join(str(r[0]) for r in bconn.execute("PRAGMA integrity_check").fetchall())
    except sqlite3.Error as exc:
        return BackupVerificationResult(
            False, f"backup sqlite integrity_check failed to run: {exc}",
            b_str, m_str, size_bytes, actual_sha256, backup_timestamp=backup_ts.isoformat(), age_hours=round(age_hours, 4),
        )

    if integrity.lower() != "ok":
        return BackupVerificationResult(
            False, f"backup integrity_check returned {integrity!r}",
            b_str, m_str, size_bytes, actual_sha256, integrity, backup_ts.isoformat(), round(age_hours, 4),
        )
    return BackupVerificationResult(
        True, "ok", b_str, m_str, size_bytes, actual_sha256, integrity, backup_ts.isoformat(), round(age_hours, 4)
    )


def _find_in_db_references(conn: sqlite3.Connection, table_name: str) -> list[str]:
    """Return all other ``sqlite_master`` objects referencing ``table_name``."""
    pattern = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(table_name)}(?![A-Za-z0-9_])", re.IGNORECASE)
    rows = conn.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_master "
        "WHERE sql IS NOT NULL AND NOT (type = 'table' AND name = ?)",
        (table_name,),
    ).fetchall()
    refs = {
        f"sqlite_master:{row[0]}:{row[1]}"
        for row in rows
        if str(row[2] or "").lower() == table_name.lower() or pattern.search(_strip_sql_comments(str(row[3] or "")))
    }
    return sorted(refs)


def _extract_routed_methods(tree: ast.Module) -> dict[str, set[str]]:
    routed: dict[str, set[str]] = {domain: set() for domain in _ROUTED_METHOD_LOOP_VARS}
    for node in tree.body:
        if isinstance(node, ast.For) and isinstance(node.target, ast.Name):
            for domain, var_name in _ROUTED_METHOD_LOOP_VARS.items():
                if node.target.id == var_name and isinstance(node.iter, (ast.Tuple, ast.List)):
                    routed[domain].update(
                        elt.value for elt in node.iter.elts if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                    )
    return routed


def _with_item_scope(item: ast.withitem) -> Optional[str]:
    ctx = item.context_expr
    if not isinstance(ctx, ast.Call):
        return None
    name = ctx.func.attr if isinstance(ctx.func, ast.Attribute) else (ctx.func.id if isinstance(ctx.func, ast.Name) else None)
    return next((dom for dom, cm in _SCOPE_CONTEXT_MANAGERS.items() if name == cm), None)


def _collect_scoped_sql_strings(tree: ast.Module, target_scope: str, *, is_storage_file: bool) -> list[tuple[int, str]]:
    doc_ids = _docstring_node_ids(tree)
    routed = _extract_routed_methods(tree) if is_storage_file else {}
    secondary_methods = set().union(*routed.values()) if routed else set()
    target_domains = parse_db_scope_domains(target_scope)
    hits: list[tuple[int, str]] = []

    def _matches(active: tuple[str, ...]) -> bool:
        return ("research" in target_domains) if not active else any(s in target_domains for s in active)

    def _visit(node: ast.AST, active: tuple[str, ...]) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if is_storage_file and node.name in {"_create_tables", "_migrate_tables"}:
                return
            next_scopes = active
            if is_storage_file:
                matched = tuple(dom for dom, methods in routed.items() if node.name in methods)
                next_scopes = matched if matched else (() if node.name in secondary_methods else active)
            for stmt in node.body:
                _visit(stmt, next_scopes)
            return
        if isinstance(node, (ast.With, ast.AsyncWith)):
            cm_scopes = tuple(sc for item in node.items if (sc := _with_item_scope(item)) is not None)
            next_scopes = cm_scopes if cm_scopes else active
            for stmt in node.body:
                _visit(stmt, next_scopes)
            return
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if id(node) not in doc_ids and _matches(active) and _SQL_KEYWORD_RE.search(node.value):
                hits.append((getattr(node, "lineno", 0), node.value))
            return
        for child in ast.iter_child_nodes(node):
            _visit(child, active)

    _visit(tree, ())
    return hits


def _iter_explicit_scan_files(paths: Sequence[str | Path]) -> list[Path]:
    files: list[Path] = []
    for raw in paths:
        path = Path(raw)
        if path.is_file():
            files.append(path)
        elif path.is_dir():
            files.extend(
                child for child in sorted(path.rglob("*"))
                if "__pycache__" not in child.parts and child.is_file() and child.suffix in {".py", ".sql"}
            )
    return files


def _scan_code_references(
    table_names: Iterable[str],
    db_scope: str,
    *,
    reference_scan_paths: Optional[Sequence[str | Path]] = None,
    repo_root: Path = _REPO_ROOT,
) -> dict[str, list[str]]:
    """Scan Python/SQL files for active references to ``table_names`` within ``db_scope``."""
    targets = sorted(set(table_names))
    if not targets:
        return {}
    patterns = {n: re.compile(rf"(?<![A-Za-z0-9_]){re.escape(n)}(?![A-Za-z0-9_])", re.IGNORECASE) for n in targets}
    refs: dict[str, set[str]] = {n: set() for n in targets}

    if reference_scan_paths is not None:
        for path in _iter_explicit_scan_files(reference_scan_paths):
            try:
                content = path.read_text(encoding="utf-8")
            except OSError:
                continue
            if path.suffix == ".sql":
                cleaned = _strip_sql_comments(content)
                for name, pat in patterns.items():
                    if pat.search(cleaned):
                        refs[name].add(str(path))
                continue
            try:
                tree = ast.parse(content, filename=str(path))
            except SyntaxError:
                continue
            doc_ids = _docstring_node_ids(tree)
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in doc_ids:
                    for name, pat in patterns.items():
                        if pat.search(node.value):
                            refs[name].add(f"{path}:{getattr(node, 'lineno', 0)}")
        return {name: sorted(vals) for name, vals in refs.items()}

    research_dir = repo_root / "research"
    if not research_dir.is_dir():
        return {name: [] for name in targets}

    for path in sorted(research_dir.rglob("*.py")):
        if any(part in _DEFAULT_EXCLUDED_DIR_PARTS for part in path.parts):
            continue
        rel_path = path.relative_to(repo_root).as_posix() if path.is_relative_to(repo_root) else path.as_posix()
        if rel_path in _DEFAULT_EXCLUDED_REL_PATHS:
            continue
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError):
            continue
        for lineno, text in _collect_scoped_sql_strings(tree, db_scope, is_storage_file=(rel_path == "research/storage.py")):
            for name, pat in patterns.items():
                if pat.search(text):
                    refs[name].add(f"{rel_path}:{lineno}")
    return {name: sorted(vals) for name, vals in refs.items()}


def _is_protected_table(table_name: str, db_scope: str) -> bool:
    lower = table_name.strip().lower()
    return (
        lower.startswith("sqlite_")
        or lower == "schema_meta"
        or table_belongs_to_scope(lower, db_scope)
        or lower in expected_tables_for_scope(db_scope)
        or ("research" in parse_db_scope_domains(db_scope) and lower == RESEARCH_LEGACY_VIEW_NAME)
    )


def prune_misplaced_empty_tables(
    db_path: str | Path,
    db_scope: str,
    *,
    dry_run: bool = True,
    backup_path: Optional[str | Path] = None,
    backup_dir: Optional[str | Path] = None,
    manifest_path: Optional[str | Path] = None,
    max_backup_age_hours: float = DEFAULT_MAX_BACKUP_AGE_HOURS,
    tables: Optional[Sequence[str]] = None,
    reference_scan_paths: Optional[Sequence[str | Path]] = None,
    repo_root: Path = _REPO_ROOT,
    now: Optional[datetime] = None,
) -> PruneReport:
    """Audit (and when ``dry_run=False``, drop) misplaced empty tables in one research DB."""
    canonical = canonical_db_scope(db_scope)
    if canonical == "all":
        raise ValueError("prune_misplaced_empty_tables requires a single/partial db_scope (not 'all')")
    target_path = Path(db_path)
    if not target_path.is_file():
        raise FileNotFoundError(f"Target database does not exist: {target_path}")

    backup_result = verify_backup_gate(
        target_path,
        backup_path=backup_path,
        backup_dir=backup_dir,
        manifest_path=manifest_path,
        max_backup_age_hours=max_backup_age_hours,
        now=now,
    )
    if not backup_result.verified:
        logger.warning("[empty_table_pruner] Gate 1 FAILED for %s (scope=%s): %s", target_path, canonical, backup_result.reason)
        return PruneReport(
            str(target_path), canonical, dry_run, "refused_no_valid_backup", backup_result, backup_result.reason
        )

    requested = {n.strip().lower() for n in tables if n and n.strip()} if tables else None
    decisions: list[TablePruneDecision] = []
    skipped_owned: list[str] = []
    refused_non_empty: list[str] = []
    refused_referenced: list[str] = []
    eligible: list[str] = []

    with closing(open_readonly_connection(target_path, row_factory=None)) as ro_conn:
        all_tables = [
            str(r[0]) for r in ro_conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").fetchall()
        ]
        candidates: list[str] = []
        for table_name in all_tables:
            if _is_protected_table(table_name, canonical):
                skipped_owned.append(table_name)
                decisions.append(TablePruneDecision(table_name, "skipped_owned", "owned or protected table", table_domain(table_name)))
            elif requested is None or table_name.lower() in requested:
                candidates.append(table_name)

        code_refs = _scan_code_references(candidates, canonical, reference_scan_paths=reference_scan_paths, repo_root=repo_root)
        for table_name in candidates:
            owner = table_domain(table_name)
            row_count = int(ro_conn.execute(f"SELECT COUNT(*) FROM {_quote_ident(table_name)}").fetchone()[0])
            if row_count > 0:
                logger.warning("[empty_table_pruner] Gate 2 REFUSED non-empty table %s.%s (rows=%d)", canonical, table_name, row_count)
                refused_non_empty.append(table_name)
                decisions.append(TablePruneDecision(table_name, "refused_non_empty", f"table contains {row_count} row(s)", owner, row_count))
                continue
            combined_refs = tuple(sorted(set(_find_in_db_references(ro_conn, table_name) + code_refs.get(table_name, []))))
            if combined_refs:
                logger.warning("[empty_table_pruner] Gate 3 REFUSED referenced table %s.%s (refs=%s)", canonical, table_name, ", ".join(combined_refs[:5]))
                refused_referenced.append(table_name)
                decisions.append(TablePruneDecision(table_name, "refused_referenced", f"found {len(combined_refs)} active reference(s)", owner, 0, combined_refs))
                continue
            eligible.append(table_name)
            decisions.append(TablePruneDecision(table_name, "would_drop" if dry_run else "pending_drop", "passed all three gates", owner, 0))

    dropped: list[str] = []
    if not dry_run and eligible:
        with closing(open_sqlite_connection(target_path, row_factory=None, foreign_keys=True, wal=False)) as rw_conn:
            rw_conn.execute("BEGIN IMMEDIATE")
            try:
                final_decisions: list[TablePruneDecision] = []
                for item in decisions:
                    if item.action != "pending_drop":
                        final_decisions.append(item)
                        continue
                    live_count = int(rw_conn.execute(f"SELECT COUNT(*) FROM {_quote_ident(item.table_name)}").fetchone()[0])
                    if live_count > 0:
                        logger.warning("[empty_table_pruner] TOCTOU Gate 2 REFUSED %s.%s (rows=%d)", canonical, item.table_name, live_count)
                        refused_non_empty.append(item.table_name)
                        final_decisions.append(
                            TablePruneDecision(item.table_name, "refused_non_empty", f"became non-empty ({live_count} row(s))", item.owner_domain, live_count)
                        )
                        continue
                    rw_conn.execute(f"DROP TABLE {_quote_ident(item.table_name)}")
                    dropped.append(item.table_name)
                    final_decisions.append(TablePruneDecision(item.table_name, "dropped", "passed all three gates and dropped", item.owner_domain, 0))
                rw_conn.commit()
                decisions = final_decisions
            except Exception:
                rw_conn.rollback()
                raise

    return PruneReport(
        db_path=str(target_path),
        db_scope=canonical,
        dry_run=dry_run,
        status="dry_run_ok" if dry_run else "applied",
        backup=backup_result,
        decisions=tuple(decisions),
        dropped_tables=tuple(dropped),
        would_drop_tables=tuple(eligible) if dry_run else (),
        refused_non_empty_tables=tuple(sorted(set(refused_non_empty))),
        refused_referenced_tables=tuple(sorted(set(refused_referenced))),
        skipped_owned_tables=tuple(skipped_owned),
    )


__all__ = [
    "BackupVerificationResult",
    "DEFAULT_MAX_BACKUP_AGE_HOURS",
    "PruneReport",
    "TablePruneDecision",
    "create_online_backup",
    "prune_misplaced_empty_tables",
    "verify_backup_gate",
]
