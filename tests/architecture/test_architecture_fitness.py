"""Automated AST architecture fitness gates (Gates 1-4, ARCH-23).

All rules are anchored against ``tests/architecture/ratchet_baseline.json``
(HEAD=b9365521) and execute completely offline in a few seconds.
"""

from __future__ import annotations

import ast
import json
import re
from collections import Counter
from functools import lru_cache
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
BASELINE_PATH = Path(__file__).resolve().parent / "ratchet_baseline.json"
EXCEPTION_DOC_REF = "docs/development/system_architecture_refactoring_requirements.md §9.2"

# Matches filesystem-root /tmp paths while avoiding relative subpaths like
# "data/filings/announcements/tmp".
_HARDCODED_TMP_PATTERN = re.compile(r"(?<![A-Za-z0-9_.-])/tmp(?:/|$|\s|['\"])")


def _load_baseline() -> dict[str, Any]:
    return json.loads(BASELINE_PATH.read_text(encoding="utf-8"))


def _iter_production_files(baseline: dict[str, Any]) -> list[tuple[str, Path]]:
    roots = baseline["production_roots"]
    collected: list[tuple[str, Path]] = []
    for rel_name in roots["files"]:
        path = REPO_ROOT / rel_name
        if path.is_file():
            collected.append((rel_name, path))
    for dir_name in roots["directories"]:
        directory = REPO_ROOT / dir_name
        if not directory.is_dir():
            continue
        for path in sorted(directory.rglob("*.py")):
            if "__pycache__" in path.parts:
                continue
            rel_path = path.relative_to(REPO_ROOT).as_posix()
            collected.append((rel_path, path))
    return collected


@lru_cache(maxsize=1)
def _load_parsed_production_files() -> tuple[tuple[str, str, ast.Module], ...]:
    baseline = _load_baseline()
    parsed: list[tuple[str, str, ast.Module]] = []
    for rel_path, path in _iter_production_files(baseline):
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        parsed.append((rel_path, source, tree))
    return tuple(parsed)


def _iter_absolute_imports(tree: ast.AST) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            found.append((node.lineno, node.module))
    return found


def _docstring_node_ids(tree: ast.AST) -> set[int]:
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.body and isinstance(node.body[0], ast.Expr):
                val = node.body[0].value
                if isinstance(val, ast.Constant) and isinstance(val.value, str):
                    ids.add(id(val))
    return ids


def _validate_ratchet_exceptions(
    exceptions: list[dict[str, Any]],
    required_fields: list[str],
) -> tuple[dict[str, int], list[str]]:
    errors: list[str] = []
    overrides: dict[str, int] = {}
    for idx, entry in enumerate(exceptions):
        if not isinstance(entry, dict):
            errors.append(f"ratchet_exceptions[{idx}] must be an object")
            continue
        missing = [
            field
            for field in required_fields
            if field not in entry or entry[field] is None or entry[field] == ""
        ]
        if missing:
            errors.append(
                f"ratchet_exceptions[{idx}] missing required fields {missing} "
                f"(must synchronize with {EXCEPTION_DOC_REF})"
            )
            continue
        max_lines = entry["max_lines"]
        if not isinstance(max_lines, int) or isinstance(max_lines, bool) or max_lines <= 0:
            errors.append(
                f"ratchet_exceptions[{idx}] ({entry['file']}) has invalid max_lines={max_lines!r}"
            )
            continue
        target_file = str(entry["file"])
        if target_file in overrides:
            errors.append(f"Duplicate ratchet exception registered for {target_file}")
            continue
        overrides[target_file] = max_lines
    return overrides, errors


def _matches_forbidden_target(module: str, target: str) -> bool:
    return module == target or module.startswith(f"{target}.")


@pytest.mark.architecture
def test_gate1_no_new_production_imports_from_non_production_roots():
    """Gate 1: Block new production imports of scripts/, tests/, or openspec/."""
    baseline = _load_baseline()
    forbidden_roots = set(baseline["forbidden_external_import_roots"])
    allowlist_entries = baseline["scripts_import_allowlist"]

    # Permanently locked at zero reverse imports into scripts/.
    assert len(allowlist_entries) == 0, (
        f"scripts_import_allowlist must remain empty (0 entries), "
        f"got {len(allowlist_entries)}"
    )

    allowed_counts = Counter(
        (entry["file"], entry["module"]) for entry in allowlist_entries
    )
    seen_counts: Counter[tuple[str, str]] = Counter()
    violations: list[str] = []

    for rel_path, _source, tree in _load_parsed_production_files():
        for lineno, module in _iter_absolute_imports(tree):
            top = module.split(".")[0]
            if top not in forbidden_roots:
                continue
            key = (rel_path, module)
            if top == "scripts":
                seen_counts[key] += 1
                if seen_counts[key] <= allowed_counts.get(key, 0):
                    continue
            violations.append(f"{rel_path}:{lineno}: forbidden import '{module}'")

    assert not violations, (
        "Gate 1 failed — new production imports from scripts/tests/openspec detected:\n"
        + "\n".join(violations)
    )


@pytest.mark.architecture
def test_gate2_downward_layer_dependency_direction():
    """Gate 2: Block new reverse imports from lower layers into api/scheduler/main/task_manager."""
    baseline = _load_baseline()
    layer_cfg = baseline["layer_dependency_rules"]
    forbidden_by_layer: dict[str, list[str]] = layer_cfg["forbidden_targets_by_layer"]
    exemptions: dict[str, list[str]] = layer_cfg.get("intra_layer_exemptions", {})
    allowlist_entries: list[dict[str, Any]] = layer_cfg.get("allowlist", [])

    allowed_counts = Counter(
        (entry["file"], entry["module"]) for entry in allowlist_entries
    )
    seen_counts: Counter[tuple[str, str]] = Counter()
    violations: list[str] = []

    for rel_path, _source, tree in _load_parsed_production_files():
        layer = rel_path.split("/")[0] if "/" in rel_path else rel_path
        targets = forbidden_by_layer.get(layer)
        if not targets:
            continue
        exempt_prefixes = exemptions.get(layer, [])
        for lineno, module in _iter_absolute_imports(tree):
            for target in targets:
                if not _matches_forbidden_target(module, target):
                    continue
                if target == "utils.task_manager" and any(
                    rel_path.startswith(prefix) for prefix in exempt_prefixes
                ):
                    continue
                key = (rel_path, module)
                seen_counts[key] += 1
                if seen_counts[key] <= allowed_counts.get(key, 0):
                    continue
                violations.append(
                    f"[{layer}] {rel_path}:{lineno}: reverse import '{module}'"
                )

    assert not violations, (
        "Gate 2 failed — new downward layer dependency violations detected:\n"
        + "\n".join(violations)
    )


@pytest.mark.architecture
def test_gate3_ratchet_exception_registry_schema():
    """Gate 3a: Enforce structured §9.2 exception metadata schema."""
    baseline = _load_baseline()
    _, errors = _validate_ratchet_exceptions(
        baseline.get("ratchet_exceptions", []),
        baseline["exception_schema_required_fields"],
    )
    assert not errors, "Invalid ratchet_exceptions schema:\n" + "\n".join(errors)


@pytest.mark.architecture
def test_gate3_core_monolith_line_ratchet():
    """Gate 3b: Enforce shrink-only line ceilings for the 5 controlled monoliths."""
    baseline = _load_baseline()
    exceptions, schema_errors = _validate_ratchet_exceptions(
        baseline.get("ratchet_exceptions", []),
        baseline["exception_schema_required_fields"],
    )
    assert not schema_errors, "Invalid ratchet_exceptions schema:\n" + "\n".join(schema_errors)

    violations: list[str] = []
    for rel_path, base_ceiling in baseline["controlled_monolith_max_lines"].items():
        path = REPO_ROOT / rel_path
        assert path.is_file(), f"Controlled monolith missing: {rel_path}"
        current_lines = len(path.read_text(encoding="utf-8").splitlines())
        effective_ceiling = exceptions.get(rel_path, base_ceiling)
        if current_lines > effective_ceiling:
            violations.append(
                f"{rel_path}: {current_lines} lines exceeds ceiling {effective_ceiling} "
                f"(baseline {base_ceiling}); register a temporary exception in "
                f"{BASELINE_PATH.relative_to(REPO_ROOT).as_posix()} and {EXCEPTION_DOC_REF}"
            )

    assert not violations, (
        "Gate 3 failed — controlled monolith line ratchet exceeded:\n"
        + "\n".join(violations)
    )


@pytest.mark.architecture
def test_gate3_new_production_file_size_limit():
    """Gate 3c: Enforce <=1,500 lines on new files and shrink-only ceilings on existing large files."""
    baseline = _load_baseline()
    default_limit = int(baseline["new_production_file_max_lines"])
    existing_large: dict[str, int] = baseline["existing_large_file_max_lines"]
    exceptions, schema_errors = _validate_ratchet_exceptions(
        baseline.get("ratchet_exceptions", []),
        baseline["exception_schema_required_fields"],
    )
    assert not schema_errors, "Invalid ratchet_exceptions schema:\n" + "\n".join(schema_errors)

    violations: list[str] = []
    for rel_path, source, _tree in _load_parsed_production_files():
        current_lines = len(source.splitlines())
        if rel_path in exceptions:
            ceiling = exceptions[rel_path]
        elif rel_path in existing_large:
            ceiling = existing_large[rel_path]
        else:
            ceiling = default_limit
        if current_lines > ceiling:
            kind = "existing large file ratchet" if rel_path in existing_large else "new-file ceiling"
            violations.append(
                f"{rel_path}: {current_lines} lines exceeds {kind} {ceiling}; "
                f"split module or register an exception in {EXCEPTION_DOC_REF}"
            )

    assert not violations, (
        "Gate 3 failed — production file size limit exceeded:\n"
        + "\n".join(violations)
    )


@pytest.mark.architecture
def test_gate4_no_hardcoded_tmp_paths_in_production():
    """Gate 4a: Enforce zero executable /tmp path literals in production code."""
    baseline = _load_baseline()
    violations: list[str] = []

    for rel_path, _source, tree in _load_parsed_production_files():
        doc_ids = _docstring_node_ids(tree)
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
                continue
            if id(node) in doc_ids:
                continue
            if _HARDCODED_TMP_PATTERN.search(node.value):
                snippet = node.value.replace("\n", "\\n")[:120]
                violations.append(f"{rel_path}:{node.lineno}: {snippet!r}")

    assert not violations, (
        "Gate 4a failed — hardcoded /tmp path literal(s) detected in production code:\n"
        + "\n".join(violations)
    )


@pytest.mark.architecture
def test_gate4_no_bare_except_in_production():
    """Gate 4b: Enforce zero bare except: handlers in production code."""
    baseline = _load_baseline()
    violations: list[str] = []

    for rel_path, _source, tree in _load_parsed_production_files():
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler) and node.type is None:
                violations.append(f"{rel_path}:{node.lineno}: bare except:")

    assert not violations, (
        "Gate 4b failed — bare except: handler(s) detected in production code:\n"
        + "\n".join(violations)
    )


LEGACY_SHADOW_SYNC_JOBS = frozenset(
    {
        "industry_shadow_sync",
        "financial_summary_shadow_sync",
        "shareholder_shadow_sync",
        "financial_statements_shadow_sync",
    }
)


@pytest.mark.architecture
def test_gate_no_new_shadow_sync_jobs_and_valid_sync_mode_metadata():
    """ARCH-25: Freeze legacy *_shadow_sync IDs and enforce canonical SyncMode metadata."""
    from utils.sync_contracts import SyncMode

    scheduler_path = REPO_ROOT / "config" / "05_scheduler.json"
    jobs = json.loads(scheduler_path.read_text(encoding="utf-8"))["scheduler_config"]["jobs"]

    shadow_jobs = {job_id for job_id in jobs if job_id.endswith("_shadow_sync")}
    unexpected_shadow_jobs = sorted(shadow_jobs - LEGACY_SHADOW_SYNC_JOBS)
    assert not unexpected_shadow_jobs, (
        "New *_shadow_sync job IDs are prohibited; use canonical domain names with SyncMode: "
        f"{unexpected_shadow_jobs}"
    )

    missing_or_invalid: list[str] = []
    for job_id in sorted(LEGACY_SHADOW_SYNC_JOBS & shadow_jobs):
        raw_mode = jobs[job_id].get("sync_mode")
        try:
            SyncMode.parse(raw_mode)
        except ValueError as exc:
            missing_or_invalid.append(f"{job_id}: {exc}")

    for job_id, job_data in sorted(jobs.items()):
        if isinstance(job_data, dict) and job_data.get("sync_mode") is not None:
            try:
                SyncMode.parse(job_data["sync_mode"])
            except ValueError as exc:
                missing_or_invalid.append(f"{job_id}: {exc}")

    assert not missing_or_invalid, (
        "Invalid or missing canonical sync_mode metadata in config/05_scheduler.json:\n"
        + "\n".join(missing_or_invalid)
    )


@pytest.mark.architecture
def test_gate_no_subprocess_script_bypass_in_task_manager_handlers():
    """ARCH-05: Forbid subprocess script bypasses and _run_script in Telegram handlers."""
    handlers_path = REPO_ROOT / "utils" / "task_manager" / "handlers.py"
    source = handlers_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(handlers_path))

    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "_run_script":
            violations.append(f"handlers.py:{node.lineno}: forbidden helper def _run_script")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "subprocess" or alias.name.startswith("subprocess."):
                    violations.append(f"handlers.py:{node.lineno}: forbidden import '{alias.name}'")
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            if node.module == "subprocess" or node.module.startswith("subprocess."):
                violations.append(f"handlers.py:{node.lineno}: forbidden import from '{node.module}'")
        elif isinstance(node, ast.Attribute) and node.attr in (
            "create_subprocess_exec",
            "create_subprocess_shell",
        ):
            violations.append(f"handlers.py:{node.lineno}: forbidden call '.{node.attr}'")
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if isinstance(node.func.value, ast.Name) and node.func.value.id == "subprocess":
                violations.append(
                    f"handlers.py:{node.lineno}: forbidden call 'subprocess.{node.func.attr}'"
                )

    assert not violations, (
        "Telegram handlers must dispatch through managed scheduler/service paths "
        "with zero subprocess script bypasses:\n" + "\n".join(violations)
    )


_DATA_MANAGER_BASELINE_LINES_B9365521 = 38776
_DATA_MANAGER_FACADE_GLUE_ALLOWLIST = frozenset(
    {
        # Lifecycle & storage initialization glue
        "__init__",
        "close",
        "get_system_status",
        "_initialize_futures_storage",
        "_initialize_fx_storage",
        "_initialize_special_commodity_storage",
        # Service factory & override-wiring glue
        "_dm_overrides",
        "_sync_announcement_state_in",
        "_sync_announcement_state_out",
        "industry_read_service",
        "financial_read_service",
        "company_and_analytics_read_service",
        "corporate_action_resolution_service",
        "corporate_action_observation_service",
        "_build_official_announcement_acquisition_service",
        "_min_member_llm_requests_per_minute",
        # Retained compact quote helpers (non-domain-orchestration)
        "_improve_data_quality",
        "_patch_integrity_sample",
        "_sum_exchange_stat",
    }
)


@pytest.mark.architecture
def test_gate_data_manager_thin_facade_no_business_loops():
    """ARCH-10: Keep DataManager as a slim forwarding facade (>=80% smaller, no business loops)."""
    dm_path = REPO_ROOT / "data_manager.py"
    source = dm_path.read_text(encoding="utf-8")
    current_lines = len(source.splitlines())
    reduction_pct = (1.0 - current_lines / _DATA_MANAGER_BASELINE_LINES_B9365521) * 100.0
    assert current_lines <= 5500, (
        f"data_manager.py has {current_lines} lines (must stay <= 5500 as thin facade)"
    )
    assert reduction_pct >= 80.0, (
        f"data_manager.py reduced {reduction_pct:.2f}% from b9365521 "
        f"({_DATA_MANAGER_BASELINE_LINES_B9365521} lines); must stay >= 80%"
    )

    tree = ast.parse(source, filename=str(dm_path))
    dm_cls = next(
        node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "DataManager"
    )
    violations: list[str] = []
    method_nodes: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {}
    for node in dm_cls.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        method_nodes[node.name] = node
        if node.name in _DATA_MANAGER_FACADE_GLUE_ALLOWLIST:
            continue
        length = (node.end_lineno or node.lineno) - node.lineno + 1
        has_loop = any(
            isinstance(sub, (ast.For, ast.AsyncFor, ast.While)) for sub in ast.walk(node)
        )
        if length > 30:
            violations.append(f"DataManager.{node.name}: {length}L exceeds 30L thin-facade cap")
        if has_loop:
            violations.append(f"DataManager.{node.name}: contains forbidden for/while business loop")

    sunset_registry: dict[str, tuple[str, ...]] = {}
    for node in tree.body:
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "COMPAT_SUNSET_REGISTRY"
        ):
            sunset_registry = ast.literal_eval(node.value)
    assert sunset_registry, "COMPAT_SUNSET_REGISTRY must be defined in data_manager.py"
    for svc_name, methods in sunset_registry.items():
        for mname in methods:
            mnode = method_nodes.get(mname)
            if mnode is None:
                violations.append(f"COMPAT_SUNSET_REGISTRY[{svc_name}] missing method {mname}")
                continue
            mlen = (mnode.end_lineno or mnode.lineno) - mnode.lineno + 1
            if mlen > 15:
                violations.append(
                    f"COMPAT_SUNSET_REGISTRY[{svc_name}].{mname}: {mlen}L exceeds 15L forwarder cap"
                )

    assert not violations, (
        "Gate ARCH-10 failed — DataManager thin-facade violation(s):\n" + "\n".join(violations)
    )


_COMPANY_PROFILE_MONOLITH_IMPORT_ALLOWLIST: dict[str, Counter[str]] = {
    "data_manager.py": Counter({"research.company_profile.work_infra": 1}),
    "scheduler/tasks.py": Counter(
        {
            "research.company_profile.operations": 1,
            "research.company_profile.task_entry": 1,
            "research.company_profile.batch_service": 1,
        }
    ),
    "api/routes.py": Counter(),
}


@pytest.mark.architecture
def test_gate_company_profile_phase2_no_monolith_backflow():
    """ARCH-17: Enforce Phase 2 company-profile isolation and <=1,500L module cap."""
    violations: list[str] = []

    # 1. All research/company_profile/*.py modules must stay <= 1,500 lines and have
    # zero legacy business_profile_* module filenames.
    cp_dir = REPO_ROOT / "research" / "company_profile"
    assert cp_dir.is_dir(), "research/company_profile directory missing"
    for path in sorted(cp_dir.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        rel = path.relative_to(REPO_ROOT).as_posix()
        if path.name.startswith("business_profile"):
            violations.append(f"Legacy business_profile module forbidden: {rel}")
        line_count = len(path.read_text(encoding="utf-8").splitlines())
        if line_count > 1500:
            violations.append(f"{rel}: {line_count}L exceeds 1500L ARCH-17 module cap")

    # 2. Prohibit new company_profile business imports backflowing into core monoliths.
    for rel_path, allowed in _COMPANY_PROFILE_MONOLITH_IMPORT_ALLOWLIST.items():
        path = REPO_ROOT / rel_path
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        seen: Counter[str] = Counter()
        for lineno, module in _iter_absolute_imports(tree):
            if module == "research.company_profile" or module.startswith("research.company_profile."):
                seen[module] += 1
                if seen[module] > allowed.get(module, 0):
                    violations.append(
                        f"{rel_path}:{lineno}: unauthorized company_profile backflow import '{module}' "
                        "(Phase 2 capabilities must live in research/company_profile/ and api/company_profile_routes.py)"
                    )

    assert not violations, (
        "Gate ARCH-17 failed — company-profile Phase 2 guardrail violation(s):\n"
        + "\n".join(violations)
    )


_HARDCODED_DB_PATH_PATTERN = re.compile(r"(?:^|[/\\'\"\s])data/[A-Za-z0-9_./-]*\.db\b")
_DB_SCHEMA_DEFAULT_FILES = frozenset({"config/schemas/data_sources.py"})
_STOCK_CODE_LITERAL_PATTERN = re.compile(r"\b[036]\d{5}\.(?:SH|SZ|BJ)\b")
# Explicitly registered non-logic example/evaluation/audit literals pending domain config migration.
_STOCK_CODE_ALLOWED_FILES = frozenset(
    {
        "config/schemas/policies.py",
        "main.py",
        "research/company_profile/operator_closure.py",
        "research/document_processing/pdf/evaluation.py",
        "research/financial_l1_full_import.py",
        "research/financial_local_core_audit.py",
        "research/financial_local_core_dryrun.py",
        "research/financial_sse_official_batches.py",
    }
)


@pytest.mark.architecture
def test_gate_no_hardcoded_db_paths_in_production():
    """Stage 3B Gate: Zero executable data/*.db path literals outside schema defaults."""
    violations: list[str] = []
    for rel_path, _source, tree in _load_parsed_production_files():
        if rel_path in _DB_SCHEMA_DEFAULT_FILES:
            continue
        doc_ids = _docstring_node_ids(tree)
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
                continue
            if id(node) in doc_ids:
                continue
            if _HARDCODED_DB_PATH_PATTERN.search(node.value):
                snippet = node.value.replace("\n", "\\n")[:120]
                violations.append(f"{rel_path}:{node.lineno}: {snippet!r}")

    assert not violations, (
        "Hardcoded data/*.db path literal(s) detected in production code "
        "(use config_manager.get_database_path(<domain>) or AppSettings.database):\n"
        + "\n".join(violations)
    )


@pytest.mark.architecture
def test_gate_no_stock_code_special_cases_in_production():
    """Stage 3B Gate: Zero hardcoded stock code special-case literals in core production modules."""
    violations: list[str] = []
    for rel_path, _source, tree in _load_parsed_production_files():
        if rel_path in _STOCK_CODE_ALLOWED_FILES:
            continue
        doc_ids = _docstring_node_ids(tree)
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
                continue
            if id(node) in doc_ids:
                continue
            match = _STOCK_CODE_LITERAL_PATTERN.search(node.value)
            if match:
                snippet = node.value.replace("\n", "\\n")[:120]
                violations.append(f"{rel_path}:{node.lineno}: {match.group(0)} in {snippet!r}")

    assert not violations, (
        "Hardcoded stock-code special-case literal(s) detected in production code "
        "(move rules/benchmarks/probes to config/*.json):\n"
        + "\n".join(violations)
    )


@pytest.mark.architecture
def test_gate_framework_skeletons_zero_business_special_cases():
    """Stage 3B Gate: Framework skeletons contain zero company-profile/business path special cases."""
    violations: list[str] = []

    main_path = REPO_ROOT / "main.py"
    main_tree = ast.parse(main_path.read_text(encoding="utf-8"), filename="main.py")
    for node in ast.walk(main_tree):
        if isinstance(node, ast.arg) and node.arg == "company_profile_only":
            violations.append(f"main.py:{node.lineno}: forbidden arg 'company_profile_only'")
        elif isinstance(node, ast.Name) and node.id == "company_profile_only":
            violations.append(f"main.py:{node.lineno}: forbidden name 'company_profile_only'")
        elif isinstance(node, ast.keyword) and node.arg == "company_profile_only":
            violations.append(f"main.py:{node.lineno}: forbidden keyword 'company_profile_only'")
        elif isinstance(node, ast.Constant) and node.value == "company_profile_only":
            violations.append(f"main.py:{node.lineno}: forbidden literal 'company_profile_only'")

    for rel_path in ("api/app.py", "api/middleware.py"):
        path = REPO_ROOT / rel_path
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=rel_path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                val = node.value
                if val in {"annual-report", "business-profile"} or any(
                    frag in val for frag in ("/annual-report", "/business-profile", "/commodity-exposures")
                ):
                    violations.append(f"{rel_path}:{node.lineno}: forbidden business path literal {val!r}")

    sched_path = REPO_ROOT / "scheduler" / "scheduler.py"
    sched_tree = ast.parse(sched_path.read_text(encoding="utf-8"), filename="scheduler/scheduler.py")
    for lineno, module in _iter_absolute_imports(sched_tree):
        if "research.company_profile" in module or "operator_closure" in module:
            violations.append(f"scheduler/scheduler.py:{lineno}: forbidden import '{module}'")

    assert not violations, (
        "Framework skeleton purity violation(s) detected:\n" + "\n".join(violations)
    )


_DYNAMIC_SQL_IDENT_CLAUSE_RE = re.compile(
    r"\b(?:FROM|INTO|UPDATE|TABLE(?:\s+IF\s+(?:NOT\s+)?EXISTS)?|JOIN|ATTACH\s+DATABASE\s+\?\s+AS)\s+[\"'\[]?\{([^}]+)\}"
    r"|\bPRAGMA\s+\w+\s*\(\s*['\"]?\{([^}]+)\}",
    re.IGNORECASE,
)
_DYNAMIC_SQL_RAW_VAR_RE = re.compile(r"\b(?:request\.|params\.|query_params|user_input)\b")
_DYNAMIC_SQL_UPPER_CONST_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")

# Audited pre-existing internal dynamic SQL identifier sites (ARCH-22, Stage 4B).
# Each entry maps rel_path -> (frozen allowed expressions, explicit safety justification).
# Adding any NEW unguarded identifier interpolation or raw request variable fails immediately.
_DYNAMIC_SQL_AUDITED_SITES: dict[str, tuple[frozenset[str], str]] = {
    "database/connection.py": (
        frozenset({"index_name", "table_name"}),
        "Internal SQLite schema migration loops over additive_columns dict and sqlite index_list rows (quote-escaped).",
    ),
    "research/announcement_assets/schema_store.py": (
        frozenset({"table"}),
        "Internal DDL migration helpers iterating OBSOLETE_TABLES / OBSOLETE_COLUMNS module constants.",
    ),
    "research/backtest_data/corporate_action_projection.py": (
        frozenset({"table"}),
        "Internal _fetch_optional checks sqlite_master table existence; callers pass static table names.",
    ),
    "research/backtest_data/probes.py": (
        frozenset({"table"}),
        "Read-only schema probe validates table.replace('_', '').isalnum() and sqlite_master existence.",
    ),
    "research/backtest_data/quote_store.py": (
        frozenset({"table"}),
        "Readiness count loops over a closed local 4-table tuple literal.",
    ),
    "research/change_watermarks.py": (
        frozenset({"table_name"}),
        "ensure_row_version_column validates table_name.replace('_', '').isalnum() before PRAGMA/ALTER.",
    ),
    "research/financial_available_date_backfill.py": (
        frozenset({"table_name"}),
        "Backfill loop filters table_name from closed CORE_FACT_TABLES constant intersected with sqlite_master.",
    ),
    "research/industry_standard_operations.py": (
        frozenset({"table"}),
        "Row-count helper iterates closed INDUSTRY_STANDARD_TABLES constant.",
    ),
    "research/migrations/announcement_legacy_cleanup.py": (
        frozenset({"table_name"}),
        "Legacy cleanup helper iterates closed (LEGACY_STATE_TABLE, LEGACY_AUDIT_TABLE) tuple.",
    ),
    "research/repositories/financial_tier_repository.py": (
        frozenset({"source_table", "table_name", "target_table"}),
        "Tier repository validates all table names via _assert_financial_table_name() against closed sets.",
    ),
    "research/repositories/financial_write_repository.py": (
        frozenset(
            {
                "table_name",
                ".format():_INDICATOR_UPSERT_SQL_TEMPLATE.format(table_name=table_name)",
            }
        ),
        "Write repository maps tier literal or asserts table_name via _assert_financial_table_name() against closed sets.",
    ),
    "research/repositories/industry_repository.py": (
        frozenset({"table"}),
        "Delete helper iterates a closed local list of industry table literals.",
    ),
    "research/repositories/research_core_repository.py": (
        frozenset({"table_name"}),
        "Metadata summary helpers validate table_name against explicit allowed_tables sets.",
    ),
    "research/repositories/schemas/common.py": (
        frozenset({"table_name"}),
        "Internal DDL schema migration helpers called exclusively with internal table literal names.",
    ),
    "research/repositories/schemas/research_schema.py": (
        frozenset({"table_name"}),
        "Schema migration loops over closed _BITEMPORAL_TABLES module constant.",
    ),
    "research/storage.py": (
        frozenset({"self.quotes_db_alias", "table_name"}),
        "Domain table drops iterate closed table-name sets; ATTACH alias uses internal quotes_db_alias.",
    ),
}


def _extract_dynamic_sql_template(source: str, arg: ast.expr) -> tuple[str | None, str | None]:
    """Return (kind, reconstructed_template) if arg is dynamic SQL string formatting."""
    if isinstance(arg, ast.JoinedStr):
        parts: list[str] = []
        for value in arg.values:
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                parts.append(value.value)
            elif isinstance(value, ast.FormattedValue):
                expr_src = (ast.get_source_segment(source, value.value) or "").strip()
                parts.append("{" + expr_src + "}")
        return "f-string", "".join(parts)
    if isinstance(arg, ast.BinOp) and isinstance(arg.op, ast.Mod):
        return "%-format", (ast.get_source_segment(source, arg) or "").strip()
    if (
        isinstance(arg, ast.Call)
        and isinstance(arg.func, ast.Attribute)
        and arg.func.attr == "format"
    ):
        return ".format()", (ast.get_source_segment(source, arg) or "").strip()
    return None, None


@pytest.mark.architecture
def test_gate_dynamic_sql_identifiers_whitelisted():
    """Stage 4B Gate (ARCH-22): Enforce whitelisted/safe dynamic SQL identifiers in production."""
    for rel_path, (allowed_exprs, justification) in _DYNAMIC_SQL_AUDITED_SITES.items():
        assert allowed_exprs, f"Empty audited SQL expression set for {rel_path}"
        assert justification.strip(), f"Missing justification for audited SQL file {rel_path}"

    violations: list[str] = []
    for rel_path, source, tree in _load_parsed_production_files():
        audited_entry = _DYNAMIC_SQL_AUDITED_SITES.get(rel_path)
        allowed_exprs = audited_entry[0] if audited_entry else frozenset()

        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and node.args):
                continue
            is_sql_call = (
                isinstance(node.func, ast.Attribute)
                and node.func.attr in ("execute", "executemany", "text")
            ) or (isinstance(node.func, ast.Name) and node.func.id == "text")
            if not is_sql_call:
                continue

            kind, tmpl = _extract_dynamic_sql_template(source, node.args[0])
            if kind is None or tmpl is None:
                continue

            if _DYNAMIC_SQL_RAW_VAR_RE.search(tmpl):
                snippet = tmpl.replace("\n", " ")[:140]
                violations.append(
                    f"{rel_path}:{node.lineno}: raw external/request variable in dynamic SQL: {snippet!r}"
                )
                continue

            if kind in ("%-format", ".format()"):
                key = f"{kind}:{tmpl}"
                if key not in allowed_exprs:
                    violations.append(
                        f"{rel_path}:{node.lineno}: unaudited {kind} dynamic SQL: {tmpl[:140]!r}"
                    )
                continue

            for match in _DYNAMIC_SQL_IDENT_CLAUSE_RE.finditer(tmpl):
                expr = (match.group(1) or match.group(2)).strip()
                if expr.startswith("_quote_ident(") and expr.endswith(")"):
                    continue
                if _DYNAMIC_SQL_UPPER_CONST_RE.fullmatch(expr):
                    continue
                if expr not in allowed_exprs:
                    violations.append(
                        f"{rel_path}:{node.lineno}: unguarded dynamic SQL identifier {{{expr}}}"
                    )

    assert not violations, (
        "Stage 4B dynamic SQL whitelist gate failed (ARCH-22):\n" + "\n".join(violations)
    )
