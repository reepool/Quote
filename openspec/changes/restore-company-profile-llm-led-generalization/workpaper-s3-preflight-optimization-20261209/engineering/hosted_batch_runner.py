"""6.HK2 / S3 scalable hosted batch runner (concurrency 1-12, staggered launch, bounded PDF preparse, v5 policy).

Evolves 6.HJ's `hosted_s2_runner.py` for S3 (100 companies) and full-market scaling while
reusing the unchanged 6.HB finite systemd user-service operator (`hosted_execution.py`) and
the single authoritative `company_profile_common_core` TaskService owner
(`research.company_profile.task_entry.execute_configured_task`). Never creates a parallel
business loop, never copies secrets, and never authorizes execution during `preparse`,
`seal`, or `inspect`.

Subcommands:
  preparse Bounded parallel local PDF native extraction (ProcessPoolExecutor, --pdf-workers 4)
  seal     Create an exclusive code+config+native+plan snapshot under QuoteBak
  inspect  Offline-verify sealed snapshot, v2/v5 plans, route fingerprints, native caches & bindings
  start    Launch hosted dispatch via hosted_execution.py (--max-in-flight, --launch-stagger-seconds)
  dispatch Internal group supervisor with staggered launches, throttled status.json & early stop
  leaf     Internal single-company worker calling the original TaskService once
"""
from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import fcntl
import gzip
import hashlib
import importlib.util
import itertools
import json
import os
import shutil
import socket
import sqlite3
import ssl
import sys
import tempfile
import time
import types
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

REPO = Path("/home/python/Quote")
HERE = Path(__file__).resolve().parent
CARD = HERE.parent
CHANGE = CARD.parent
BAK = REPO / "data/QuoteBak"

HB_REL = Path(
    "openspec/changes/restore-company-profile-llm-led-generalization"
    "/workpaper-hosted-saved-follow-up-20261207/engineering/hosted_execution.py"
)
RUNNER_REL = Path(
    "openspec/changes/restore-company-profile-llm-led-generalization"
    "/workpaper-s3-preflight-optimization-20261209/engineering/hosted_batch_runner.py"
)
APP_ROOT = HERE.parents[4]

ALLOWED_HOSTS = frozenset({"scorpio.reepool.com", "api.deepseek.com", "open.bigmodel.cn"})
COMPLETE_REVIEW_STATUSES = frozenset({"completed", "completed_with_open_findings"})
BAD_FOLLOW_UP_STATES = frozenset({"failed", "incomplete", "paused", "unknown", "blocked", "stopped"})

MAX_ALLOWED_IN_FLIGHT = 12
MAX_ALLOWED_PDF_WORKERS = 8
DEFAULT_LAUNCH_STAGGER_SECONDS = 5.0
DEFAULT_STATUS_THROTTLE_SECONDS = 5.0

V5_METRIC_FORMAT_POLICY = "source_metric_unparsed_value_null.v5.exact-decimal-and-unit-spelling"

REQUIRED_POLICIES: dict[str, Any] = {
    "section_guide_version": "company_profile_section_guide.2026-12-06.focused-review.v11",
    "workpaper_review_policy": "company_profile_workpaper_review.v19.focused-source-review",
    "workpaper_semantic_boundary_policy": "company_profile_semantic_boundary.v2",
    "workpaper_metric_format_policy": V5_METRIC_FORMAT_POLICY,
    "review_owner_binding_policy": "unique_existing_fact_id_and_review_local_additions.v2",
    "focused_review_shard_size": 10,
    "subject_scope_limits": True,
    "source_gap_follow_up": True,
    "high_output_compact_mode": True,
}

COMPANY_BUDGET: dict[str, Any] = {
    "seconds": 18000.0,
    "tokens": 15000000,
    "physical_requests": 35,
    "recoveries": 8,
    "logical_seconds": 2700.0,
    "priced_cost_cny": "10",
    "billing_mode": "development_unpriced",
    "max_per_logical_request": 1,
}

SEAL_PREFIXES = (
    "company-profile-6hk-",
    "company-profile-6hl-",
    "company-profile-s3-",
)

NETWORK_ATTEMPTS: list[str] = []


def offline_audit_hook(event: str, _args: Any) -> None:
    if event in {"socket.getaddrinfo", "socket.connect", "socket.connect_ex", "socket.sendto"}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError(f"Offline check forbids network: {event}")


def verify_environment() -> None:
    if not os.path.ismount(BAK) or not os.access(BAK, os.W_OK):
        raise ValueError("QuoteBak must be mounted and writable")
    for key in ("TMPDIR", "TMP", "TEMP", "SQLITE_TMPDIR"):
        if Path(os.environ.get(key, "")).resolve() != BAK.resolve():
            raise ValueError(f"Source scripts/quote_dev_env.sh first ({key} mismatch)")


def sha256_file(path: str | Path) -> str:
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_json(path: str | Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def load_module(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load module {name} from {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def hb_operator(app_root: Path | None = None) -> Any:
    base = app_root or APP_ROOT
    return load_module("unchanged_hb_host", base / HB_REL)


def write_json(path: Path, value: dict[str, Any], *, once: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    prefix = ".publish-" if once else ".atomic-"
    fd, tmp_name = tempfile.mkstemp(prefix=prefix, dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        if once:
            os.link(tmp_name, path)
        else:
            os.replace(tmp_name, path)
        dir_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def default_group_budget(company_count: int, *, max_in_flight: int = 8) -> dict[str, Any]:
    if company_count < 1:
        raise ValueError("company_count must be positive")
    if not (1 <= max_in_flight <= MAX_ALLOWED_IN_FLIGHT):
        raise ValueError(f"max_in_flight must be 1..{MAX_ALLOWED_IN_FLIGHT}")
    return {
        "companies": company_count,
        "seconds": max(108000, int(company_count * 2400)),
        "tokens": company_count * COMPANY_BUDGET["tokens"],
        "physical_requests": company_count * COMPANY_BUDGET["physical_requests"],
        "recoveries": company_count * COMPANY_BUDGET["recoveries"],
        "max_in_flight": max_in_flight,
        "max_failures_before_stop": max(2, min(5, company_count // 20 + 2)),
        "successor_paid_entries": 0,
    }


def validate_seal_root(path: str | Path) -> Path:
    root = Path(path).resolve(strict=True)
    if root.parent != BAK or not root.name.startswith(SEAL_PREFIXES):
        raise ValueError(
            f"Seal root must be an immediate directory under QuoteBak with prefix in {SEAL_PREFIXES}"
        )
    if root.stat().st_mode & 0o077:
        raise ValueError(f"Seal root must be private (0700): {root}")
    return root


def collect_app_identities(repo_root: Path = REPO) -> dict[str, str]:
    files = sorted(
        p for folder in ("research", "utils") for p in (repo_root / folder).rglob("*.py")
    )
    files += [
        repo_root / "config/13_llm.json",
        repo_root / "scripts/quote_dev_env.sh",
        repo_root / HB_REL,
        repo_root / RUNNER_REL,
    ]
    return {str(p.relative_to(repo_root)): sha256_file(p) for p in files}


def bootstrap_sealed_app(app_root: Path, runtime_root: Path) -> None:
    app_str = str(app_root)
    sys.path[:] = [app_str] + [p for p in sys.path if p != app_str]
    os.chdir(app_root)
    os.environ["QUOTE_DEV_LOG_DIR"] = str(runtime_root / "logs")
    for mod_name in list(sys.modules):
        if mod_name in {"research", "utils"} or mod_name.startswith(("research.", "utils.")):
            del sys.modules[mod_name]
    for name in ("research", "research.company_profile", "research.providers", "utils"):
        mod = types.ModuleType(name)
        mod.__path__ = [str(app_root.joinpath(*name.split(".")))]
        sys.modules[name] = mod
    from utils import logging_manager

    logging_manager.LoggingManager().configure(
        logging_manager.LogConfig(enable_console=False, enable_file=False)
    )
    for name in dir(logging_manager):
        if name.endswith("_logger") or name in (
            "logger",
            "LogContext",
            "log_execution",
            "log_performance",
        ):
            setattr(sys.modules["utils"], name, getattr(logging_manager, name))


# --- Bounded parallel local PDF pre-parsing (`preparse`) ---


def _preparse_one_pdf(task: tuple[str, str, str, str, str, str]) -> dict[str, Any]:
    code, pdf_path, expected_hash, asset_id, out_dir, engine_profile = task
    repo_str = str(REPO)
    if repo_str not in sys.path:
        sys.path.insert(0, repo_str)
    from research.business_profile_pdf_artifacts import (
        BusinessProfilePdfArtifactExtractor,
    )

    src = Path(pdf_path)
    actual_hash = sha256_file(src)
    if actual_hash != expected_hash:
        raise ValueError(f"PDF SHA256 drift for {code}: {actual_hash} != {expected_hash}")

    t0 = time.perf_counter()
    extractor = BusinessProfilePdfArtifactExtractor(engine_profile=engine_profile)
    artifact = extractor.extract_file(src, source_file_id=asset_id)
    payload = artifact.to_dict()
    payload["source_file_id"] = None
    payload["source_pdf_path"] = None
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    compressed = gzip.compress(raw, compresslevel=9, mtime=0)
    out_path = Path(out_dir) / f"{code}_{expected_hash[:16]}.json.gz"
    out_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if out_path.exists():
        if sha256_file(out_path) != hashlib.sha256(compressed).hexdigest():
            raise RuntimeError(f"Existing preparse artifact hash mismatch: {out_path}")
        status = "reused"
    else:
        fd, tmp_name = tempfile.mkstemp(prefix=".preparse-", dir=out_path.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(compressed)
                stream.flush()
                os.fsync(stream.fileno())
            os.link(tmp_name, out_path)
        finally:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
        status = "written"
    elapsed = time.perf_counter() - t0
    return {
        "instrument_id": code,
        "source_asset_id": asset_id,
        "source_content_hash": expected_hash,
        "artifact_path": str(out_path),
        "artifact_sha256": sha256_file(out_path),
        "artifact_hash": artifact.artifact_hash,
        "extractor_version": artifact.extractor_version,
        "engine_profile": extractor.engine_profile,
        "page_count": len(artifact.pages),
        "document_status": artifact.status,
        "elapsed_seconds": round(elapsed, 3),
        "write_status": status,
    }


def preparse(
    cohort_file: Path,
    *,
    output_dir: Path,
    pdf_workers: int = 4,
    engine_profile: str = "pdfium_native",
    index_output: Path | None = None,
) -> dict[str, Any]:
    """Bounded parallel local PDF native pre-parsing using ProcessPoolExecutor (0 LLM calls)."""
    verify_environment()
    if not (1 <= pdf_workers <= MAX_ALLOWED_PDF_WORKERS):
        raise ValueError(f"pdf_workers must be between 1 and {MAX_ALLOWED_PDF_WORKERS}")
    cohort_path = cohort_file.resolve(strict=True)
    cohort = read_json(cohort_path)
    cohort_sha = sha256_file(cohort_path)
    out_dir = output_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True, mode=0o700)

    tasks = [
        (
            c["instrument_id"],
            c["source_pdf"],
            c["document_version"],
            c["asset_id"],
            str(out_dir),
            engine_profile,
        )
        for c in cohort["companies"]
    ]
    t0 = time.perf_counter()
    if str(HERE) not in sys.path:
        sys.path.insert(0, str(HERE))
    assets: dict[str, dict[str, Any]] = {}
    with concurrent.futures.ProcessPoolExecutor(max_workers=pdf_workers) as pool:
        future_map = {pool.submit(_preparse_one_pdf, t): t[0] for t in tasks}
        for fut in concurrent.futures.as_completed(future_map):
            row = fut.result()
            assets[row["instrument_id"]] = row
    wall = time.perf_counter() - t0
    total_pages = sum(a["page_count"] for a in assets.values())

    index_doc = {
        "schema_version": "company_profile_batch_cache_index.v1",
        "input_cohort_path": str(cohort_path),
        "input_cohort_sha256": cohort_sha,
        "engine_profile": engine_profile,
        "pdf_workers": pdf_workers,
        "pdf_count": len(assets),
        "total_pages": total_pages,
        "wall_seconds": round(wall, 3),
        "pages_per_second": round(total_pages / wall, 2) if wall > 0 else 0.0,
        "assets": {code: assets[code] for code in cohort["order"]},
        "llm_calls": 0,
        "network_calls": 0,
    }
    target_index = index_output or (out_dir / "cache-index.json")
    write_json(target_index, index_doc, once=False)
    return index_doc


# --- Asset binding & TaskService wiring ---


def asset_dict_for(company: dict[str, Any]) -> dict[str, Any]:
    source = company["source"]
    return {
        **source,
        "path": company["source_pdf"],
        "archive_path": company["source_pdf"],
        "source_file_id": source["asset_id"],
        "observation_version": source["version_id"],
        "version_available_at": source["first_available_at"],
        "is_correction": source["variant"] != "original",
    }


class FrozenSingleAssetAccess:
    """Strictly read-only local single-stock asset handle pinned to exact content_hash."""

    def __init__(self, company: dict[str, Any]) -> None:
        self.asset = asset_dict_for(company)

    def get_effective_asset(self, instrument_id: str, **kwargs: Any) -> dict[str, Any] | None:
        if instrument_id != self.asset["instrument_id"]:
            return None
        if kwargs.get("fiscal_year", 2025) not in (None, 2025):
            return None
        cutoff = kwargs.get("knowledge_cutoff")
        if cutoff:
            latest_avail = max(
                self.asset["published_at"][:10], self.asset["first_available_at"][:10]
            )
            if latest_avail > str(cutoff)[:10]:
                raise ValueError("Bound source unavailable at knowledge_cutoff")
        return dict(self.asset)

    def exact_observation_handle(
        self, request: Any, *, authorized: bool = False, **kwargs: Any
    ) -> dict[str, Any]:
        if (
            not authorized
            or request.allow_network
            or request.instrument_id != self.asset["instrument_id"]
        ):
            raise ValueError("Exact source handle is local and single-stock only")
        for key in ("source", "source_announcement_id", "attachment_id", "observation_version"):
            if getattr(request, key) != self.asset[key]:
                raise ValueError(f"Exact official observation pin differs on {key}")
        if request.expected_content_hash != self.asset["content_hash"]:
            raise ValueError("Exact official content_hash pin differs")
        path = Path(self.asset["path"])
        if sha256_file(path) != self.asset["content_hash"]:
            raise ValueError("Official PDF bytes changed")
        return {
            "path": path,
            "content_length": path.stat().st_size,
            "content_hash": self.asset["content_hash"],
            "file_handle": path.open("rb"),
        }


def expected_wire_report(company: dict[str, Any]) -> dict[str, Any]:
    """Derive exact ReportIdentity pinned to registered source asset_id (report_id == asset_id)."""
    from research.company_profile.models import ReportIdentity

    source = company["source"]
    asset_id = source["asset_id"]
    if not isinstance(asset_id, str) or not asset_id.strip():
        raise ValueError("Registered source asset_id is required")
    return ReportIdentity(
        instrument_id=company["instrument_id"],
        report_id=asset_id,
        document_version=company["document_version"],
        report_period=source["report_period"],
        published_at=source["published_at"],
        document_type=(
            "annual_report_correction"
            if source.get("variant") != "original"
            else "annual_report"
        ),
    ).model_dump(mode="json")


def build_company_dependencies(
    frozen: dict[str, Any], company: dict[str, Any], *, initialize: bool
) -> dict[str, Any]:
    """Wire original ResearchStorageManager, OfficialAnnualReportPageSource, and pinned native store."""
    from research.business_profile_async_production import BusinessProfileWorkRepository
    from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactStore
    from research.business_profile_production_operations import (
        register_business_profile_shared_annual_report_asset,
    )
    from research.company_profile.operations import OfficialAnnualReportPageSource
    from research.storage import ResearchStorageManager
    from utils.config_manager import ResearchConfig, ResearchStorageConfig

    code = company["instrument_id"]
    base = Path(frozen["root"]) / "companies" / code
    base.mkdir(parents=True, exist_ok=True, mode=0o700)
    db_path = base / "research.db"
    storage_cfg = ResearchStorageConfig(
        db_path=str(db_path),
        financials_db_path=str(db_path),
        valuation_db_path=str(db_path),
        interests_db_path=str(db_path),
        quotes_db_path=str(base / "quotes.db"),
        attach_quotes_db=False,
    )
    storage = ResearchStorageManager(ResearchConfig(storage=storage_cfg))
    if initialize:
        storage.initialize()
        register_business_profile_shared_annual_report_asset(
            storage=storage, asset=asset_dict_for(company)
        )
    access = FrozenSingleAssetAccess(company)
    native_entry = frozen["native"][code]

    class SealedReadOnlyNativeStore(BusinessProfilePdfArtifactStore):
        def artifact_path(
            self, source_pdf_path: str | Path, *, source_content_hash: str, **kwargs: Any
        ) -> Path:
            if (
                source_content_hash != company["document_version"]
                or str(source_pdf_path) != company["source_pdf"]
            ):
                raise ValueError("Native request outside its exact bound PDF")
            path = Path(native_entry["sealed_path"])
            if sha256_file(path) != native_entry["artifact_sha256"]:
                raise ValueError("Sealed native cache SHA256 drift")
            return path

        def write(self, *args: Any, **kwargs: Any) -> Any:
            raise PermissionError("Sealed native cache is strictly read-only")

    repo = BusinessProfileWorkRepository(
        storage,
        checkpoint_root=base / "checkpoints",
        shared_asset_access=access,
    )
    page_source = OfficialAnnualReportPageSource(repo, artifact_store=SealedReadOnlyNativeStore())
    return {"storage": storage, "shared_asset_access": access, "page_source": page_source}


# --- Seal & Inspect ---


def seal(
    root: Path | None = None,
    *,
    cohort_file: Path,
    cache_index_file: Path,
    plans_index_file: Path,
    reference_freeze_file: Path | None = None,
    max_in_flight: int = 8,
    card: str = "6.HL",
) -> dict[str, Any]:
    """Create an exclusive sealed code+config+native+plan snapshot (planned only, zero secrets)."""
    verify_environment()
    if root is None:
        root = Path(tempfile.mkdtemp(prefix="company-profile-s3-seal-", dir=BAK))
        os.chmod(root, 0o700)
    else:
        root = validate_seal_root(root)

    if (root / "seal.json").exists():
        raise FileExistsError(f"Seal already exists at {root}")

    with (root / "seal.lock").open("x", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        cohort_path = cohort_file.resolve(strict=True)
        cache_path = cache_index_file.resolve(strict=True)
        plans_idx_path = plans_index_file.resolve(strict=True)

        cohort = read_json(cohort_path)
        cache = read_json(cache_path)
        plans_idx = read_json(plans_idx_path)

        cohort_sha = sha256_file(cohort_path)
        cache_sha = sha256_file(cache_path)
        plans_idx_sha = sha256_file(plans_idx_path)

        if plans_idx["cohort_sha256"] != cohort_sha:
            raise ValueError("plans-index.json cohort_sha256 drift")
        if cache["input_cohort_sha256"] != cohort_sha:
            raise ValueError("cache-index.json input_cohort_sha256 drift")
        if len(cohort["order"]) != len(plans_idx["plans"]) or not cohort["order"]:
            raise ValueError("Seal requires matching non-empty cohort and plans")
        if [p["instrument_id"] for p in plans_idx["plans"]] != cohort["order"]:
            raise ValueError("plans-index order differs from cohort order")

        identities = collect_app_identities(REPO)
        app_dir = root / "app"
        for rel_name, expected_digest in identities.items():
            target = app_dir / rel_name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(REPO / rel_name, target)
            if sha256_file(target) != expected_digest:
                raise ValueError(f"File changed during seal copy: {rel_name}")

        companies_by_id = {c["instrument_id"]: c for c in cohort["companies"]}
        plans_base = plans_idx_path.parent
        sealed_plans: dict[str, dict[str, str]] = {}
        sealed_native: dict[str, dict[str, Any]] = {}
        native_dir = root / "native"
        native_dir.mkdir(parents=True, exist_ok=True, mode=0o700)

        for row in plans_idx["plans"]:
            code = row["instrument_id"]
            template_path = Path(row["path"])
            if not template_path.is_absolute():
                template_path = (plans_base / template_path).resolve()
            if sha256_file(template_path) != row["sha256"]:
                raise ValueError(f"Plan template SHA256 drift: {code}")
            plan = read_json(template_path)
            if plan.get("authorization_status") != "planned" or plan.get("approval_reference"):
                raise ValueError(f"Only unapproved planned templates may be sealed: {code}")
            company = companies_by_id[code]
            if sha256_file(company["source_pdf"]) != company["document_version"]:
                raise ValueError(f"Source PDF SHA256 drift: {code}")

            comp_base = root / "companies" / code
            plan["output_root"] = str(comp_base / "output")
            plan["checkpoint_root"] = str(comp_base / "checkpoints")
            sealed_plan_path = root / "planned" / f"{code}.json"
            write_json(sealed_plan_path, plan, once=True)
            sealed_plans[code] = {
                "path": str(sealed_plan_path),
                "sha256": sha256_file(sealed_plan_path),
                "template_sha256": row["sha256"],
            }

            native_meta = dict(cache["assets"][code])
            native_src = Path(native_meta["artifact_path"])
            if sha256_file(native_src) != native_meta["artifact_sha256"]:
                raise ValueError(f"Native cache SHA256 drift: {code}")
            native_dst = native_dir / (code + "".join(native_src.suffixes))
            shutil.copyfile(native_src, native_dst)
            if sha256_file(native_dst) != native_meta["artifact_sha256"]:
                raise ValueError(f"Sealed native copy SHA256 drift: {code}")
            native_meta.update(
                sealed_path=str(native_dst),
                original_artifact_path=str(native_src),
            )
            sealed_native[code] = native_meta

        source_bindings: dict[str, str] = {
            str(cohort_path): cohort_sha,
            str(cache_path): cache_sha,
            str(plans_idx_path): plans_idx_sha,
        }
        if reference_freeze_file is not None:
            ref_path = reference_freeze_file.resolve(strict=True)
            source_bindings[str(ref_path)] = sha256_file(ref_path)

        group_budget = default_group_budget(len(cohort["order"]), max_in_flight=max_in_flight)
        host_root = BAK / f"company-profile-6hb-b2-{root.name}"

        seal_payload: dict[str, Any] = {
            "schema_version": "company_profile_batch_seal.v2",
            "card": card,
            "sealed_at": time.time(),
            "root": str(root),
            "app": str(app_dir),
            "host_root": str(host_root),
            "files": identities,
            "order": cohort["order"],
            "companies": cohort["companies"],
            "plans": sealed_plans,
            "native": sealed_native,
            "source_bindings": source_bindings,
            "group_budget": group_budget,
            "company_budget": COMPANY_BUDGET,
            "required_policies": REQUIRED_POLICIES,
            "authorization_status": "planned",
            "secrets_copied": False,
            "supplier_calls": 0,
        }
        write_json(root / "seal.json", seal_payload, once=True)
        return {
            "state": "sealed_planned_only",
            "root": str(root),
            "seal_sha256": sha256_file(root / "seal.json"),
            "app_files": len(identities),
            "plans": len(sealed_plans),
            "native_cached": len(sealed_native),
            "group_budget": group_budget,
            "secrets_copied": False,
        }


def verify_seal(root: Path, *, require_authority: bool = True) -> dict[str, Any]:
    root = validate_seal_root(root)
    frozen = read_json(root / "seal.json")
    app = Path(frozen["app"])
    for rel_name, expected_digest in frozen["files"].items():
        if sha256_file(app / rel_name) != expected_digest:
            raise ValueError(f"Frozen app file drift: {rel_name}")
    for bound_path, expected_digest in frozen["source_bindings"].items():
        if sha256_file(bound_path) != expected_digest:
            raise ValueError(f"Source binding drift: {bound_path}")
    for code, row in frozen["plans"].items():
        if sha256_file(row["path"]) != row["sha256"]:
            raise ValueError(f"Sealed planned file drift: {code}")
    for code, row in frozen["native"].items():
        if sha256_file(row["sealed_path"]) != row["artifact_sha256"]:
            raise ValueError(f"Sealed native cache drift: {code}")

    if require_authority:
        approval_path = root / "approval.json"
        if not approval_path.exists():
            raise ValueError("Missing approval.json; execution is not authorized")
        approval = read_json(approval_path)
        seal_digest = sha256_file(root / "seal.json")
        if (
            approval.get("authorization_status") != "authorized"
            or not str(approval.get("approval_reference", "")).strip()
            or approval.get("seal_sha256") != seal_digest
            or approval.get("order") != frozen["order"]
            or approval.get("group_budget") != frozen["group_budget"]
        ):
            raise ValueError(
                "approval.json does not validly bind this exact seal, order, and budget"
            )
        frozen = {**frozen, "approval": approval}
    return frozen


def inspect(root: Path) -> dict[str, Any]:
    """Offline-verify sealed snapshot, v2/v5 plans, route fingerprints, native caches & bindings."""
    verify_environment()
    sys.addaudithook(offline_audit_hook)
    frozen = verify_seal(root, require_authority=False)
    if (root / "approval.json").exists():
        raise ValueError("inspect expects a planned-only seal without send authority")

    app = Path(frozen["app"])
    bootstrap_sealed_app(app, root)
    from research.company_profile.task_entry import (
        CompanyProfileTaskPlan,
        _validate_route_snapshot,
    )
    from utils.llm.models import LlmConfig

    llm_cfg = LlmConfig.from_mapping(read_json(app / "config/13_llm.json")["llm"])
    companies_by_id = {c["instrument_id"]: c for c in frozen["companies"]}
    expected_policies = frozen.get("required_policies", REQUIRED_POLICIES)

    inspected: list[dict[str, Any]] = []
    for code in frozen["order"]:
        company = companies_by_id[code]
        plan_path = Path(frozen["plans"][code]["path"])
        plan = CompanyProfileTaskPlan.model_validate_json(plan_path.read_text(encoding="utf-8"))
        dumped = plan.model_dump(mode="json")

        if plan.authorization_status != "planned" or plan.approval_reference:
            raise ValueError(f"Sealed plan must remain planned: {code}")
        if plan.action != "run" or plan.instrument_ids != (code,):
            raise ValueError(f"Unexpected plan action/scope for {code}")
        if plan.document_versions != {code: company["document_version"]}:
            raise ValueError(f"Document version mismatch for {code}")
        if dumped["budget"] != frozen.get("company_budget", COMPANY_BUDGET):
            raise ValueError(f"Company budget mismatch for {code}")
        for key, expected_val in expected_policies.items():
            if dumped.get(key) != expected_val:
                raise ValueError(
                    f"Policy mismatch on {key} for {code}: {dumped.get(key)} != {expected_val}"
                )

        _validate_route_snapshot(llm_cfg, plan.extract)
        _validate_route_snapshot(llm_cfg, plan.review)

        wire_report = expected_wire_report(company)
        if wire_report["report_id"] != company["asset_id"]:
            raise ValueError(f"report_id != asset_id for {code}")
        native = frozen["native"][code]
        if native["source_asset_id"] != company["asset_id"]:
            raise ValueError(f"Native asset_id mismatch for {code}")
        if sha256_file(company["source_pdf"]) != company["document_version"]:
            raise ValueError(f"Source PDF SHA256 drift for {code}")

        inspected.append(
            {
                "instrument_id": code,
                "asset_id": company["asset_id"],
                "report_id": wire_report["report_id"],
                "document_version": company["document_version"],
                "workpaper_metric_format_policy": plan.workpaper_metric_format_policy,
                "extract_route_fingerprint": plan.extract.route_fingerprint,
                "review_route_fingerprint": plan.review.route_fingerprint,
                "native_sha256": native["artifact_sha256"],
                "page_count": native["page_count"],
            }
        )

    return {
        "state": "inspected_ready_planned_only",
        "root": str(root),
        "seal_sha256": sha256_file(root / "seal.json"),
        "companies_verified": len(inspected),
        "policies_verified": expected_policies,
        "network_attempts": NETWORK_ATTEMPTS,
        "supplier_calls": 0,
        "items": inspected,
    }


# --- Wire guards & leaf worker ---


def _dns_tls_preflight(hosts: set[str]) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for host in sorted(hosts):
        socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        with (
            socket.create_connection((host, 443), timeout=10) as raw,
            ssl.create_default_context().wrap_socket(raw, server_hostname=host) as tls,
        ):
            results[host] = {"dns": True, "tls": tls.version()}
    return results


def _wire_report_from_payload(payload: dict[str, Any]) -> dict[str, Any] | None:
    decoder = json.JSONDecoder()
    merged: dict[str, Any] = {}
    for message in payload.get("messages", []):
        if message.get("role") != "user":
            continue
        content = message.get("content", "")
        for idx, ch in enumerate(content):
            if ch != "{":
                continue
            try:
                val, end = decoder.raw_decode(content[idx:])
            except ValueError:
                continue
            if isinstance(val, dict) and not content[idx + end :].strip():
                merged.update(val)
                break
    return merged.get("report")


def _mark_blocked(root: Path, reason: str) -> None:
    try:
        write_json(root / "BLOCK_SENDS", {"reason": reason, "at": time.time()}, once=True)
    except FileExistsError:
        pass


def _make_send_guard(
    root: Path, expected_report: dict[str, Any], hosts: set[str], original_send: Any
) -> Any:
    async def guarded_send(
        self: Any, url: str, headers: Any, payload: Any, timeout_seconds: float
    ) -> Any:
        group = read_json(root / "group-start.json")
        if (root / "BLOCK_SENDS").exists():
            raise PermissionError("Group sends sealed shut by BLOCK_SENDS")
        if time.monotonic() >= group["deadline_monotonic"]:
            raise TimeoutError("Group absolute wall-clock deadline reached")
        parsed = urlsplit(url)
        report = _wire_report_from_payload(payload)
        if parsed.scheme != "https" or parsed.hostname not in hosts or report != expected_report:
            _mark_blocked(root, "public_host_or_exact_report_scope")
            raise PermissionError("Wire request outside approved host or exact bound report identity")
        try:
            verify_seal(root, require_authority=True)
        except Exception:
            _mark_blocked(root, "frozen_identity_contamination")
            raise
        response = await original_send(self, url, headers, payload, timeout_seconds)
        if getattr(response, "status_code", None) in {401, 403}:
            _mark_blocked(root, f"authentication_or_permission_{response.status_code}")
        return response

    return guarded_send


def _terminal_summary(
    root: Path, plan: dict[str, Any], code: str, result: dict[str, Any], error: Any = None
) -> dict[str, Any]:
    from research.company_profile.reads import CompanyProfileReadService

    base = root / "companies" / code
    run_root = Path(plan["checkpoint_root"]) / "executions" / plan["run_id"]
    ledger_path = run_root / "budget.json"
    ledger = read_json(ledger_path) if ledger_path.exists() else {}
    batch = result.get("review_batch") or {}
    items = batch.get("items") or []
    item = items[0] if len(items) == 1 else {}
    follow = item.get("source_gap_follow_up") or {}
    review_status = item.get("review_status")

    errors: list[str] = []
    db_path = base / "research.db"
    if db_path.exists():
        with sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True) as conn:
            cols = [r[1] for r in conn.execute("PRAGMA table_info(business_profile_work_items)")]
            if "last_error" in cols:
                errors = [
                    r[0]
                    for r in conn.execute(
                        "SELECT last_error FROM business_profile_work_items "
                        "WHERE instrument_id = ? AND last_error IS NOT NULL",
                        (code,),
                    )
                    if r[0]
                ]

    output_root = Path(plan["output_root"])
    reader = CompanyProfileReadService(output_root)
    query_profiles = (
        reader.query(instrument_ids=(code,))["profiles"] if output_root.exists() else []
    )
    equality: bool | None = None
    if query_profiles:
        profile = reader.research_profile(code)
        export = reader.export((code,), export_directory=base / "export")
        annual_path = next(
            Path(p) for p in export["files"] if Path(p).name == "annual_profiles.json"
        )
        fresh_profile = CompanyProfileReadService(output_root).research_profile(code)
        equality = (
            query_profiles == export["profiles"]
            and read_json(annual_path)["profiles"] == [profile]
            and fresh_profile == profile
        )
        if not equality:
            _mark_blocked(root, "persistent_projection_mismatch")

    success = (
        result.get("state") == "completed"
        and review_status in COMPLETE_REVIEW_STATUSES
        and follow.get("state") not in BAD_FOLLOW_UP_STATES
        and equality is True
    )
    detail = (
        error
        or (errors[0] if errors else None)
        or result.get("stop_reason")
        or batch.get("stop_reason")
    )
    if not success and detail is None:
        detail = {
            "state": result.get("state"),
            "review_status": review_status,
            "follow_up_state": follow.get("state"),
            "query_export_fresh_equal": equality,
        }

    recoveries_val = ledger.get("recoveries", 0)
    summary = {
        "instrument_id": code,
        "state": result.get("state", "failed"),
        "review_status": review_status,
        "success": success,
        "query_export_fresh_equal": equality,
        "item": item,
        "failure_detail": None if success else detail,
        "failure_key": None if success else json.dumps(detail, sort_keys=True, ensure_ascii=False),
        "physical_requests": int(ledger.get("physical_requests", 0)),
        "conservative_tokens": int(ledger.get("charged_tokens", 0)),
        "recoveries": len(recoveries_val) if isinstance(recoveries_val, list) else int(recoveries_val),
        "run_root": str(run_root),
        "terminal_wall": time.time(),
    }
    write_json(base / "business-terminal.json", summary, once=True)
    return summary


def leaf(root: Path, code: str) -> dict[str, Any]:
    """Single-company worker calling the original TaskService once under guard & budget."""
    verify_environment()
    frozen = verify_seal(root, require_authority=True)
    if code not in frozen["order"]:
        raise ValueError(f"Stock outside fixed cohort: {code}")

    base = root / "companies" / code
    base.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_json(base / "entry.json", {"instrument_id": code, "started_wall": time.time()}, once=True)

    app = Path(frozen["app"])
    if Path(__file__).resolve() != (app / RUNNER_REL).resolve():
        raise ValueError("leaf must execute from inside the sealed app snapshot")

    bootstrap_sealed_app(app, root)
    from research.company_profile import task_entry
    from utils.llm.config import load_project_environment
    from utils.llm.models import LlmConfig

    load_project_environment(REPO)
    llm_cfg = LlmConfig.from_mapping(read_json(app / "config/13_llm.json")["llm"])
    company = next(c for c in frozen["companies"] if c["instrument_id"] == code)
    plan = read_json(frozen["plans"][code]["path"])

    hosts = {
        urlsplit(p.base_url).hostname
        for route in ("semantic_extraction", "workpaper_review")
        for p in llm_cfg.concrete_profiles_for(route)
        if p.enabled
    }
    if not hosts or not hosts <= ALLOWED_HOSTS:
        _mark_blocked(root, "configured_host_scope")
        raise ValueError(f"Configured hosts not permitted: {hosts}")
    for route in (plan["extract"], plan["review"]):
        for member in route["members"]:
            prof = llm_cfg.profiles[member["name"]]
            if not os.environ.get(prof.api_key_env):
                _mark_blocked(root, "missing_authentication")
                raise ValueError(f"Missing API credential env: {prof.api_key_env}")

    write_json(
        base / "preflight.json",
        {"hosts": _dns_tls_preflight(hosts), "supplier_requests": 0, "same_process": True},
        once=True,
    )
    company_budget = frozen.get("company_budget", COMPANY_BUDGET)
    group = read_json(root / "group-start.json")
    if time.monotonic() + float(company_budget["seconds"]) + 150 > group["deadline_monotonic"]:
        raise TimeoutError("Insufficient group wall-clock window for full company run")

    plan["authorization_status"] = "authorized"
    plan["approval_reference"] = frozen["approval"]["approval_reference"]
    auth_plan_path = base / "authorized-plan.json"
    write_json(auth_plan_path, plan, once=True)

    exp_report = expected_wire_report(company)
    task_entry._TaskReceiptTransport.send = _make_send_guard(
        root, exp_report, hosts, task_entry._TaskReceiptTransport.send
    )
    deps = build_company_dependencies(frozen, company, initialize=True)
    try:
        result = asyncio.run(
            task_entry.execute_configured_task(
                action=plan["action"],
                execution_plan_file=auth_plan_path,
                llm_config=llm_cfg,
                **deps,
            )
        )
        write_json(base / "owner-result.json", result, once=True)
        return _terminal_summary(root, plan, code, result)
    except Exception as exc:  # noqa: BLE001 - leaf worker must record any terminal exception
        err = {"error_type": type(exc).__name__, "message": str(exc)[:600]}
        write_json(base / "owner-exception.json", err, once=True)
        return _terminal_summary(root, plan, code, {"state": "failed"}, error=err)


# --- Group dispatcher with staggered launches & throttled status persistence ---


def should_stop_dispatch(
    rows: list[dict[str, Any]],
    *,
    block_sends: bool = False,
    stop_requested: bool = False,
    totals: dict[str, int] | None = None,
    group_budget: dict[str, Any],
) -> str | None:
    """Evaluate group stop-loss rules; open findings alone are valid complete outcomes."""
    if block_sends:
        return "authentication_scope_or_contamination"
    if stop_requested:
        return "explicit_stop_dispatch"
    if any(r.get("outcome") == "unknown" for r in rows):
        return "host_terminal_unknown"
    failures = [r for r in rows if not r.get("success")]
    max_failures = int(group_budget.get("max_failures_before_stop", 2))
    if len(failures) >= max_failures:
        return f"failure_threshold_reached_{max_failures}"
    if totals:
        if totals.get("physical_requests", 0) > group_budget["physical_requests"]:
            return "group_physical_request_budget_exceeded"
        if totals.get("conservative_tokens", 0) > group_budget["tokens"]:
            return "group_token_budget_exceeded"
        if totals.get("recoveries", 0) > group_budget["recoveries"]:
            return "group_recovery_budget_exceeded"
    return None


def leaf_command(frozen: dict[str, Any], action: str, root: Path, extra_args: list[str]) -> list[str]:
    app = Path(frozen["app"])
    return [
        "/bin/bash",
        str(app / "scripts/quote_dev_env.sh"),
        sys.executable,
        str(app / RUNNER_REL),
        action,
        "--root",
        str(root),
        *extra_args,
    ]


def dispatch(
    root: Path,
    *,
    mode: str = "all",
    max_in_flight: int = 8,
    launch_stagger_seconds: float = DEFAULT_LAUNCH_STAGGER_SECONDS,
    gate_size: int = 8,
    host_adapter: Any = None,
    poll_interval: float = 0.25,
    status_throttle_seconds: float = DEFAULT_STATUS_THROTTLE_SECONDS,
    require_authority: bool = True,
) -> dict[str, Any]:
    """Supervise bounded concurrent company workers with staggered launches and early stop."""
    verify_environment()
    if mode not in {"first-gate", "first-two", "rest", "all"}:
        raise ValueError(f"Unsupported mode: {mode}")
    if not (1 <= max_in_flight <= MAX_ALLOWED_IN_FLIGHT):
        raise ValueError(f"max_in_flight must be between 1 and {MAX_ALLOWED_IN_FLIGHT}")
    if launch_stagger_seconds < 0:
        raise ValueError("launch_stagger_seconds must be non-negative")
    if mode == "first-two":
        gate_size = 2

    frozen = verify_seal(root, require_authority=require_authority)
    budget_cap = int(frozen["group_budget"].get("max_in_flight", MAX_ALLOWED_IN_FLIGHT))
    if max_in_flight > budget_cap:
        raise ValueError(f"max_in_flight ({max_in_flight}) exceeds sealed cap ({budget_cap})")

    with (root / "dispatch.lock").open("a", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _dispatch_locked(
            root,
            frozen,
            mode=mode,
            max_in_flight=max_in_flight,
            launch_stagger_seconds=launch_stagger_seconds,
            gate_size=gate_size,
            host_adapter=host_adapter,
            poll_interval=poll_interval,
            status_throttle_seconds=status_throttle_seconds,
        )


def _dispatch_locked(
    root: Path,
    frozen: dict[str, Any],
    *,
    mode: str,
    max_in_flight: int,
    launch_stagger_seconds: float,
    gate_size: int,
    host_adapter: Any,
    poll_interval: float,
    status_throttle_seconds: float,
) -> dict[str, Any]:
    host = host_adapter if host_adapter is not None else hb_operator(Path(frozen["app"]))
    host_root = Path(frozen["host_root"])
    host_root.mkdir(parents=True, exist_ok=True, mode=0o700)

    group_budget = frozen["group_budget"]
    company_budget = frozen.get("company_budget", COMPANY_BUDGET)
    order: list[str] = list(frozen["order"])
    effective_gate = min(gate_size, len(order))
    first_gate = order[:effective_gate]
    rest_items = order[effective_gate:]

    group_start_path = root / "group-start.json"
    if group_start_path.exists():
        group_clock = read_json(group_start_path)
    else:
        now_wall = time.time()
        now_mono = time.monotonic()
        group_clock = {
            "started_wall": now_wall,
            "started_monotonic": now_mono,
            "deadline_monotonic": now_mono + group_budget["seconds"],
            "deadline_wall": now_wall + group_budget["seconds"],
            "business_seconds": group_budget["seconds"],
        }
        write_json(group_start_path, group_clock, once=True)

    status_path = root / "status.json"
    prior_rows: list[dict[str, Any]] = []
    if status_path.exists():
        prior_status = read_json(status_path)
        prior_rows = list(prior_status.get("results", []))
    completed_ids = {r["instrument_id"] for r in prior_rows}

    if mode in {"first-gate", "first-two"}:
        target_queue = [c for c in first_gate if c not in completed_ids]
    elif mode == "rest":
        prior_gate = [r for r in prior_rows if r["instrument_id"] in first_gate]
        if len(prior_gate) != len(first_gate) or not all(r.get("success") for r in prior_gate):
            raise ValueError(
                f"--mode rest requires all {len(first_gate)} gate companies to have completed successfully"
            )
        target_queue = [c for c in rest_items if c not in completed_ids]
    else:
        target_queue = [c for c in order if c not in completed_ids]

    rows = list(prior_rows)
    pending = list(target_queue)
    active: dict[str, dict[str, Any]] = {}
    stop: str | None = None
    peak_in_flight = 0
    last_launch_mono: float | None = None
    launch_monos: list[float] = []
    last_status_write = 0.0
    last_status_sig: tuple[Any, ...] | None = None
    status_write_count = 0

    while True:
        # 1. Reap finished workers
        for code, admission in list(active.items()):
            worker_dir = Path(admission["path"])
            terminal = host.status(worker_dir)
            expired = time.monotonic() >= admission["terminal_bound_monotonic"]
            if terminal["state"] != "terminal" and not expired:
                continue
            business_path = root / "companies" / code / "business-terminal.json"
            if business_path.exists():
                row = read_json(business_path)
            else:
                row = {
                    "instrument_id": code,
                    "state": "failed",
                    "success": False,
                    "failure_key": f"host:{terminal.get('result', 'unknown')}",
                    "physical_requests": 0,
                    "conservative_tokens": 0,
                    "recoveries": 0,
                }
            row["host_terminal"] = terminal
            if terminal.get("result") == "unknown":
                row["outcome"] = "unknown"
                row["success"] = False
                row["uncertain_reserved_tokens"] = company_budget["tokens"]
                row["uncertain_reserved_physical"] = company_budget["physical_requests"]
            else:
                if terminal.get("result") != "normal":
                    row["success"] = False
                row["outcome"] = "completed" if row["success"] else "failed"
            rows.append(row)
            del active[code]

        # 2. Evaluate cumulative ledger & stop-loss rules
        totals = {
            "physical_requests": sum(int(r.get("physical_requests", 0)) for r in rows),
            "conservative_tokens": sum(int(r.get("conservative_tokens", 0)) for r in rows),
            "recoveries": sum(int(r.get("recoveries", 0)) for r in rows),
        }
        stop = stop or should_stop_dispatch(
            rows,
            block_sends=(root / "BLOCK_SENDS").exists(),
            stop_requested=(root / "STOP_DISPATCH").exists(),
            totals=totals,
            group_budget=group_budget,
        )
        if time.time() + float(company_budget["seconds"]) + 180 > group_clock["deadline_wall"]:
            stop = stop or "no_remaining_full_company_window"

        # 3. Dispatch new workers up to max_in_flight respecting launch_stagger_seconds
        stagger_wait: float | None = None
        while pending and len(active) < max_in_flight and stop is None:
            now_launch = time.monotonic()
            if last_launch_mono is not None and launch_stagger_seconds > 0:
                rem = launch_stagger_seconds - (now_launch - last_launch_mono)
                if rem > 0:
                    stagger_wait = rem
                    break
            code = pending.pop(0)
            worker_dir = host_root / code
            submitted = time.monotonic()
            cmd = leaf_command(frozen, "leaf", root, ["--stock", code])
            submission = host.start(
                worker_dir,
                cmd,
                business_window_sec=int(company_budget["seconds"]),
                shutdown_margin_sec=90,
                stop_grace_sec=30,
            )
            admission = {
                "instrument_id": code,
                "path": str(worker_dir),
                "submission": submission,
                "submitted_monotonic": submitted,
                "terminal_bound_monotonic": submitted
                + 20
                + 15
                + int(company_budget["seconds"])
                + 90
                + 60,
            }
            write_json(root / "admissions" / f"{code}.json", admission, once=True)
            active[code] = admission
            peak_in_flight = max(peak_in_flight, len(active))
            last_launch_mono = submitted
            launch_monos.append(submitted)
            if submission.get("submission", {}).get("state") == "unknown":
                stop = "host_submission_unknown"
                break

        # 4. Atomically persist status.json (throttled to avoid redundant disk churn)
        completed_set = {r["instrument_id"] for r in rows}
        not_dispatched_all = [c for c in order if c not in completed_set and c not in active]
        gate_complete = (
            mode in {"first-gate", "first-two"}
            and stop is None
            and len(rows) == len(first_gate)
            and all(r.get("success") for r in rows)
        )
        state_label = (
            "running"
            if (active or (pending and stop is None))
            else ("awaiting_rest_after_gate" if gate_complete else "terminal")
        )
        gaps = [round(b - a, 4) for a, b in itertools.pairwise(launch_monos)]
        status_doc = {
            "schema_version": "company_profile_batch_status.v2",
            "mode": mode,
            "state": state_label,
            "updated_wall": time.time(),
            "elapsed_group_seconds": round(time.time() - group_clock["started_wall"], 3),
            "fixed_denominator": group_budget["companies"],
            "max_in_flight": max_in_flight,
            "peak_in_flight": peak_in_flight,
            "launch_stagger_seconds": launch_stagger_seconds,
            "launches_count": len(launch_monos),
            "min_launch_gap_seconds": min(gaps) if gaps else None,
            "completed_count": sum(1 for r in rows if r.get("success")),
            "failed_count": sum(1 for r in rows if not r.get("success")),
            "results": rows,
            "in_flight": sorted(active.keys()),
            "undispatched_in_mode": list(pending),
            "undispatched_total": not_dispatched_all,
            "stop_reason": stop,
            "completed_ledger": totals,
            "inflight_reserved": {
                "tokens": len(active) * company_budget["tokens"],
                "physical_requests": len(active) * company_budget["physical_requests"],
            },
            "group_budget": group_budget,
        }
        status_sig = (state_label, len(rows), tuple(sorted(active.keys())), len(pending), stop)
        now_mono_write = time.monotonic()
        done_loop = (not active) and (not pending or stop is not None)
        if (
            done_loop
            or (status_sig != last_status_sig)
            or (now_mono_write - last_status_write >= status_throttle_seconds)
        ):
            status_write_count += 1
            status_doc["status_write_count"] = status_write_count
            write_json(status_path, status_doc, once=False)
            last_status_sig = status_sig
            last_status_write = now_mono_write

        if done_loop:
            status_doc["status_write_count"] = status_write_count
            write_json(root / f"dispatch-terminal-{mode}.json", status_doc, once=False)
            if state_label == "terminal":
                try:
                    write_json(root / "group-terminal.json", status_doc, once=True)
                except FileExistsError:
                    write_json(root / "group-terminal.json", status_doc, once=False)
            return status_doc

        sleep_for = poll_interval
        if stagger_wait is not None:
            sleep_for = min(poll_interval, max(0.005, stagger_wait))
        time.sleep(sleep_for)


def start(
    root: Path,
    *,
    mode: str = "first-gate",
    max_in_flight: int = 8,
    launch_stagger_seconds: float = DEFAULT_LAUNCH_STAGGER_SECONDS,
    gate_size: int = 8,
) -> dict[str, Any]:
    """Submit hosted group dispatcher to systemd --user via unchanged hosted_execution.py."""
    verify_environment()
    frozen = verify_seal(root, require_authority=True)
    budget_cap = int(frozen["group_budget"].get("max_in_flight", MAX_ALLOWED_IN_FLIGHT))
    if not (1 <= max_in_flight <= min(MAX_ALLOWED_IN_FLIGHT, budget_cap)):
        raise ValueError(f"max_in_flight must be 1..{min(MAX_ALLOWED_IN_FLIGHT, budget_cap)}")
    host_root = Path(frozen["host_root"])
    host_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    supervisor_dir = host_root / f"group-{mode}"
    cmd = leaf_command(
        frozen,
        "dispatch",
        root,
        [
            "--mode",
            mode,
            "--max-in-flight",
            str(max_in_flight),
            "--launch-stagger-seconds",
            str(launch_stagger_seconds),
            "--gate-size",
            str(gate_size),
        ],
    )
    return hb_operator(Path(frozen["app"])).start(
        supervisor_dir,
        cmd,
        business_window_sec=int(frozen["group_budget"]["seconds"]),
        shutdown_margin_sec=120,
        stop_grace_sec=30,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_pre = sub.add_parser("preparse")
    p_pre.add_argument("--cohort", type=Path, required=True)
    p_pre.add_argument("--output-dir", type=Path, required=True)
    p_pre.add_argument("--pdf-workers", type=int, default=4)
    p_pre.add_argument("--engine-profile", default="pdfium_native")
    p_pre.add_argument("--index-output", type=Path, default=None)

    p_seal = sub.add_parser("seal")
    p_seal.add_argument("--root", type=Path, default=None)
    p_seal.add_argument("--cohort", type=Path, required=True)
    p_seal.add_argument("--cache-index", type=Path, required=True)
    p_seal.add_argument("--plans-index", type=Path, required=True)
    p_seal.add_argument("--reference-freeze", type=Path, default=None)
    p_seal.add_argument("--max-in-flight", type=int, default=8)
    p_seal.add_argument("--card", default="6.HL")

    p_inspect = sub.add_parser("inspect")
    p_inspect.add_argument("--root", type=Path, required=True)

    p_start = sub.add_parser("start")
    p_start.add_argument("--root", type=Path, required=True)
    p_start.add_argument(
        "--mode", choices=("first-gate", "first-two", "rest", "all"), default="first-gate"
    )
    p_start.add_argument("--max-in-flight", type=int, default=8)
    p_start.add_argument(
        "--launch-stagger-seconds", type=float, default=DEFAULT_LAUNCH_STAGGER_SECONDS
    )
    p_start.add_argument("--gate-size", type=int, default=8)

    p_dispatch = sub.add_parser("dispatch")
    p_dispatch.add_argument("--root", type=Path, required=True)
    p_dispatch.add_argument(
        "--mode", choices=("first-gate", "first-two", "rest", "all"), default="all"
    )
    p_dispatch.add_argument("--max-in-flight", type=int, default=8)
    p_dispatch.add_argument(
        "--launch-stagger-seconds", type=float, default=DEFAULT_LAUNCH_STAGGER_SECONDS
    )
    p_dispatch.add_argument("--gate-size", type=int, default=8)

    p_leaf = sub.add_parser("leaf")
    p_leaf.add_argument("--root", type=Path, required=True)
    p_leaf.add_argument("--stock", required=True)

    args = parser.parse_args(argv)
    if args.cmd == "preparse":
        out = preparse(
            args.cohort,
            output_dir=args.output_dir,
            pdf_workers=args.pdf_workers,
            engine_profile=args.engine_profile,
            index_output=args.index_output,
        )
    elif args.cmd == "seal":
        out = seal(
            args.root,
            cohort_file=args.cohort,
            cache_index_file=args.cache_index,
            plans_index_file=args.plans_index,
            reference_freeze_file=args.reference_freeze,
            max_in_flight=args.max_in_flight,
            card=args.card,
        )
    elif args.cmd == "inspect":
        out = inspect(args.root)
    elif args.cmd == "start":
        out = start(
            args.root,
            mode=args.mode,
            max_in_flight=args.max_in_flight,
            launch_stagger_seconds=args.launch_stagger_seconds,
            gate_size=args.gate_size,
        )
    elif args.cmd == "dispatch":
        out = dispatch(
            args.root,
            mode=args.mode,
            max_in_flight=args.max_in_flight,
            launch_stagger_seconds=args.launch_stagger_seconds,
            gate_size=args.gate_size,
            poll_interval=5.0,
        )
    else:
        out = leaf(args.root, args.stock)
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
