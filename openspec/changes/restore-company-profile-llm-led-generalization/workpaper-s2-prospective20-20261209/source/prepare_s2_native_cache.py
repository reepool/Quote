"""6.HJ2 offline native PDF cache preparation and parse timing benchmark.

Reuses the existing native PDF parser owner (BusinessProfilePdfArtifactExtractor with
engine_profile='pdfium_native', ocr_mode='none', recovery_policy='native_first').
If a canonical same-hash cache already exists under the official derived/ directory, it is
reused read-only with SHA256 validation. Otherwise, a new native cache is generated under
/home/python/Quote/data/QuoteBak/company-profile-6hj-native/ without modifying official
source directories or databases, and with zero network/OCR/model calls.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import statistics
import sys
import time
import types
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO = Path("/home/python/Quote")
HERE = Path(__file__).resolve().parent
BAK = REPO / "data/QuoteBak"
NATIVE_ROOT = BAK / "company-profile-6hj-native"
NETWORK_ATTEMPTS: list[str] = []


def offline_audit_hook(event: str, args: Any) -> None:
    if event in {"socket.getaddrinfo", "socket.connect", "socket.connect_ex", "socket.sendto"}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError(f"6.HJ2 native cache prep forbids network: {event}")
    if event == "open" and args and isinstance(args[0], (str, bytes)):
        path = Path(os.fsdecode(args[0]))
        flags = args[2] if len(args) > 2 and isinstance(args[2], int) else 0
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT):
            resolved = path.resolve()
            if not (
                resolved.is_relative_to(NATIVE_ROOT.resolve())
                or resolved.is_relative_to(HERE.resolve())
                or resolved.is_relative_to((BAK / "company-profile-6hj-b-native-logs").resolve())
                or str(resolved) == "/dev/null"
            ):
                if path.name.endswith(".part") or "derived" in path.parts:
                    raise PermissionError(f"Write outside allowed 6.HJ2 native scope: {path}")


# Avoid importing heavy research.__init__ application dependencies
sys.path.insert(0, str(REPO))
_pkg = types.ModuleType("research")
_pkg.__path__ = [str(REPO / "research")]
sys.modules["research"] = _pkg
sys.addaudithook(offline_audit_hook)

from research.business_profile_pdf_artifacts import (  # noqa: E402
    BusinessProfilePdfArtifactExtractor,
    BusinessProfilePdfArtifactStore,
    ensure_archived_pdf_page_artifact,
)


class QuoteBakNativeStore(BusinessProfilePdfArtifactStore):
    """Redirect newly generated native caches into QuoteBak/company-profile-6hj-native/."""

    def __init__(self, target_root: Path) -> None:
        self.target_root = target_root

    def artifact_path(self, source_pdf_path: str | Path, **kwargs: Any) -> Path:
        original = super().artifact_path(source_pdf_path, **kwargs)
        return self.target_root / original.parent.name / original.name


def sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_environment() -> None:
    for key in ("TMPDIR", "TMP", "TEMP", "SQLITE_TMPDIR"):
        if Path(os.environ.get(key, "")).resolve() != BAK.resolve():
            raise RuntimeError(f"Source scripts/quote_dev_env.sh before execution ({key} mismatch)")
    if not os.path.ismount(BAK) or not os.access(BAK, os.W_OK):
        raise RuntimeError(f"QuoteBak must be mounted and writable: {BAK}")


def validate_artifact(
    store: BusinessProfilePdfArtifactStore,
    artifact_path: Path,
    company: dict[str, Any],
    extractor: BusinessProfilePdfArtifactExtractor,
    parameter_hash: str,
) -> Any:
    artifact = store.read_artifact(
        artifact_path,
        source_file_id=company["asset_id"],
        source_pdf_path=company["source_pdf"],
        expected_content_hash=company["document_version"],
        expected_extractor_version=extractor.extractor_version,
        expected_parameter_hash=parameter_hash,
    )
    if artifact.status == "parse_failed" or artifact.page_count < 1:
        raise ValueError(f"Native parse failed for {company['instrument_id']}: status={artifact.status}")
    if len(artifact.pages) != artifact.page_count:
        raise ValueError(f"Incomplete page inventory for {company['instrument_id']}")
    if any(p.extraction_method == "ocr" for p in artifact.pages):
        raise ValueError(f"Unexpected OCR page in native-only prep: {company['instrument_id']}")
    return artifact


def process_company(
    company: dict[str, Any],
    *,
    extractor: BusinessProfilePdfArtifactExtractor,
    parameter_hash: str,
    original_store: BusinessProfilePdfArtifactStore,
    bak_store: QuoteBakNativeStore,
) -> dict[str, Any]:
    code = company["instrument_id"]
    version = company["document_version"]
    pdf_path = company["source_pdf"]

    canonical_path = original_store.artifact_path(
        pdf_path,
        source_content_hash=version,
        extractor_version=extractor.extractor_version,
        parameter_hash=parameter_hash,
    )
    bak_path = bak_store.artifact_path(
        pdf_path,
        source_content_hash=version,
        extractor_version=extractor.extractor_version,
        parameter_hash=parameter_hash,
    )

    started = time.monotonic()
    warning_count: int | None = None
    if canonical_path.is_file():
        artifact = validate_artifact(original_store, canonical_path, company, extractor, parameter_hash)
        chosen_path = canonical_path
        was_locally_cached = True
        generated_this_run = False
        publication = "original_cache_read_only_reused"
    elif bak_path.is_file():
        artifact = validate_artifact(bak_store, bak_path, company, extractor, parameter_hash)
        chosen_path = bak_path
        was_locally_cached = True
        generated_this_run = False
        publication = "quotebak_native_reused"
    else:
        NATIVE_ROOT.mkdir(parents=True, exist_ok=True)
        result = ensure_archived_pdf_page_artifact(
            {
                "archive_path": pdf_path,
                "content_hash": version,
                "source_file_id": company["asset_id"],
            },
            extractor=extractor,
            store=bak_store,
            target_page_numbers=(),
            ocr_mode="none",
            recovery_policy="native_first",
            cache_backend=None,
            retry_failed_artifact=False,
        )
        chosen_path = Path(result["artifact_path"])
        artifact = validate_artifact(bak_store, chosen_path, company, extractor, parameter_hash)
        if artifact.artifact_hash != result["artifact_hash"]:
            raise RuntimeError(f"Generated artifact hash mismatch for {code}")
        was_locally_cached = False
        generated_this_run = True
        publication = "quotebak_native_generated"
        warning_count = result.get("pypdf_warning_count")

    elapsed = round(time.monotonic() - started, 3)
    return {
        "instrument_id": code,
        "name": company["name"],
        "group": company["group"],
        "role": company["role"],
        "content_hash": version,
        "source_pdf": pdf_path,
        "source_asset_id": company["asset_id"],
        "artifact_path": str(chosen_path),
        "artifact_sha256": sha256_file(chosen_path),
        "artifact_bytes": chosen_path.stat().st_size,
        "artifact_hash": artifact.artifact_hash,
        "owner_version": extractor.extractor_version,
        "parameter_hash": parameter_hash,
        "engine_profile": "pdfium_native",
        "ocr_mode": "none",
        "cache_backend": None,
        "was_locally_cached": was_locally_cached,
        "generated_this_run": generated_this_run,
        "publication": publication,
        "native_identity_hash_validated": True,
        "status": artifact.status,
        "page_count": artifact.page_count,
        "parsed_page_inventory": len(artifact.pages),
        "native_text_pages": sum(p.native_text_status == "extracted" for p in artifact.pages),
        "low_text_pages": list(artifact.low_text_pages),
        "low_text_page_count": len(artifact.low_text_pages),
        "ocr_required_pages": list(artifact.ocr_required_pages),
        "ocr_required_page_count": len(artifact.ocr_required_pages),
        "parser_diagnostics": [d.to_dict() for d in artifact.parser_diagnostics],
        "pypdf_warning_count": warning_count,
        "seconds": elapsed,
    }


def summarize_timings(rows: list[dict[str, Any]]) -> dict[str, Any]:
    secs = [r["seconds"] for r in rows]
    pages = [r["page_count"] for r in rows]
    total_sec = round(sum(secs), 3)
    total_pages = sum(pages)
    return {
        "company_count": len(rows),
        "total_pages": total_pages,
        "mean_pages": round(total_pages / len(rows), 1) if rows else 0.0,
        "min_pages": min(pages) if pages else 0,
        "max_pages": max(pages) if pages else 0,
        "total_parse_seconds": total_sec,
        "mean_seconds": round(statistics.mean(secs), 3) if secs else 0.0,
        "median_seconds": round(statistics.median(secs), 3) if secs else 0.0,
        "min_seconds": min(secs) if secs else 0.0,
        "max_seconds": max(secs) if secs else 0.0,
        "pages_per_second": round(total_pages / total_sec, 2) if total_sec > 0 else 0.0,
        "companies_with_ocr_required_pages": sum(r["ocr_required_page_count"] > 0 for r in rows),
        "total_ocr_required_pages": sum(r["ocr_required_page_count"] for r in rows),
        "companies_with_low_text_pages": sum(r["low_text_page_count"] > 0 for r in rows),
        "companies_with_diagnostics": sum(bool(r["parser_diagnostics"]) for r in rows),
    }


def main() -> None:
    verify_environment()
    logging.basicConfig(level=logging.WARNING)
    cohort_path = HERE / "cohort.json"
    cohort_hash = sha256_file(cohort_path)
    cohort = json.loads(cohort_path.read_text(encoding="utf-8"))
    if len(cohort["companies"]) != 20:
        raise ValueError("Expected exact 20 primary companies in cohort.json")

    primary_list = cohort["companies"]
    multi_reserves = cohort["reserves"]["multiple_businesses"][:2]
    all_targets = list(primary_list) + list(multi_reserves)

    extractor = BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_native")
    parameter_hash = extractor._parameter_hash(set(), ocr_mode="none", recovery_policy="native_first")
    original_store = BusinessProfilePdfArtifactStore()
    bak_store = QuoteBakNativeStore(NATIVE_ROOT)

    started = time.monotonic()
    primary_rows: list[dict[str, Any]] = []
    reserve_rows: list[dict[str, Any]] = []
    for idx, company in enumerate(all_targets, start=1):
        row = process_company(
            company,
            extractor=extractor,
            parameter_hash=parameter_hash,
            original_store=original_store,
            bak_store=bak_store,
        )
        if company["role"] == "primary":
            primary_rows.append(row)
        else:
            reserve_rows.append(row)
        print(
            json.dumps(
                {
                    "index": idx,
                    "total": len(all_targets),
                    "instrument_id": row["instrument_id"],
                    "role": row["role"],
                    "publication": row["publication"],
                    "pages": row["page_count"],
                    "ocr_required": row["ocr_required_page_count"],
                    "seconds": row["seconds"],
                },
                ensure_ascii=False,
            ),
            flush=True,
        )

    if sha256_file(cohort_path) != cohort_hash:
        raise RuntimeError("cohort.json changed during native preparation")

    all_rows = primary_rows + reserve_rows
    cache_index = {
        "schema_version": "company_profile_6hj_native_cache_index.v1",
        "card": "6.HJ2",
        "state": "20_primary_plus_2_multi_reserve_native_validated",
        "prepared_at": datetime.now(timezone.utc).isoformat(),
        "cohort_path": str(cohort_path),
        "input_cohort_sha256": cohort_hash,
        "native_cache_root": str(NATIVE_ROOT),
        "order": [r["instrument_id"] for r in primary_rows],
        "reserve_order": [r["instrument_id"] for r in reserve_rows],
        "assets": {r["instrument_id"]: r for r in primary_rows},
        "reserve_assets": {r["instrument_id"]: r for r in reserve_rows},
        "counts": {
            "primary_validated": len(primary_rows),
            "reserve_validated": len(reserve_rows),
            "total_validated": len(all_rows),
            "reused_official_derived": sum(
                r["publication"] == "original_cache_read_only_reused" for r in all_rows
            ),
            "generated_in_quotebak": sum(
                r["publication"] == "quotebak_native_generated" for r in all_rows
            ),
            "reused_in_quotebak": sum(
                r["publication"] == "quotebak_native_reused" for r in all_rows
            ),
            "parsed_ok": sum(r["status"] == "parsed" for r in all_rows),
        },
        "primary20_timing_summary": summarize_timings(primary_rows),
        "reserve2_timing_summary": summarize_timings(reserve_rows),
        "wall_seconds": round(time.monotonic() - started, 3),
        "network_attempts": NETWORK_ATTEMPTS,
        "model_calls": 0,
        "database_writes": 0,
        "official_derived_writes": 0,
        "parser_source_modified": False,
    }
    out_path = HERE / "cache-index.json"
    out_path.write_text(json.dumps(cache_index, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "state": cache_index["state"],
                "counts": cache_index["counts"],
                "primary20_timing_summary": cache_index["primary20_timing_summary"],
                "cache_index_sha256": sha256_file(out_path),
                "network_attempts": NETWORK_ATTEMPTS,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
