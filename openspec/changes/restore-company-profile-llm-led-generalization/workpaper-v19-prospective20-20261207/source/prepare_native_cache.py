"""Fill only this fixed cohort's missing native caches via the original owner.

Run with the existing Quote Python environment and quote_dev_env.sh. All parser
staging and .part files stay in a fresh QuoteBak/company-profile-6gz-source-* root.
Only fully validated compressed artifacts are copied to absent canonical paths.
No model, network, source PDF copy, database or parser implementation mutation.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
import types
from datetime import datetime, timezone

REPO = Path("/home/python/Quote")
HERE = Path(__file__).resolve().parent
TMP_ROOT = REPO / "data/QuoteBak"
NETWORK_ATTEMPTS: list[str] = []
PART_WRITES: list[str] = []


def offline(event, args):
    if event in {"socket.getaddrinfo", "socket.connect", "socket.connect_ex", "socket.sendto"}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError("6.GZ source preparation: no network")
    if event == "open" and isinstance(args[0], (str, bytes)):
        path = Path(os.fsdecode(args[0]))
        flags = args[2] if len(args) > 2 and isinstance(args[2], int) else 0
        if path.name.endswith(".part") and flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT):
            if not path.resolve().is_relative_to(TMP_ROOT) or not any(
                p.startswith("company-profile-6gz-source-") for p in path.parts
            ):
                raise PermissionError(f".part outside own QuoteBak stage: {path}")
            PART_WRITES.append(str(path))


# Avoid research.__init__ importing unrelated DB/provider applications in both
# the operator and its spawn workers. All actual PDF modules remain unchanged.
sys.path.insert(0, str(REPO))
package = types.ModuleType("research")
package.__path__ = [str(REPO / "research")]
sys.modules["research"] = package
sys.addaudithook(offline)

from research.business_profile_pdf_artifacts import (  # noqa: E402
    BusinessProfilePdfArtifactExtractor,
    BusinessProfilePdfArtifactStore,
    ensure_archived_pdf_page_artifact,
)


class StagedStore(BusinessProfilePdfArtifactStore):
    """Override only the destination path; extraction/write/read checks are original."""

    def __init__(self, stage: Path):
        self.stage = stage

    def artifact_path(self, source_pdf_path, **kwargs):
        original = super().artifact_path(source_pdf_path, **kwargs)
        return self.stage / original.parent.name / original.name


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def publish_absent(staged: Path, canonical: Path) -> str:
    """Copy through an exclusive file handle: never truncate any existing target."""
    staged_hash = sha256(staged)
    canonical.parent.mkdir(parents=True, exist_ok=True)
    try:
        destination = canonical.open("xb")
    except FileExistsError:
        if sha256(canonical) != staged_hash:
            raise RuntimeError(f"Concurrent/pre-existing canonical bytes differ; preserved: {canonical}")
        return "concurrent_identical_reused"
    identity = os.fstat(destination.fileno())
    try:
        # copyfileobj is the no-clobber equivalent of copyfile: xb holds the
        # exact newly created inode even if another publisher races this call.
        with destination, staged.open("rb") as source:
            shutil.copyfileobj(source, destination)
            destination.flush()
            os.fsync(destination.fileno())
        current = canonical.stat()
        if (current.st_dev, current.st_ino) != (identity.st_dev, identity.st_ino):
            raise RuntimeError(f"Canonical identity changed during copy; preserved: {canonical}")
        if sha256(canonical) != staged_hash:
            raise RuntimeError(f"Canonical byte hash mismatch: {canonical}")
    except BaseException:
        # Remove only our own incomplete exclusive target, never an old/racing file.
        if canonical.exists():
            current = canonical.stat()
            if (current.st_dev, current.st_ino) == (identity.st_dev, identity.st_ino):
                canonical.unlink()
        raise
    return "new_canonical_published"


def validate(store, path, company, extractor, parameters):
    artifact = store.read_artifact(
        path, source_file_id=company["source"]["asset_id"],
        source_pdf_path=company["source_pdf"],
        expected_content_hash=company["document_version"],
        expected_extractor_version=extractor.extractor_version,
        expected_parameter_hash=parameters,
    )
    if artifact.status == "parse_failed" or artifact.page_count < 1:
        raise ValueError(f"Native parse failed: {company['instrument_id']}")
    if len(artifact.pages) != artifact.page_count:
        raise ValueError(f"Incomplete native page inventory: {company['instrument_id']}")
    if any(p.extraction_method == "ocr" for p in artifact.pages):
        raise ValueError("Unexpected OCR in native-only preparation")
    return artifact


def run(scratch: Path):
    cohort_path = HERE / "cohort.json"
    cohort_hash = sha256(cohort_path)
    cohort = json.loads(cohort_path.read_text())
    if len(cohort["companies"]) != 20 or not cohort["selection_locked"]:
        raise ValueError("A fixed20 metadata cohort is required")
    extractor = BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_native")
    parameters = extractor._parameter_hash(set(), ocr_mode="none", recovery_policy="native_first")
    original, staged_store = BusinessProfilePdfArtifactStore(), StagedStore(scratch / "stage")
    rows = []
    started = time.monotonic()
    for company in cohort["companies"]:
        code, version = company["instrument_id"], company["document_version"]
        canonical = original.artifact_path(
            company["source_pdf"], source_content_hash=version,
            extractor_version=extractor.extractor_version, parameter_hash=parameters,
        )
        old = company["existing_native_cache"]
        before = time.monotonic()
        generated = False
        if canonical.is_file():
            file_hash = sha256(canonical)
            if old and not any(c["path"] == str(canonical) and c["sha256"] == file_hash for c in old):
                raise RuntimeError(f"Originally frozen cache changed; preserved: {code}")
            artifact = validate(original, canonical, company, extractor, parameters)
            publication = "original_cache_read_only_reused" if old else "concurrent_cache_read_only_reused"
            warning_count = None
        else:
            if old:
                raise RuntimeError(f"Originally frozen cache missing: {code}")
            result = ensure_archived_pdf_page_artifact(
                {"archive_path": company["source_pdf"], "content_hash": version,
                 "source_file_id": company["source"]["asset_id"]},
                extractor=extractor, store=staged_store, target_page_numbers=(),
                ocr_mode="none", recovery_policy="native_first", cache_backend=None,
                retry_failed_artifact=False,
            )
            staged_path = Path(result["artifact_path"])
            artifact = validate(original, staged_path, company, extractor, parameters)
            if artifact.artifact_hash != result["artifact_hash"]:
                raise RuntimeError(f"Stage artifact differs from owner result: {code}")
            publication = publish_absent(staged_path, canonical)
            final = validate(original, canonical, company, extractor, parameters)
            if final.artifact_hash != artifact.artifact_hash or sha256(canonical) != sha256(staged_path):
                raise RuntimeError(f"Published identity differs from validated stage: {code}")
            artifact = final
            generated = True
            warning_count = result["pypdf_warning_count"]
            # This is our source-text staging copy, now redundant with canonical.
            staged_path.unlink()
        rows.append({
            "instrument_id": code, "content_hash": version, "source_pdf": company["source_pdf"],
            "source_asset_id": company["source"]["asset_id"],
            "artifact_path": str(canonical), "artifact_sha256": sha256(canonical),
            "artifact_hash": artifact.artifact_hash, "owner_version": extractor.extractor_version,
            "parameter_hash": parameters, "engine_profile": "pdfium_native", "ocr_mode": "none",
            "cache_backend": None, "publication": publication, "generated_this_run": generated,
            "native_identity_hash_validated": True, "status": artifact.status,
            "page_count": artifact.page_count, "parsed_page_inventory": len(artifact.pages),
            "native_text_pages": sum(p.native_text_status == "extracted" for p in artifact.pages),
            "low_text_pages": artifact.low_text_pages, "ocr_required_pages": artifact.ocr_required_pages,
            "parser_diagnostics": [d.to_dict() for d in artifact.parser_diagnostics],
            "pypdf_warning_count": warning_count, "seconds": round(time.monotonic() - before, 3),
        })
        print(json.dumps({"instrument_id": code, "state": publication, "pages": artifact.page_count,
                          "status": artifact.status, "completed": len(rows)}, ensure_ascii=False), flush=True)
    if sha256(cohort_path) != cohort_hash:
        raise RuntimeError("Cohort changed during fixed native preparation")
    return {
        "schema_version": "company_profile_6gz_native_cache_index.v1",
        "state": "20_native_artifacts_identity_hash_validated",
        "prepared_at": datetime.now(timezone.utc).isoformat(),
        "cohort_path": str(cohort_path), "input_cohort_sha256": cohort_hash,
        "order": cohort["order"], "assets": {r["instrument_id"]: r for r in rows},
        "counts": {"validated": len(rows), "new_canonical": sum(r["publication"] == "new_canonical_published" for r in rows),
                   "original_read_only_reused": sum(r["publication"] == "original_cache_read_only_reused" for r in rows),
                   "parsed": sum(r["status"] == "parsed" for r in rows),
                   "has_native_diagnostics": sum(bool(r["parser_diagnostics"]) for r in rows)},
        "seconds": round(time.monotonic() - started, 3),
        "network_attempts": NETWORK_ATTEMPTS, "model_calls": 0, "database_writes": 0,
        "parser_source_modified": False, "original_pdf_copied": False,
        "part_write_count": len(PART_WRITES),
        "part_write_paths": sorted(set(PART_WRITES)),
        "part_write_location": "only own QuoteBak stage, enforced by audit hook",
        "copy_semantics": "exclusive xb + copyfileobj; target races compare SHA256, never truncate old files",
        "limitations": ["Native identity/page inventory validation is not selected-source/TOC/semantic quality validation.",
                         "Original parser diagnostics, blank/low-text/OCR-required pages remain; no OCR run or semantic completeness claim.",
                         "B2 must rerun verify_inputs and update its own planned readiness; no new model/run authorization."],
    }


def main():
    if HERE.joinpath("cache-index.json").exists():
        raise FileExistsError("cache-index.json already exists; preserve the receipt")
    if Path(os.environ.get("TMPDIR", "")).resolve() != TMP_ROOT:
        raise RuntimeError("Source scripts/quote_dev_env.sh before execution")
    logging.basicConfig(level=logging.WARNING)
    with tempfile.TemporaryDirectory(prefix="company-profile-6gz-source-native-", dir=TMP_ROOT) as temporary:
        scratch = Path(temporary)
        result = run(scratch)
        result["cleanup"] = {"temporary_root": str(scratch), "remove_after_success": True,
                             "remaining_staged_cache_files": len(list(scratch.rglob("*.json.gz")))}
    result["cleanup"]["temporary_root_exists_after_exit"] = scratch.exists()
    with (HERE / "cache-index.json").open("x") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
        output.write("\n")
    print(json.dumps({"state": result["state"], "counts": result["counts"],
                      "cache_index": str(HERE / "cache-index.json")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
