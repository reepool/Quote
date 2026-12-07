"""Read-only check of real fixed20 native artifacts and the original v11 TOC index.

Does not parse uncached PDFs, select chapters, invoke a task/model, or generate facts.
B1 owns the one shared-parser cache fill. Re-run only when those inputs change.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path
import sys
import tempfile

from controlled_verify import bootstrap, canonical, offline, NETWORK

HERE = Path(__file__).resolve().parent


def verify():
    from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactExtractor, BusinessProfilePdfArtifactStore
    from research.company_profile.models import ReportIdentity
    from research.company_profile.workpaper_sections import index_sections

    source = HERE.parent/'source/cohort.json'
    raw = source.read_bytes()
    cohort = json.loads(raw)
    cache_index_path=HERE.parent/'source/cache-index.json'
    cache_index_raw=cache_index_path.read_bytes() if cache_index_path.exists() else None
    cache_index=json.loads(cache_index_raw) if cache_index_raw else {}
    if cache_index and cache_index['input_cohort_sha256']!=hashlib.sha256(raw).hexdigest():
        raise ValueError('B1 cache index belongs to another cohort version')
    extractor, store = BusinessProfilePdfArtifactExtractor(), BusinessProfilePdfArtifactStore()
    parameters = extractor._parameter_hash(set(), ocr_mode='none', recovery_policy='native_first')
    rows = []
    for company in cohort['companies']:
        code, version, pdf = company['instrument_id'], company['document_version'], company['source_pdf']
        path = store.artifact_path(pdf, source_content_hash=version,
            extractor_version=extractor.extractor_version, parameter_hash=parameters)
        row = dict(instrument_id=code, document_version=version, source_pdf=pdf,
            expected_original_owner_native=str(path), extractor_version=extractor.extractor_version,
            parameter_hash=parameters, state='awaiting_B1_original_native_cache',
            model_calls=0, task_executed=False, semantic_output=False)
        if path.is_file():
            try:
                file_hash = hashlib.sha256(path.read_bytes()).hexdigest()
                if cache_index:
                    reference=cache_index['assets'][code]
                    if (reference['content_hash']!=version or reference['artifact_path']!=str(path)
                        or reference['artifact_sha256']!=file_hash):
                        raise ValueError('actual native file differs from B1 frozen cache index')
                artifact = store.read_artifact(path, source_pdf_path=pdf, expected_content_hash=version,
                    expected_extractor_version=extractor.extractor_version, expected_parameter_hash=parameters)
                asset = company['source']
                report = ReportIdentity(instrument_id=code, report_id=asset['asset_id'],
                    document_version=version, report_period=asset['report_period'], published_at=asset['published_at'])
                pages = [dict(page=int(p.page_number), text=str(p.text or ''),
                    readable=p.native_text_status=='extracted' and bool(str(p.text or '').strip())) for p in artifact.pages]
                sections = index_sections(pages, legacy_numbered_only=False, exclude_footer_labels=True,
                    nested_parenthetical_items=True, include_report_definitions=True)
                if artifact.status=='parse_failed' or not pages or not sections:
                    raise ValueError('original native artifact has no usable page/section input')
                row.update(state='real_native_schema_and_v11_directory_verified',
                    cache_file_sha256=file_hash,artifact_hash=artifact.artifact_hash,
                    report_identity_sha256=hashlib.sha256(canonical(report.model_dump(mode='json'))).hexdigest(),
                    native_pages=len(pages),readable_pages=sum(p['readable'] for p in pages),
                    directory_sections=len(sections),directory_sha256=hashlib.sha256(canonical([s.summary() for s in sections])).hexdigest(),
                    artifact_status=artifact.status)
                payload=artifact.to_dict()
                row.update(parser_diagnostics=payload.get('parser_diagnostics',[]),
                    low_text_pages=payload.get('low_text_pages',[]),ocr_required_pages=payload.get('ocr_required_pages',[]),
                    diagnostics=payload.get('diagnostics',[]),
                    full_native_readability_claim=False)
            except (OSError,ValueError,RuntimeError,KeyError) as exc:
                row.update(state='input_blocked',error_type=type(exc).__name__,error=str(exc))
        rows.append(row)
    ready=sum(r['state']=='real_native_schema_and_v11_directory_verified' for r in rows)
    result=dict(state='real_fixed20_input_observation_only',cohort_sha256=hashlib.sha256(raw).hexdigest(),
        B1_cache_index_sha256=hashlib.sha256(cache_index_raw).hexdigest() if cache_index_raw else None,
        B1_cache_counts=cache_index.get('counts'),
        companies=rows,real_pdf_native_schema_directory_verified=ready,not_yet_verified=20-ready,
        companies_with_native_diagnostics=[r['instrument_id'] for r in rows if r.get('parser_diagnostics')],
        diagnostic_scope='Native diagnostics, OCR-needed and low-text page identities remain explicit. Identity/schema/directory success does not assert every page is readable or numerically usable; no OCR or selected-layout recovery is executed here.',
        network_attempts=NETWORK,model_calls=0,new20_semantic_outputs=0,
        old_fixture_is_not_real20_parse_evidence=True,
        ordinary_entry_path=['execute_configured_task -> CompanyProfileTaskService',
            'OfficialAnnualReportPageSource -> ensure_archived_pdf_page_artifact',
            'BusinessProfilePdfArtifactExtractor / BusinessProfilePdfArtifactStore.read_artifact',
            'ReportIdentity -> v11 index_sections -> later authorized model chapter selection',
            'later selected-layout/source binding, v11 extraction and v19 review'],
        uncached_behavior='The same original owner creates missing native artifacts from the bound original PDF; no existing cache is a required task-plan input. This code path is implemented, but each unparsed PDF remains unverified until B1 produces an actual original-owner receipt/cache.',
        later_limits='Native/schema/TOC validation does not prove selected chapter layout, LLM selection quality, citation binding, content completeness or20-company automatic quality. Those are not exercised here.')
    (HERE/'input-readiness.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    return result


if __name__=='__main__':
    sys.addaudithook(offline)
    with tempfile.TemporaryDirectory(prefix='company-profile-6gz-engineering-') as scratch:
        os.environ['QUOTE_DEV_LOG_DIR']=str(Path(scratch)/'logs')
        bootstrap()
        result=verify()
        logging.shutdown()
        print(json.dumps({k:result[k] for k in ('real_pdf_native_schema_directory_verified','not_yet_verified','network_attempts','model_calls')}))
