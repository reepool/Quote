"""6.GX offline preparation and a single original-owner review invocation.

Plans remain PLANNED. This module never grants permission or dispatches a batch.
Only prepare() reads the old archive; execute_one() consumes the fresh seed plan.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tarfile

REPO = Path('/home/python/Quote')
CHANGE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization'
HERE = Path(__file__).resolve().parent
GV = CHANGE / 'workpaper-repair-and-remaining-delivery-20261205'
GW = CHANGE / 'workpaper-research-api-and-model-limits-20261206'
CODES = ('000626.SZ', '600926.SH', '300308.SZ', '603882.SH', '300413.SZ', '000157.SZ')
BUDGET = dict(seconds=6000, tokens=1_000_000, physical_requests=12, recoveries=6,
    max_per_logical_request=1, logical_seconds=2700, priced_cost_cny='10',
    billing_mode='development_unpriced')


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()


def save_new(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def import_seed(original, seed, receipts):
    """Keep author/source, remove old review execution/advice, not authored notes.

    Original enrichment target metadata is retained for its actual scope. Its
    immutable parent is a read-lineage dependency, never a model answer.
    """
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3

    raw = original.model_dump(mode='json')
    raw['workpaper'] = seed.model_dump(mode='json')
    raw['workpaper_receipts'] = list(receipts)
    identity = raw['execution']['input_identity']['processing_identity']
    for key in ('workpaper_review_recovery', 'source_recheck_policy', 'current_review_binding',
        'review_existing_draft_hash', 'review_resume_hash', 'review_seed_receipts_hash',
        'workpaper_source_request_context', 'workpaper_extraction_resume_hash'):
        identity.pop(key, None)
    identity['workpaper_review_execution'] = 'deferred'
    identity['workpaper_source_follow_up'] = False
    raw['provider_calls'] = [r['purpose'] for r in receipts]
    return CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(raw))


def prepare(runtime_root, config, *, evidence_root=HERE):
    """Restore exactly six original review inputs, validate bytes, plan offline.

    No full archive extraction, PDF copy, new source parsing or provider call.
    Original selected native/layout pages are checked by seed_material().
    """
    import gzip
    from research.company_profile.reads import CompanyProfileReadService, _record_processing_identity
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3, CompanyProfileResearchWriter
    from research.company_profile.task_entry import CompanyProfileTaskPlan, logical_route_snapshot
    from research.company_profile.workpaper_review import (
        METRIC_LIMIT_POLICY, current_review_draft, prepare_review_recovery, seed_material, workpaper_hash,
    )

    runtime_root = Path(runtime_root).resolve()
    if not runtime_root.is_relative_to(REPO / 'data/QuoteBak') or not runtime_root.name.startswith('company-profile-6gx-b-'):
        raise ValueError('6.GX requires a B-owned QuoteBak root')
    archive_path = GV / 'execution/original-execution.tar.gz'
    residual_path = GW / 'model-residuals.json'
    mapping = json.loads(residual_path.read_text())
    archive_raw = archive_path.read_bytes()
    if sha(archive_raw) != mapping['archive_sha256']:
        raise ValueError('GV original archive changed')
    rows = {}
    with tarfile.open(archive_path, 'r:gz') as archive:
        def original(member, expected=None):
            stream = archive.extractfile(member)
            if stream is None:
                raise ValueError('missing original member: ' + member)
            raw = stream.read()
            if expected and sha(raw) != expected:
                raise ValueError('original member changed: ' + member)
            return raw

        assets = json.loads(original('remaining13/source/assets.json'))
        caches = json.loads(original('remaining13/source/cache-index.json'))['assets']
        for work_id, descriptor in mapping['records'].items():
            code = descriptor['instrument_id']
            if code not in CODES:
                continue
            record_raw = original(descriptor['member'], descriptor['sha256'])
            record = CompanyProfileRuntimeRecordV3.model_validate_json(record_raw)
            seed, resume, receipts = prepare_review_recovery(record, source_recheck_policy=METRIC_LIMIT_POLICY)
            if resume is not None or seed.quality_review is not None or seed.use_review is not None:
                raise ValueError('fresh initial review must not retain prior opinions')
            wire_ref = next(c for c in descriptor['calls'] if c['purpose'] == 'review_profile_workpaper')
            wire_raw = original(wire_ref['physical_receipt_member'], wire_ref['physical_receipt_sha256'])
            wire = json.loads(wire_raw)
            wire_input = json.loads(wire['request']['messages'][-1]['content'])
            # Old v10 fell through the pre-GW evidence branch and omitted author
            # limitations. Compare that exact former payload, then retain the
            # original author notes in the imported seed for corrected v10.
            former_draft = current_review_draft(seed)
            if json_bytes(former_draft) != json_bytes(wire_input['draft']):
                raise ValueError('reconstructed draft differs from original initial wire: ' + code)
            asset, cache = assets[code], caches[code]
            if sha(Path(asset['path']).read_bytes()) != seed.report.document_version:
                raise ValueError('official PDF changed')
            cache_raw = Path(cache['artifact_path']).read_bytes()
            if sha(cache_raw) != cache['artifact_sha256']:
                raise ValueError('original native cache changed')
            native = json.loads(gzip.decompress(cache_raw))['pages']
            rebound, packet, _ = seed_material(seed, report=seed.report,
                source_pdf_path=asset['path'], native_pages=native, real=True)
            if workpaper_hash(rebound) != workpaper_hash(seed):
                raise ValueError('new source binding changes original author seed: ' + code)
            if packet.model_text() != wire_input['source_text']:
                raise ValueError('reconstructed full source differs from original review wire: ' + code)
            imported = import_seed(record, seed, receipts)
            stock_root = runtime_root / code
            writer = CompanyProfileResearchWriter(stock_root / 'output')
            dependencies = []
            enrichment = _record_processing_identity(imported).get('workpaper_enrichment')
            if enrichment:
                link = enrichment
                while link:
                    parent_id = link['base_work_id']
                    parent_member = 'remaining13/output/company_profile_common_core.v1/' + parent_id + '.json'
                    parent_raw = original(parent_member)
                    parent = CompanyProfileRuntimeRecordV3.model_validate_json(parent_raw)
                    if workpaper_hash(parent.workpaper) != link['base_workpaper_sha256']:
                        raise ValueError('original supplemental parent hash changed')
                    writer.persist(parent)
                    dependencies.append(dict(member=parent_member, sha256=sha(parent_raw), work_id=parent_id,
                        role='immutable read lineage only; never sent as model draft'))
                    parent_identity = _record_processing_identity(parent)
                    link = parent_identity.get('workpaper_review_recovery') or parent_identity.get('workpaper_enrichment')
            writer.persist(imported)
            plan = CompanyProfileReadService(stock_root / 'output').plan_review_recovery(code,
                request_id='6gx-review-' + code, reading_work_id=imported.work_id)
            if plan['state'] != 'planned' or plan['review_follow_up']['resume_mode'] != 'review_saved_draft':
                raise ValueError('not a fresh saved-draft initial review')
            proposed = dict(schema_version='company_profile_task_plan.v2',
                run_id='6gx-review-' + code, authorization_status='planned', approval_reference='',
                action='review_batch', instrument_ids=[code],
                document_versions={code:seed.report.document_version}, knowledge_cutoff='2026-12-06',
                output_root=str(stock_root / 'output'), checkpoint_root=str(stock_root / 'checkpoints'),
                extract=logical_route_snapshot(config, 'semantic_extraction', member_timeout_envelope=True),
                review=logical_route_snapshot(config, 'workpaper_review', member_timeout_envelope=True),
                budget=BUDGET, review_plans=[plan],
                section_guide_version=seed.generation.section_guide_version,
                review_owner_binding_policy='unique_existing_fact_id.v1', high_output_compact_mode=True)
            normalized = CompanyProfileTaskPlan.model_validate_json(json.dumps(proposed)).model_dump(mode='json')
            plan_path = Path(evidence_root) / 'plans' / (code + '.planned.json')
            save_new(plan_path, normalized)
            rows[code] = dict(original_record_member=descriptor['member'],
                original_record_sha256=descriptor['sha256'], original_work_id=work_id,
                original_initial_wire_member=wire_ref['physical_receipt_member'],
                original_initial_wire_sha256=wire_ref['physical_receipt_sha256'],
                original_draft_sha256=workpaper_hash(seed),
                original_wire_draft_sha256=sha(json_bytes(wire_input['draft'])),
                full_source_text_sha256=sha(packet.model_text().encode()),
                original_author_generation=seed.generation.model_dump(mode='json'),
                author_limitations_preserved=list(seed.limitations),
                evidence_sha256=sha(json_bytes([e.model_dump(mode='json') for e in seed.evidence])),
                imported_workpaper_sha256=workpaper_hash(imported.workpaper),
                draft_matches_original_initial_wire=True, full_source_matches_original_initial_wire=True,
                asset=asset, native_cache=cache, dependencies=dependencies,
                original_enrichment_scope_preserved=bool(enrichment),
                original_review_receipts_in_new_seed=0,
                plan_path=str(plan_path.relative_to(REPO)), plan_sha256=sha(json_bytes(normalized)))
    if set(rows) != set(CODES):
        raise ValueError('not exactly the six approved original authors')
    manifest = dict(state='planned_not_authorized', archive=str(archive_path.relative_to(REPO)),
        archive_sha256=sha(archive_raw), mapping_sha256=sha(residual_path.read_bytes()),
        runtime_root=str(runtime_root), order=list(CODES), records=rows,
        group_limits=dict(seconds=18600, tokens=6_000_000, physical_requests=72,
            max_in_flight=2, priced_cost_cny='60', unpriced_cost='unknown'),
        new_network_requests=0, new_model_requests=0,
        shared_clock='A operator supplies one absolute card deadline; no 6.GV hardcoded shared clock',
        sending_requires='new explicit resource approval, independent A freeze, network preflight and final code/config freeze')
    save_new(Path(evidence_root) / 'input-manifest.json', manifest)
    return manifest


def dependencies_for_one(code, *, config_dir=REPO/'config'):
    """Private real storage, exact saved native source and ordinary LLM config.

    Construction is offline. No test transport, fake frontier announcement,
    provider factory or credential override is used by this real-run adapter.
    """
    import gzip
    from research.storage import ResearchStorageManager
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from utils.config_manager import ResearchConfig, ResearchStorageConfig, UnifiedConfigManager

    if code not in CODES:
        raise ValueError('not a 6.GX stock')
    manifest = json.loads((HERE/'input-manifest.json').read_text())
    binding = manifest['records'][code]
    plan = json.loads((REPO/binding['plan_path']).read_text())
    stock_root = Path(plan['output_root']).parent
    if (not stock_root.parent.is_relative_to(REPO/'data/QuoteBak')
        or not stock_root.parent.name.startswith('company-profile-6gx-b-')
        or stock_root.name != code):
        raise ValueError('real dependencies require the prepared private root')
    record_file = Path(plan['output_root'])/'company_profile_common_core.v1'/(binding['original_work_id']+'.json')
    record = CompanyProfileRuntimeRecordV3.model_validate_json(record_file.read_text())
    if sha(record.workpaper.model_dump_json().encode()) != binding['original_draft_sha256']:
        raise ValueError('prepared original seed changed')
    cache = binding['native_cache']
    raw = Path(cache['artifact_path']).read_bytes()
    if (sha(raw) != cache['artifact_sha256']
        or sha(Path(binding['asset']['path']).read_bytes()) != record.report.document_version):
        raise ValueError('saved official PDF/native cache changed')
    native = json.loads(gzip.decompress(raw))['pages']
    db = str(stock_root/'research.db')
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(
        db_path=db, financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(stock_root/'quotes.db'), attach_quotes_db=False)))
    storage.initialize()
    register_business_profile_shared_annual_report_asset(storage=storage,asset=binding['asset'])

    def page_source(item):
        if item.get('instrument_id') not in (None, code):
            raise ValueError('source adapter cannot cross the one-stock scope')
        return dict(report=record.report,pages=native,source_pdf_path=binding['asset']['path'])

    return dict(storage=storage,page_source=page_source,
        llm_config=UnifiedConfigManager(str(config_dir)).get_llm_config())


async def execute_one(plan_file, *, storage, page_source, llm_config):
    """One ordinary configured invocation; no batch, recovery or write loop here.

    A owns the group clock, two-in-flight admission, aggregate ledger and stop
    decision. This function cannot authorize any PLANNED plan.
    """
    from research.company_profile.task_entry import CompanyProfileTaskPlan, execute_configured_task

    path = Path(plan_file)
    plan = CompanyProfileTaskPlan.model_validate_json(path.read_text())
    if (plan.action != 'review_batch' or len(plan.instrument_ids) != 1
        or plan.instrument_ids[0] not in CODES or len(plan.review_plans) != 1
        or plan.source_gap_follow_up or plan.authorization_status != 'authorized'
        or not plan.high_output_compact_mode
        or plan.review_owner_binding_policy != 'unique_existing_fact_id.v1'
        or plan.budget.model_dump(mode='json') != BUDGET
        or plan.review_plans[0]['review_follow_up']['resume_mode'] != 'review_saved_draft'):
        raise ValueError('not an explicitly authorized bounded 6.GX fresh source review')
    return await execute_configured_task(action='review_batch', storage=storage,
        execution_plan_file=path, page_source=page_source, llm_config=llm_config)
