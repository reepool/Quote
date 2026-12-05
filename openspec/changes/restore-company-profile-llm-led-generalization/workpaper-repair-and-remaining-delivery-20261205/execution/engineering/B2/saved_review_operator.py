"""6.GV saved-review adapter. prepare is offline; A alone calls execute after freeze.

No application/review/write loop is duplicated here. Prepared plans are PLANNED.
The root is B2-owned, never A's shared 13-company runtime.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import tarfile

REPO = Path('/home/python/Quote')
ROOT = REPO / 'data/QuoteBak/company-profile-6gv-b2-20261205'
ARCHIVE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/execution/original-execution.tar.gz'
FIXTURES = REPO / 'tests/fixtures/company_profile'
VERSION = 'source_review_saved_response_resume.v1'
FIXTURE_HASHES = {'jinhua':'14b1ca7e2e7e9e387a81af5e06328b526fa02206193f179bfc777d1dd7948cd9',
    'tielong':'2ca6b3b219b802f9e9c527d4957f1094646f8ee2b708f26e6920da05490d28b7'}


def sha(content):
    return hashlib.sha256(content).hexdigest()


def write_new(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as stream:
        json.dump(payload, stream, ensure_ascii=False, indent=2)


def prepare(name, config):
    """Import exact original JSON lineage, then ask the ordinary read owner to plan."""
    from research.company_profile.reads import CompanyProfileReadService, _record_processing_identity
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.task_entry import CompanyProfileTaskPlan, logical_route_snapshot
    from research.company_profile.workpaper_review import workpaper_hash
    from research.company_profile.workpaper import CompanyProfileWorkpaper

    compressed = (FIXTURES / f'review_owner_hint_{name}_6gu.json.gz').read_bytes()
    if sha(compressed) != FIXTURE_HASHES[name]:
        raise ValueError('permanent original response fixture changed')
    fixture = json.loads(gzip.decompress(compressed))
    provenance = fixture['provenance']['original_files']
    archive_sha = sha(ARCHIVE.read_bytes())
    root = ROOT / 'plans' / name
    with tarfile.open(ARCHIVE, 'r:gz') as archive:
        def original(member):
            stream = archive.extractfile(member)
            if stream is None:
                raise ValueError('original archive member missing')
            return stream.read()
        record_bytes = original(provenance['review_record']['relative_path'])
        checkpoint_bytes = original(provenance['review_checkpoint']['relative_path'])
        if sha(record_bytes) != provenance['review_record']['sha256'] or sha(checkpoint_bytes) != provenance['review_checkpoint']['sha256']:
            raise ValueError('original record/checkpoint no longer matches permanent fixture')
        record = CompanyProfileRuntimeRecordV3.model_validate_json(record_bytes)
        identity = _record_processing_identity(record)
        parent_id = identity['workpaper_review_recovery']['base_work_id']
        parent_bytes = original('output/company_profile_common_core.v1/' + parent_id + '.json')
    seed_payload = json.loads(checkpoint_bytes)['review_seed']
    seed = CompanyProfileWorkpaper.model_validate(seed_payload)
    if seed.model_dump(mode='json') != fixture['review_seed']:
        raise ValueError('archive seed differs from portable fixture')
    namespace = root / 'output/company_profile_common_core.v1'
    namespace.mkdir(parents=True, exist_ok=True)
    # New private copies only. Archive is opened read-only and never extracted.
    for work_id, content in ((parent_id,parent_bytes),(record.work_id,record_bytes)):
        with (namespace / (work_id + '.json')).open('xb') as stream:
            stream.write(content)
    descriptor = dict(schema_version=VERSION, original_seed=seed_payload,
        original_seed_sha256=workpaper_hash(seed), source_sha256=archive_sha,
        source_member=provenance['review_checkpoint']['relative_path'],
        response_sha256s=[r['raw_content_sha256'] for r in fixture['responses']],
        approval_reference='User authorized 6.GV merged implementation; A owns final frozen dispatch')
    reader = CompanyProfileReadService(root / 'output')
    recovery = reader.plan_review_recovery(record.report.instrument_id, request_id='6gv-saved-' + name,
        reading_work_id=record.work_id, source_recheck_policy=VERSION, saved_review_input=descriptor)
    plan = dict(schema_version='company_profile_task_plan.v2', run_id='6gv-saved-' + name,
        authorization_status='planned', approval_reference='', action='review_batch',
        instrument_ids=[record.report.instrument_id],
        document_versions={record.report.instrument_id:record.report.document_version},
        knowledge_cutoff='2026-12-05', output_root=str(root / 'output'), checkpoint_root=str(root / 'checkpoints'),
        extract=logical_route_snapshot(config,'semantic_extraction',member_timeout_envelope=True),
        review=logical_route_snapshot(config,'workpaper_review',member_timeout_envelope=True),
        budget=dict(seconds=6000,tokens=1_000_000,physical_requests=8,recoveries=6,
            max_per_logical_request=3,logical_seconds=2700,priced_cost_cny='10',billing_mode='development_unpriced'),
        review_plans=[recovery], section_guide_version=identity['section_guide_version'],
        high_output_compact_mode=True, review_owner_binding_policy='unique_existing_fact_id.v1')
    normalized = CompanyProfileTaskPlan.model_validate_json(json.dumps(plan)).model_dump(mode='json')
    write_new(root / 'task-plan.planned.json', normalized)
    write_new(root / 'source-binding.json', dict(archive=str(ARCHIVE),archive_sha256=archive_sha,
        fixture_sha256=sha(compressed),record_sha256=sha(record_bytes),checkpoint_sha256=sha(checkpoint_bytes),
        parent_record_sha256=sha(parent_bytes), work_id=record.work_id,
        new_model_requests=0, original_error=record.workpaper.quality_review.error,
        response_sha256s=descriptor['response_sha256s']))
    return root / 'task-plan.planned.json'


async def execute(plan_file, *, storage, page_source, started_wall, llm_config):
    """A supplies frozen authorized plan, existing owners/config and shared card clock.

    Source must resolve official public PDF/native cache without fetching. A starts
    13-company dispatch before started_wall+86400; all work ends by +104400.
    This adapter neither creates that clock nor starts the 13-company dispatcher.
    """
    from research.company_profile.task_entry import execute_configured_task

    plan = json.loads(Path(plan_file).read_text())
    if (plan.get('action') != 'review_batch' or len(plan.get('instrument_ids',[])) != 1
        or len(plan.get('review_plans',[])) != 1
        or plan['review_plans'][0].get('source_recheck_policy') != VERSION
        or plan['instrument_ids'][0] not in {'920015.BJ','600125.SH'}
        or plan.get('review_owner_binding_policy') != 'unique_existing_fact_id.v1'
        or plan.get('source_gap_follow_up') or plan['budget']['seconds'] > 6000
        or plan['budget']['tokens'] > 1_000_000 or plan['budget']['physical_requests'] > 8
        or plan['budget']['recoveries'] > 6 or plan['budget']['max_per_logical_request'] > 3
        or plan['budget']['logical_seconds'] > 2700):
        raise ValueError('not the bounded 6.GV saved-review plan')
    return await execute_configured_task(action='review_batch', storage=storage,
        execution_plan_file=plan_file, page_source=page_source, llm_config=llm_config,
        shared_started_wall=started_wall)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['prepare'])
    parser.add_argument('name', choices=sorted(FIXTURE_HASHES))
    parser.add_argument('--config-dir', default=str(REPO / 'config'))
    args = parser.parse_args()
    from utils.config_manager import UnifiedConfigManager
    print(prepare(args.name, UnifiedConfigManager(args.config_dir).get_llm_config()))
