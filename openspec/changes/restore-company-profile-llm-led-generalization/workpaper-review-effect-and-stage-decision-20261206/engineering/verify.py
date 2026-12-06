"""6.GX B: offline real-input preparation and one configured controlled slice."""
from __future__ import annotations

import asyncio
from dataclasses import replace
import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import types
from unittest.mock import patch

REPO = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(REPO))
from review_operator import json_bytes, prepare, save_new, sha  # noqa: E402


def bootstrap():
    # As with the retained GV readonly helper, bypass package re-export facades
    # only. Actual task/service/provider/review/writer/read implementations load
    # from current files, not mocks. This avoids unrelated Telegram startup.
    for name in ('research', 'research.company_profile', 'utils'):
        package = types.ModuleType(name)
        package.__path__ = [str(REPO.joinpath(*name.split('.')))]
        sys.modules[name] = package
    sys.modules['utils'].date_utils_logger = logging.getLogger('6gx.offline')


NETWORK_ATTEMPTS = []


def offline(event, args):
    if event in {'socket.getaddrinfo', 'socket.connect', 'socket.connect_ex', 'socket.sendto'}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError('6.GX engineering preparation forbids network: ' + event)


def controlled_slice(manifest, root, configuration):
    """Original configured plan/provider/meter/service/writer, fake transport only."""
    import research.company_profile.task_entry as task_entry
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_elements
    from research.company_profile.workpaper_review import workpaper_hash
    from research.storage import ResearchStorageManager
    from utils.config_manager import ResearchConfig, ResearchStorageConfig
    from tests.unit.test_utils.test_llm_gateway import _response
    from utils.llm.testing import ScriptedTransport
    from research.business_profile_production_operations import BusinessProfileAnnouncementFrontierRepository
    from tests.unit.test_research.test_business_profile_production_operations import _announcement
    import gzip

    code = '600926.SH'
    binding = manifest['records'][code]
    proposed = json.loads((REPO / binding['plan_path']).read_text())
    source_file = Path(proposed['output_root']) / 'company_profile_common_core.v1' / (binding['original_work_id'] + '.json')
    seed_record = CompanyProfileRuntimeRecordV3.model_validate_json(source_file.read_text())
    seed = seed_record.workpaper
    # An unrelated valid narrative is the controlled transport target. No A
    # target/control list or semantic answer is used, and the candidate is exact.
    facts = {f.fact_id:(name, f) for name, e in workpaper_elements(seed).items() for f in e.facts}
    element, target = next((name, f) for name, f in facts.values() if not f.metrics)
    candidate = target.model_dump(mode='json')
    initial = dict(reviewed_fact_ids=list(facts), findings=[dict(finding_id='controlled-6gx',
        element=element, severity='material', issue_type='other', action='correct',
        affected_fact_id=target.fact_id, evidence_ids=list(target.evidence_ids),
        explanation='Controlled offline branch exercise, not a source-quality verdict.')])
    final = dict(checked_fact_ids=[target.fact_id], checks=[dict(fact_id=target.fact_id,
        accepted=True, evidence_ids=list(target.evidence_ids),
        explanation='Controlled final for unchanged candidate; no model-quality claim.')])
    transport = ScriptedTransport([_response(initial), _response({'repaired_facts':[candidate]}), _response(final)])
    # Same configured models/pools/caps/timeouts, in-memory credential name only.
    # ScriptedTransport is the sole supplier boundary replacement.
    config = replace(configuration, profiles={name:replace(p, api_key_env='TEST_LLM_KEY')
        for name, p in configuration.profiles.items()})
    run = root / 'controlled'
    copied = run / 'output/company_profile_common_core.v1'
    copied.mkdir(parents=True,exist_ok=True)
    shutil.copy2(source_file, copied / source_file.name)
    proposed.update(authorization_status='authorized', approval_reference='OFFLINE CONTROLLED TRANSPORT ONLY; not external authorization',
        run_id='6gx-controlled', output_root=str(run/'output'), checkpoint_root=str(run/'checkpoints'),
        extract=task_entry.logical_route_snapshot(config,'semantic_extraction',member_timeout_envelope=True),
        review=task_entry.logical_route_snapshot(config,'workpaper_review',member_timeout_envelope=True))
    plan_path = run / 'controlled.plan.json'
    if not plan_path.exists():
        save_new(plan_path, proposed)
    db = str(run/'research.db')
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(
        db_path=db, financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(run/'quotes.db'), attach_quotes_db=False)))
    storage.initialize()
    BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(instrument={
        'instrument_id':code, 'symbol':code.split('.')[0], 'exchange':'SSE'},
        record=_announcement('6gx-'+code, '公司2025年年度报告', published_at=seed.report.published_at))
    cache = binding['native_cache']
    native = json.loads(gzip.decompress(Path(cache['artifact_path']).read_bytes()))['pages']
    clients = []
    real_client = task_entry.LlmClient

    def factory(current_config, *, physical_budget):
        client = real_client(current_config, physical_budget=physical_budget, transport=transport)
        clients.append(client)
        return client

    def source(item):
        return dict(report=seed.report, pages=native, source_pdf_path=binding['asset']['path'])

    from review_operator import execute_one
    execution_root = run/'checkpoints/executions/6gx-controlled'
    if (execution_root/'result.json').exists():
        result = json.loads((execution_root/'result.json').read_text())
        for receipt in sorted((execution_root/'receipts').glob('*.json')):
            row = json.loads(receipt.read_text())
            transport.calls.append(dict(payload=row['request']))
    else:
        with patch.dict(os.environ, {'TEST_LLM_KEY':'offline-controlled-only'}), \
             patch.object(task_entry, 'load_project_environment', lambda:None), \
             patch.object(task_entry, 'LlmClient', factory):
            result = asyncio.run(execute_one(plan_path, storage=storage, page_source=source, llm_config=config))
    assert result['state'] == 'completed', result
    assert len(transport.calls) == 3, result
    reader = CompanyProfileReadService(run/'output')
    projection = reader.research_profile(code)
    current = reader._latest_by_instrument(work_id=projection['latest_reading_work_id'], include_enrichments=True)[code]
    quality = current.workpaper.quality_review
    assert quality is not None and quality.error is None, quality
    assert len(quality.findings) == 1
    assert quality.findings[0].resolution == 'corrected_pending_trust'
    assert current.workpaper.generation == seed.generation
    assert current.workpaper.evidence == seed.evidence
    assert current.workpaper.reading_scope == seed.reading_scope
    stages = [r['purpose'] for r in current.workpaper_receipts if r.get('receipt_origin') != 'retained_receipt']
    assert stages == ['review_profile_workpaper','repair_profile_workpaper','verify_profile_workpaper_repair'], stages
    first = json.loads(transport.calls[0]['payload']['messages'][-1]['content'])
    assert sha(first['source_text'].encode()) == binding['full_source_text_sha256']
    # Fixed v10 correctly preserves author limitations omitted by the old bug.
    from research.company_profile.workpaper_review import current_review_draft
    assert first['draft'] == current_review_draft(seed, include_limitations=True)
    assert 'source_request_context' not in first
    requests = [c['payload'] for c in transport.calls]
    assert all('reviewed_fact_ids' not in json.loads(c['messages'][-1]['content']) for c in requests)
    if (run/'export/annual_profiles.json').exists():
        exported = reader.query((code,))
    else:
        exported = reader.export((code,),run/'export')
    fresh = CompanyProfileReadService(run/'output').research_profile(code)
    assert projection == fresh
    assert exported['profiles'] == reader.query((code,))['profiles']
    assert json.loads((run/'export/annual_profiles.json').read_text())['profiles'][0] == projection
    assert sha(source_file.read_bytes()) == sha((copied/source_file.name).read_bytes())
    ledger = json.loads(Path(result['execution_plan']['budget_path']).read_text())
    assert ledger['physical_requests'] == 3 if 'physical_requests' in ledger else len(ledger['attempts']) == 3
    wire_hashes = [sha(json_bytes(call['payload'])) for call in transport.calls]
    return dict(state='passed', instrument_id=code, controlled_only=True,
        original_configured_entry=True, provider_meter_writer_reader_unchanged=True,
        controlled_physical_requests=3, real_model_requests=0, semantic_quality_assessed=False,
        stages=stages, nonempty_fact_count=len(facts), controlled_target=target.fact_id,
        candidate_is_unchanged_author_fact=True, author_generation_preserved=True,
        original_source_text_preserved=True, author_limitations_preserved=True,
        current_work_id=current.work_id, current_workpaper_sha256=workpaper_hash(current.workpaper),
        initial_wire_hash=wire_hashes[0], controlled_wire_hashes=wire_hashes,
        configured_plan=proposed, execution_result=result, ledger=ledger,
        query_export_fresh_equal=True)


def reference_presence(manifest):
    """A-only existence/content comparison; never part of runtime/model inputs."""
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_elements

    reference_path = HERE.parent/'reference-contract.json'
    reference = json.loads(reference_path.read_text())
    rows = []
    with tarfile.open(REPO/manifest['archive']) as archive:
        for code, group in reference['correct_controls'].items():
            binding = manifest['records'][code]
            assert group['work_id'] == binding['original_work_id']
            plan = json.loads((REPO/binding['plan_path']).read_text())
            seed_file = Path(plan['output_root'])/'company_profile_common_core.v1'/(group['work_id']+'.json')
            seed = CompanyProfileRuntimeRecordV3.model_validate_json(seed_file.read_text()).workpaper
            prior = CompanyProfileRuntimeRecordV3.model_validate_json(archive.extractfile(binding['original_record_member']).read()).workpaper
            facts = {f.fact_id:f for e in workpaper_elements(seed).values() for f in e.facts}
            original = {f.fact_id:f for e in workpaper_elements(prior).values() for f in e.facts}
            targets = [t for t in reference['challenge_targets'] if t['instrument_id'] == code]
            for item in (*group['facts'], *targets):
                fid = item['fact_id']
                rows.append(dict(instrument_id=code, fact_id=fid, kind='target' if item in targets else 'control',
                    present_in_original_initial_seed=fid in facts,
                    same_as_previously_audited_record=fid in facts and facts[fid] == original.get(fid),
                    original_seed_fact_sha256=sha(facts[fid].model_dump_json().encode()) if fid in facts else None))
    save_new(HERE/'reference-presence.json',dict(reference_sha256=sha(reference_path.read_bytes()),
        comparison_only_not_semantic_scoring=True, never_model_input=True,
        object_count=len(rows), objects=rows))


def main():
    for key in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'):
        assert os.environ.get(key) == str(REPO/'data/QuoteBak')
    existing = HERE/'input-manifest.json'
    if '--controlled-only' in sys.argv:
        manifest = json.loads(existing.read_text())
        root = Path(manifest['runtime_root'])
    else:
        root = Path(tempfile.mkdtemp(prefix='company-profile-6gx-b-'))
    started = time.monotonic()
    baseline = subprocess.check_output(['git','status','--short','--branch'],cwd=REPO,text=True)
    if not (HERE/'baseline.json').exists():
        save_new(HERE/'baseline.json',dict(git_status=baseline, runtime_root=str(root),
            cleanup_before='No prior B-owned 6.GX/GW roots found; A-owned and unknown roots untouched'))
    bootstrap()
    sys.addaudithook(offline)
    from utils.logging_manager import LoggingManager, LogConfig
    LoggingManager().configure(LogConfig(enable_console=False,enable_file=False))
    import utils.logging_manager as logs
    for name in dir(logs):
        if name.endswith('_logger'):
            setattr(sys.modules['utils'],name,getattr(logs,name))
    from utils.config_manager import UnifiedConfigManager
    configuration = UnifiedConfigManager(str(REPO/'config')).get_llm_config()
    if '--controlled-only' not in sys.argv:
        manifest = prepare(root, configuration)
    print('PREPARED',len(manifest['records']),flush=True)
    if not (HERE/'reference-presence.json').exists():
        reference_presence(manifest)
    result = controlled_slice(manifest, root, configuration)
    result.update(elapsed_seconds=time.monotonic()-started, network_attempts=NETWORK_ATTEMPTS,
        new_paid_model_requests=0, runtime_root=str(root))
    save_new(HERE/'controlled-result.json',result)
    print('CONTROLLED',result['state'],result['stages'],flush=True)
    # Plan inputs are intentionally retained until A reviews this exact root.
    # DB/exports/checkpoints from the controlled exercise are reconstructible.
    count = sum(p.stat().st_size for p in (root/'controlled').rglob('*') if p.is_file())
    shutil.rmtree(root/'controlled')
    save_new(HERE/'cleanup.json',dict(controlled_removed_bytes=count,
        retained_root=str(root),purpose='Six exact prepared seed inputs for A review/final freeze; remove after card closes',
        network_attempts=NETWORK_ATTEMPTS))


if __name__ == '__main__':
    main()
