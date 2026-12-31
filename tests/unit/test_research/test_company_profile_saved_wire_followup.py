"""Exact interrupted GZ wires: zero suppliers, original owner, immutable inputs."""
from copy import deepcopy
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

import pytest

from research.company_profile import work_infra

REPO = Path(__file__).resolve().parents[3]
ENGINEERING = REPO / 'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-hosted-saved-follow-up-20261207/engineering'
SOURCE_REPO = Path(work_infra.__file__).resolve().parents[2]
EVIDENCE_COMMIT = '810de1a2511dd13106161304e801ae47800be021'
EVIDENCE_PATH = (
    'openspec/changes/restore-company-profile-llm-led-generalization/'
    'workpaper-v19-prospective20-20261207/execution'
)
INDEX_SHA256 = '6b604c0e902fb3dca907eeaeac7896705e65c3cf93ae175c4cdaf0452e60feaf'


@pytest.fixture(scope='module')
def prep():
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(ENGINEERING))
        import prepare_saved_followup as prep

        backup_root = SOURCE_REPO / 'data/QuoteBak'
        patch.setattr(prep, 'REPO', SOURCE_REPO)
        patch.setattr(prep, 'BAK', backup_root)
        # The archived runner imports the former frontier path lazily.
        patch.setitem(sys.modules, 'research.business_profile_production_operations', work_infra)
        prep.check_environment()
        with tempfile.TemporaryDirectory(
            prefix='company-profile-6hb-b1-test-input-', dir=backup_root,
        ) as name:
            evidence_root = Path(name)
            original_root = prep.INDEX.parent
            for filename, expected_hash in (
                ('original-evidence-index.json', INDEX_SHA256),
                ('original-execution.tar.gz', prep.ARCHIVE_SHA256),
            ):
                original = original_root / filename
                if original.is_file():
                    raw = original.read_bytes()
                else:
                    object_name = f'{EVIDENCE_COMMIT}:{EVIDENCE_PATH}/{filename}'
                    try:
                        raw = subprocess.check_output(
                            ['git', 'show', object_name],
                            cwd=SOURCE_REPO,
                            env={**os.environ, 'GIT_NO_LAZY_FETCH': '1', 'GIT_ALLOW_PROTOCOL': ''},
                            stderr=subprocess.PIPE,
                            timeout=15,
                        )
                    except (OSError, subprocess.SubprocessError) as exc:
                        raise RuntimeError(
                            f'Saved-wire tests require local Git object {object_name}. '
                            'Provide a checkout containing that commit and its evidence blobs.'
                        ) from exc
                assert prep.sha(raw) == expected_hash, f'Frozen evidence changed: {filename}'
                (evidence_root / filename).write_bytes(raw)
            patch.setattr(prep, 'INDEX', evidence_root / 'original-evidence-index.json')
            yield prep


@pytest.fixture(scope='module')
def originals(prep):
    return prep.load_originals()


@pytest.fixture(autouse=True)
def forbid_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('saved-wire tests cannot contact a supplier/network')
    monkeypatch.setattr('socket.getaddrinfo',denied)
    monkeypatch.setattr('socket.socket.connect',denied)


def typed(bundle):
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    return CompanyProfileRuntimeRecordV3.model_validate_json(bundle['record_raw'])


@pytest.mark.parametrize('code,retained,remaining', [('002020.SZ',8,1),('603040.SH',4,5)])
def test_owner_derives_exact_nonempty_prefix_and_remaining_without_quality(prep,originals,code,retained,remaining):
    from research.company_profile.workpaper_review import prepare_review_recovery, SAVED_WIRE_FOLLOWUP_POLICY, workpaper_hash
    bundle = originals[code]
    record = typed(bundle)
    before = record.model_dump_json()
    assert record.workpaper.quality_review is None
    assert prepare_review_recovery(record)[1] is None  # legacy behavior unchanged
    seed,resume,author = prepare_review_recovery(record,source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,
        saved_review_input=prep.saved_wire_descriptor(bundle))
    assert len(author) == 2 and len(resume['receipts']) == retained
    assert resume['max_new_logical_requests'] == remaining
    assert workpaper_hash(seed) == workpaper_hash(record.workpaper)
    assert record.model_dump_json() == before
    assert all(r['receipt_origin'] == 'retained_receipt' for r in resume['receipts'])
    assert len({r['request_id'] for r in resume['receipts']}) == retained
    assert bundle['budget']['attempts'][-1]['status'] == 'reserved'
    assert bundle['budget']['attempts'][-1]['usage'] is None
    assert 'response' not in bundle['wires'][-1]


def altered_archive(prep,root,bundle,mutate):
    descriptor = prep.saved_wire_descriptor(bundle)
    references = [descriptor[k] for k in ('record','checkpoint','ledger','config')]+descriptor['wires']
    with tarfile.open(descriptor['archive']['path']) as source:
        values = {r['member']:json.load(source.extractfile(r['member'])) for r in references}
    mutate(descriptor,values)
    archive = root/'altered-public-fixture.tar.gz'
    with tarfile.open(archive,'w:gz') as target:
        for name,value in values.items():
            raw = prep.canonical(value)
            info = tarfile.TarInfo(name)
            info.size = len(raw)
            target.addfile(info,io.BytesIO(raw))
            for ref in references:
                if ref['member'] == name:
                    ref['sha256'] = prep.sha(raw)
    descriptor['archive'] = dict(path=str(archive),sha256=prep.sha(archive.read_bytes()))
    return descriptor


@pytest.mark.parametrize('damage', ['duplicate','order','source','instructions','length','missing_response',
    'ledger','unknown_charge','unknown_as_success','seed','author','profile','source_label'])
def test_owner_rejects_tamper_even_when_archive_and_member_hashes_are_recomputed(prep,originals,damage):
    from research.company_profile.workpaper_review import prepare_review_recovery, SAVED_WIRE_FOLLOWUP_POLICY
    bundle = originals['002020.SZ']

    def mutate(descriptor,values):
        wire = values[descriptor['wires'][2]['member']]
        ledger = values[descriptor['ledger']['member']]
        cp = values[descriptor['checkpoint']['member']]
        if damage == 'duplicate':
            descriptor['wires'][3] = descriptor['wires'][2]
        elif damage == 'order':
            descriptor['wires'][2:4] = reversed(descriptor['wires'][2:4])
        elif damage == 'source':
            body = json.loads(wire['request']['messages'][-1]['content'])
            body['source_text'] += '\nnot original source'
            wire['request']['messages'][-1]['content'] = json.dumps(body,ensure_ascii=False,separators=(',',':'))
            ledger['attempts'][2]['reserved_input_tokens'] = len(prep.canonical(wire['request']))+256
        elif damage == 'instructions':
            wire['request']['messages'][0]['content'] += '\nnew instruction'
            ledger['attempts'][2]['reserved_input_tokens'] = len(prep.canonical(wire['request']))+256
        elif damage == 'length':
            wire['response']['choices'][0]['finish_reason'] = 'length'
        elif damage == 'missing_response':
            del wire['response']
        elif damage == 'ledger':
            ledger['charged_tokens'] -= 1
        elif damage == 'unknown_charge':
            ledger['charged_tokens'] -= ledger['attempts'][-1]['charged_tokens']
            ledger['attempts'][-1]['charged_tokens'] = 0
        elif damage == 'unknown_as_success':
            ledger['attempts'][-1]['status'] = 'success'
        elif damage == 'seed':
            cp['review_seed']['limitations'].append('caller changed seed')
        elif damage == 'author':
            cp['review_seed']['generation']['extraction']['model'] = 'other'
        elif damage == 'profile':
            ledger['attempts'][2]['profile'] = ledger['attempts'][3]['profile']
        elif damage == 'source_label':
            ledger['attempts'][2]['source_label'] = 'forged-source'

    with tempfile.TemporaryDirectory(prefix='company-profile-6hb-b1-test-negative-',dir=prep.BAK) as name:
        descriptor = altered_archive(prep,Path(name),bundle,mutate)
        with pytest.raises(ValueError):
            prepare_review_recovery(typed(bundle),source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,saved_review_input=descriptor)


def test_cross_report_stale_hash_and_wrong_policy_rejected(prep,originals):
    from research.company_profile.workpaper_review import prepare_review_recovery, SAVED_WIRE_FOLLOWUP_POLICY, SAVED_REVIEW_RESUME_POLICY
    record = typed(originals['002020.SZ'])
    descriptor = prep.saved_wire_descriptor(originals['603040.SH'])
    with pytest.raises(ValueError):
        prepare_review_recovery(record,source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,saved_review_input=descriptor)
    descriptor = prep.saved_wire_descriptor(originals['002020.SZ'])
    broken = deepcopy(descriptor)
    broken['archive']['sha256'] = '0'*64
    with pytest.raises(ValueError):
        prepare_review_recovery(record,source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,saved_review_input=broken)
    with pytest.raises(ValueError):
        prepare_review_recovery(record,source_recheck_policy=SAVED_REVIEW_RESUME_POLICY,saved_review_input=descriptor)


@pytest.mark.parametrize('damage', ['caller_count','insufficient_physical'])
def test_configured_preflight_derives_capacity_before_any_client_or_started_marker(prep,originals,monkeypatch,damage):
    import asyncio
    from research.company_profile import task_entry
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_review import SAVED_WIRE_FOLLOWUP_POLICY
    code = '603040.SH'
    bundle = originals[code]
    with tempfile.TemporaryDirectory(prefix='company-profile-6hb-b1-test-preflight-',dir=prep.BAK) as name:
        deps = prep.dependencies_for_one(Path(name),code,bundle,purpose='controlled')
        recovery = CompanyProfileReadService(deps['output_root']).plan_review_recovery(code,request_id='6hb-preflight',
            source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,saved_review_input=prep.saved_wire_descriptor(bundle))
        plan = json.loads((ENGINEERING/'plans'/f'{code}.planned.json').read_text())
        plan.update(authorization_status='authorized',approval_reference='OFFLINE preflight rejection test only',
            run_id='6hb-preflight',output_root=str(deps['output_root']),checkpoint_root=str(deps['checkpoint_root']),
            review_plans=[recovery])
        if damage == 'caller_count':
            recovery['review_follow_up']['max_new_logical_requests'] = 1
        else:
            plan['budget'].update(physical_requests=4,recoveries=1)
        file = Path(name)/'test-preflight.json'
        file.write_text(json.dumps(plan))
        def denied(*args, **kwargs):
            raise AssertionError('preflight must reject before any client/config/credentials or send')
        monkeypatch.setattr(task_entry,'LlmClient',denied)
        monkeypatch.setattr(task_entry,'load_project_environment',denied)
        with pytest.raises(ValueError,match='derived stage count|at least 5 physical_requests'):
            asyncio.run(task_entry.execute_configured_task(action='review_batch',storage=deps['storage'],
                execution_plan_file=file,page_source=deps['page_source']))
        assert not list(deps['checkpoint_root'].rglob('started.json'))


@pytest.mark.parametrize('code,accepted', [('002020.SZ',True),('603040.SH',True),('002020.SZ',False)])
def test_nonempty_configured_entry_only_missing_stages_own_final_writer_and_three_reads(prep,originals,code,accepted):
    import asyncio
    from controlled_verify import verify_one
    with tempfile.TemporaryDirectory(prefix='company-profile-6hb-b1-test-entry-',dir=prep.BAK) as name:
        result = asyncio.run(verify_one(Path(name),code,originals[code],accept_final=accepted))
    assert result['successful_stages_resent'] == 0
    assert result['query_export_fresh_disk_equal']
    assert result['own_final_candidates']
    assert bool(result['own_final_accepted']) == accepted


@pytest.mark.parametrize('damage',['valid','seed','source','binding','resume_hash'])
def test_runtime_saved_wire_seed_source_and_resume_binding(prep,originals,damage):
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileStageRuntime
    from research.company_profile.reads import _record_processing_identity
    from research.company_profile.workpaper_review import prepare_review_recovery, SAVED_WIRE_FOLLOWUP_POLICY, workpaper_hash
    bundle = originals['002020.SZ']
    record = typed(bundle)
    descriptor = prep.saved_wire_descriptor(bundle)
    seed,resume,author = prepare_review_recovery(record,source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,
        saved_review_input=descriptor)
    identity = dict(_record_processing_identity(record),source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,
        saved_review_input_binding=descriptor,review_existing_draft_hash=workpaper_hash(seed),
        review_seed_receipts_hash=prep.sha(json.dumps(author,ensure_ascii=False,sort_keys=True).encode()))
    if damage == 'seed':
        resume['original_draft_hash'] = '0'*64
    elif damage == 'source':
        resume['document_version'] = '0'*64
    elif damage == 'binding':
        identity['saved_review_input_binding'] = dict(descriptor,unbound='changed')
    identity['review_resume_hash'] = prep.sha(json.dumps(resume,ensure_ascii=False,sort_keys=True).encode())
    if damage == 'resume_hash':
        identity['review_resume_hash'] = '0'*64
    with tempfile.TemporaryDirectory(prefix='company-profile-6hb-b1-test-runtime-',dir=prep.BAK) as name:
        runtime = CompanyProfileStageRuntime(writer=CompanyProfileResearchWriter(Path(name)/'output'))
        item = dict(work_id='6hb-runtime-binding',report=record.report,pages=bundle['checkpoint']['pages'],
            processing_identity=identity,review_seed=seed.model_dump(mode='json'),review_resume=resume,
            review_seed_receipts=author)
        if damage == 'valid':
            state = runtime._bind(item)
            assert state.review_seed == seed and state.review_resume == resume
        else:
            with pytest.raises(ValueError,match='saved-wire seed/source/input|hash-bound review continuation'):
                runtime._bind(item)
