"""One 78-fact configured-owner exercise; only supplier transport is replaced."""
from __future__ import annotations

import asyncio
from dataclasses import replace
import json
import logging
import os
from pathlib import Path
import shutil
import sys
import types
from unittest.mock import patch

REPO = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(REPO))
from prepare_operator import canonical, native_for, save_new, sha  # noqa: E402


def bootstrap():
    # Bypass package re-export startup only; domain owner implementations are real.
    for name in ('research', 'research.company_profile', 'research.providers', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(REPO.joinpath(*name.split('.')))]
        sys.modules[name] = module
    from utils import logging_manager
    for name in dir(logging_manager):
        if name.endswith('_logger') or name in ('logger', 'LogContext', 'log_execution', 'log_performance'):
            setattr(sys.modules['utils'], name, getattr(logging_manager, name))


NETWORK_ATTEMPTS = []


def offline(event, args):
    if event in {'socket.getaddrinfo', 'socket.connect', 'socket.connect_ex', 'socket.sendto'}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError('6.GY offline preparation forbids network')


def controlled(manifest, config):
    from research.company_profile import task_entry
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY, workpaper_elements, workpaper_element_payloads
    from research.company_profile.workpaper_review import _partition_facts_for_focused_review
    from tests.unit.test_utils.test_llm_gateway import _response
    from utils.llm.testing import ScriptedTransport
    from prepare_operator import dependencies_for_one, execute_one

    code = '600926.SH'
    binding = manifest['records'][code]
    proposed = json.loads((REPO/binding['plan_path']).read_text())
    source_file = Path(proposed['output_root'])/'company_profile_common_core.v1'/(binding['original_work_id']+'.json')
    seed_record = CompanyProfileRuntimeRecordV3.model_validate_json(source_file.read_text())
    seed = seed_record.workpaper
    facts = {f.fact_id:(n, f) for n, el in workpaper_elements(seed).items() for f in el.facts}
    assert len(facts) == 78
    element, target = next((n, f) for n, f in facts.values() if not f.metrics)
    candidate = target.model_dump(mode='json')
    responses = []
    for shard in _partition_facts_for_focused_review(seed, shard_size=10):
        ids = [f.fact_id for _, f in shard]
        findings = []
        if target.fact_id in ids:
            findings.append(dict(finding_id='controlled-6gy', element=element, severity='material',
                issue_type='other', action='correct', affected_fact_id=target.fact_id,
                evidence_ids=list(target.evidence_ids),
                explanation='OFFLINE branch exercise only; unchanged author candidate, no semantic grade.'))
        responses.append(_response(dict(reviewed_fact_ids=ids, findings=findings)))
    responses.extend([
        _response(dict(reviewed_fact_ids=[], findings=[])),
        _response(dict(repaired_facts=[candidate])),
        _response(dict(checked_fact_ids=[target.fact_id], checks=[dict(fact_id=target.fact_id,
            accepted=True, evidence_ids=list(target.evidence_ids), explanation='OFFLINE unchanged candidate only.')]))])
    transport = ScriptedTransport(responses)
    test_config = replace(config, profiles={n:replace(p, api_key_env='TEST_LLM_KEY') for n,p in config.profiles.items()})
    runtime = Path(manifest['runtime_root'])
    run = runtime/'controlled'
    copied = run/'output/company_profile_common_core.v1'
    copied.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source_file, copied/source_file.name)
    proposed.update(authorization_status='authorized', approval_reference='OFFLINE FAKE TRANSPORT ONLY; no external authorization',
        run_id='6gy-controlled-78', output_root=str(run/'output'), checkpoint_root=str(run/'checkpoints'),
        extract=task_entry.logical_route_snapshot(test_config,'semantic_extraction',member_timeout_envelope=True),
        review=task_entry.logical_route_snapshot(test_config,'workpaper_review',member_timeout_envelope=True))
    plan_file = run/'controlled.plan.json'
    if plan_file.exists():
        assert json.loads(plan_file.read_text()) == proposed
    else:
        save_new(plan_file, proposed)
    deps = dependencies_for_one(code)
    # Use the real registered private source/asset storage, not a fake frontier.
    real_client = task_entry.LlmClient
    def factory(current_config, *, physical_budget):
        return real_client(current_config, physical_budget=physical_budget, transport=transport)

    with patch.dict(os.environ, {'TEST_LLM_KEY':'offline-only'}), \
         patch.object(task_entry, 'load_project_environment', lambda:None), \
         patch.object(task_entry, 'LlmClient', factory):
        result = asyncio.run(execute_one(plan_file, storage=deps['storage'],
            page_source=deps['page_source'], llm_config=test_config))
    assert result['state'] == 'completed', result
    assert len(transport.calls) == 11
    assert not NETWORK_ATTEMPTS
    reader = CompanyProfileReadService(run/'output')
    projection = reader.research_profile(code)
    record = reader._latest_by_instrument(work_id=projection['latest_reading_work_id'],include_enrichments=True)[code]
    review = record.workpaper.quality_review
    assert review.policy_version == WORKPAPER_FOCUSED_REVIEW_POLICY
    assert review.error is None
    assert len(review.findings) == 1
    assert review.findings[0].resolution == 'corrected_pending_trust'
    assert record.workpaper.generation == seed.generation
    assert record.workpaper.evidence == seed.evidence
    assert record.workpaper.reading_scope == seed.reading_scope
    assert record.workpaper.generation.section_guide_version.endswith('.v10')
    assert result['execution_plan']['processing_policy']['workpaper_review_policy'] == WORKPAPER_FOCUSED_REVIEW_POLICY
    assert len(review.calls) == 11
    requests = [call['payload'] for call in transport.calls]
    shard_checks = []
    all_ids = []
    for expected, request in zip(binding['shards'], requests[:8], strict=True):
        content = json.loads(request['messages'][-1]['content'])
        ids = [f['fact_id'] for el in workpaper_element_payloads(content['draft']).values() for f in el['facts']]
        assert ids == expected['fact_ids'], (ids,expected['fact_ids'])
        assert sha(content['source_text'].encode()) == expected['source_text_sha256']
        all_ids.extend(ids)
        shard_checks.append(dict(index=expected['index'], fact_count=len(ids),
            exact_own_and_definition_evidence=True, source_text_sha256=expected['source_text_sha256']))
    assert len(all_ids) == len(set(all_ids)) == 78
    prefixes = [request['messages'][:2] for request in requests[-3:]]
    assert prefixes[0] == prefixes[1] == prefixes[2]
    source = json.loads(prefixes[0][1]['content'])
    assert sha(source['source_text'].encode()) == binding['full_source_text_sha256']
    assert sha(source_file.read_bytes()) == binding['seed_sha256']
    exported = reader.export((code,), run/'export')
    assert reader.query((code,))['profiles'] == exported['profiles']
    assert projection == CompanyProfileReadService(run/'output').research_profile(code)
    assert json.loads((run/'export/annual_profiles.json').read_text())['profiles'] == [projection]
    ledger = json.loads(Path(result['execution_plan']['budget_path']).read_text())
    attempts = ledger['attempts']
    assert len(attempts) == 11
    result_evidence = dict(state='completed_controlled_only', semantic_quality='not_assessed',
        stock=code, fact_count=78, shards=8, macro=1, repairs=1, own_finals=1,
        unchanged_candidate=target.fact_id, original_v10_preserved=True,
        actual_review_policy=review.policy_version, shard_source_checks=shard_checks,
        last_three_token_zero_message_prefix_equal=True,
        stable_prefix_sha256=sha(canonical(prefixes[0])), query_export_fresh_equal=True,
        all_downstream_call_ids=[c.request_id for c in review.calls],
        network_attempts=NETWORK_ATTEMPTS, physical_requests=len(transport.calls),
        call_reservations=[{k:a.get(k) for k in ('logical_request_id','resource','model',
            'payload_utf8_bytes','reserved_input_tokens','reserved_output_tokens','reserved_tokens')}
            for a in attempts],
        execution_result=result)
    save_new(HERE/'controlled-result.json', result_evidence)
    save_new(HERE/'controlled-ledger.json', ledger)
    return requests, attempts


def main():
    bootstrap()
    sys.addaudithook(offline)
    from utils.config_manager import UnifiedConfigManager
    manifest = json.loads((HERE/'input-manifest.json').read_text())
    config = UnifiedConfigManager(str(REPO/'config')).get_llm_config()
    requests, attempts = controlled(manifest, config)
    print(json.dumps(dict(state='controlled_complete', requests=len(requests),
        reserved_tokens=sum(a['reserved_input_tokens']+a['reserved_output_tokens'] for a in attempts)),ensure_ascii=False))


if __name__ == '__main__':
    main()
