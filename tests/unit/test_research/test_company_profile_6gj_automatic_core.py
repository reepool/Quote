"""6.GJ ordinary-path readiness; controlled replies are not semantic scores."""
import json

import pytest

from tests.unit.test_research import test_company_profile_constraint_simplification as gg
from tests.unit.test_research import test_company_profile_stage_bound_contract as gh


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('6.GJ offline readiness forbids real network/model calls')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)


def test_ordinary_taskservice_nonempty_saved_plan_and_fresh_reads_without_targets(tmp_path, monkeypatch):
    """Reuse the original entry procedure, instrument its actual five wire payloads."""
    material, gateway = gg.v3_material, gg.gateway
    captured = []
    def single_group():
        pages, packet, replies = material()
        replies[3] = {'repaired_facts': replies[3]['narrative_facts']}
        return pages, packet, replies
    def capture(replies):
        value = gateway(replies)
        captured.append(value[2])
        return value
    monkeypatch.setattr(gg, 'identity', gh.identity)
    monkeypatch.setattr(gg, 'v3_material', single_group)
    monkeypatch.setattr(gg, 'gateway', capture)
    monkeypatch.setattr(gg, 'WORKPAPER_COMPACT_PROMPT_VERSION', gh.V24)
    monkeypatch.setattr(gg, 'WORKPAPER_CONTEXT_REVIEW_POLICY', gh.WORKPAPER_STAGE_REVIEW_POLICY)
    # Original assertions require nonempty source-supported business and earning
    # content, query/export/fresh equality, preserved first records and idempotence.
    gg.test_original_task_first_read_saved_plan_fresh_service_review_batch(tmp_path)
    calls = captured[0].calls
    assert len(calls) == 5
    for call in calls:
        user_payload = json.loads(call['payload']['messages'][-1]['content'])
        assert not {'targeted_reading', 'workpaper_enrichment', 'previous_profile',
            'independent_reference', 'use_review', 'gap_decisions'} & user_payload.keys()
    assert 'sections' in json.loads(calls[0]['payload']['messages'][-1]['content'])
    assert 'source_text' in json.loads(calls[1]['payload']['messages'][-1]['content'])
    assert 'draft' in json.loads(calls[2]['payload']['messages'][-1]['content'])
    assert 'repair_targets' in json.loads(calls[3]['payload']['messages'][-1]['content'])


@pytest.mark.parametrize('fault', ['unknown', 'no_final'])
def test_changed_candidates_still_require_exact_target_and_own_final(fault):
    # Direct current v24 owner with nonempty independent business retained.
    gh.test_new_repair_target_and_own_final_guards_stay_strict(fault)


def test_saved_unrequested_narratives_stay_rejected_without_hiding_other_business():
    gh.test_actual_guohai_unauthorized_six_ids_are_not_silently_dropped()
