"""Only the changed6.GE parameter/authority seams; no real calls or new semantics."""
import asyncio
from dataclasses import asdict
import hashlib
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

PATH = Path(__file__).with_name('acceptance-operator.py')


@pytest.fixture
def op(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('offline execution-adapter check forbids network/model')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)
    spec = importlib.util.spec_from_file_location('six_ge_test_adapter', PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_missing_group_authority_fails_before_plan_reference_or_network(op):
    for freeze in ({}, {'task': '6.GE', 'authorized': False}, {'task': '6.GD', 'authorized': True}):
        with pytest.raises(AssertionError):
            op.guard(freeze)


def test_exact_v3_snapshot_and_existing_profiles_are_reused(op):
    tested = op.read(op.GD / 'b-self-check.json')
    assert tested['verification']['tests'] == 36
    assert all(op.sha(op.ROOT/name) == value for name, value in tested['source_sha256'].items())
    value = op.identity()
    assert value['workpaper_business_role_review_policy'] == 'source_business_roles.v3.independent-narratives'
    assert value['workpaper_metric_format_policy'] == 'source_metric_unparsed_value_null.v3.grouped-decimal'
    assert value['logical_request_timeout_seconds'] == 2450
    ga = op.schedule()
    assert ga.adapter().identity() == value
    assert ga.HERE == ga.adapter().HERE == op.HERE
    assert ga.OUTPUT == ga.adapter().OUTPUT == op.OUTPUT


def test_first_wave_finishes_before_remaining16_and_failure_stops_dispatch(op, monkeypatch, tmp_path):
    ga = op.schedule()
    rows = [dict(instrument_id=f'fake-{i}', group_position=1 if i < 4 else 2) for i in range(8)]
    plan = tmp_path/'plan.json'
    plan.write_text(json.dumps({'sources': rows}))
    monkeypatch.setattr(op, 'PLAN', plan)
    monkeypatch.setattr(ga.adapter(), 'ready_reference', lambda row: {'sha256': 'controlled'})
    state = ga.group_state({'runtime_stop_file': str(tmp_path/'stop.json')}, 10**12)
    todo = rows.copy()
    for i in range(4):
        index, row, reference = ga.available_reference(todo)
        assert row is rows[i]
        todo.pop(index)
    assert ga.available_reference(todo) is None
    for row in rows[:3]:
        state.complete(dict(instrument_id=row['instrument_id'], state='completed', first_readable=True))
    assert ga.available_reference(todo) is None
    state.complete(dict(instrument_id=rows[3]['instrument_id'], state='completed', first_readable=True))
    assert ga.available_reference(todo)[1] is rows[4]
    assert state.check() is None
    state.complete(dict(instrument_id='not-first', state='failed', execution_root_key='controlled'))
    # One later failure is governed by the original consecutive-root rule.
    assert state.check() is None
    other = ga.group_state({'runtime_stop_file': str(tmp_path/'stop2.json')}, 10**12)
    other.complete(dict(instrument_id=rows[0]['instrument_id'], state='failed', first_readable=True))
    assert other.check() == 'first_four_complete_chain_failure_no_remaining_dispatch'


def test_actual_reused_two_phase_adapter_keeps_one_budget_client_identity_and_cutoff(op, monkeypatch, tmp_path):
    from research.company_profile import operations
    from research.company_profile.reads import CompanyProfileReadService

    original = op.schedule().adapter().original()
    budget = SimpleNamespace(deadline=12345, max_tokens=1000000, remaining_time=lambda: 5999,
        snapshot=lambda: {'physical_requests': 0})
    client = SimpleNamespace(physical_budget=budget)
    provider = SimpleNamespace(_client=client)
    seen = []
    async def capture(**kwargs):
        assert kwargs['execution_budget'] is budget and kwargs['provider'] is provider
        assert kwargs['processing_identity'] == op.identity()
        assert kwargs['knowledge_cutoff'] == op.CUTOFF == '2026-11-25'
        seen.append(kwargs['action'])
        return {'items': [{'review_status': 'completed'}]}
    monkeypatch.setattr(operations, 'execute_published_task', capture)
    monkeypatch.setattr(CompanyProfileReadService, 'research_profile', lambda self, stock: {'facts': [{'fact': {'text': 'controlled adapter only'}}]})
    monkeypatch.setattr(CompanyProfileReadService, 'plan_review_recovery', lambda self, stock, request_id: {'state': 'planned'})
    result = asyncio.run(original.original_phases(row={'instrument_id': 'fake'}, storage=object(),
        provider=provider, client=client, budget=budget, identity=op.identity(), output_root=tmp_path/'out',
        checkpoint_root=tmp_path/'check', evidence_root=tmp_path, shared_asset_access=object()))
    assert seen == ['first_read', 'review_batch'] and result['state'] == 'completed'
    assert budget.deadline == 12345 and result['budget_shared_exact_instance']


def test_absent_frozen_references_blocks_an_otherwise_authorized_plan(op, monkeypatch, tmp_path):
    method, plan = tmp_path/'method.md', tmp_path/'plan.json'
    method.write_text('controlled method')
    plan.write_text(json.dumps({'limits': op.LIMITS, 'fixed_denominator': 20,
        'runtime': {'files_sha256': {}}, 'sources': []}))
    monkeypatch.setattr(op, 'PLAN', plan)
    freeze = {'task': '6.GE', 'authorized': True, 'approval_reference': 'controlled-no-call',
        'runtime_stop_file': str(op.HERE/'a-stop.json'), 'plan_sha256': op.sha(plan),
        'method': {'path': str(method), 'sha256': op.sha(method)}, 'full_group_source_references_frozen': False}
    with pytest.raises(AssertionError):
        op.guard(freeze)
