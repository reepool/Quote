"""Only new6.FZ identity/dispatcher/freezing seams; no repeated full company test."""
import asyncio
import importlib.util
import json
from pathlib import Path
import time
from types import SimpleNamespace

import pytest

PATH = Path(__file__).with_name('b-automatic-delivery-operator.py')
SPEC = importlib.util.spec_from_file_location('six_fz_offline_test', PATH)
OP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(OP)


@pytest.fixture(autouse=True)
def reject_network(monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError('offline seam check cannot use network')
    monkeypatch.setattr('socket.getaddrinfo', fail)
    monkeypatch.setattr('socket.create_connection', fail)


def test_identity_has_exact_two_policy_deltas_from_fy():
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    baseline = workpaper_processing_identity(real=True, review=True,
        review_profile=OP.adapter().REVIEW, subject_scope_limits=True)
    baseline.update(logical_request_timeout_seconds=2450.0,
        review_max_output_tokens=16384, repair_profile=OP.adapter().EXTRACT)
    value = OP.identity()
    changed = {k: v for k, v in value.items() if baseline.get(k) != v}
    assert changed == {
        'workpaper_metric_format_policy': 'source_metric_unparsed_value_null.v3.grouped-decimal',
        'workpaper_business_role_review_policy': 'source_business_roles.v1',
    }
    assert all(value[k] == v for k, v in baseline.items() if k not in changed)
    assert value['semantic_reuse'] is False


def test_actual_fy_shared_phases_forwards_new_identity_to_original_dispatcher(tmp_path, monkeypatch):
    from utils import llm
    module = OP.adapter()
    seen = {}
    budget = SimpleNamespace(deadline=123.0, snapshot=lambda: {'physical_requests': 0})
    class Transport:
        async def close(self):
            pass
    class Client:
        def __init__(self, config, *, physical_budget):
            self.physical_budget = physical_budget
            self.transport = Transport()
            seen['client_count'] = seen.get('client_count', 0) + 1
        async def close(self):
            await self.transport.close()
    async def capture(**kwargs):
        seen.update(kwargs)
        return {'state': 'completed'}
    monkeypatch.setattr(llm, 'LlmClient', Client)
    monkeypatch.setattr(module.original(), 'original_phases', capture)
    monkeypatch.setattr(module.original(), 'structured_execution_root', lambda *args: None)
    result = asyncio.run(module.shared_phases(row={'instrument_id': '002463.SZ', 'document_version': 'a'*64},
        storage=object(), config=object(), access=object(), checkpoint=tmp_path/'checkpoint',
        evidence=tmp_path/'evidence', budget=budget, approval='offline-only-no-actual-send',
        admit_send=lambda: None))
    assert result['state'] == 'completed' and seen['client_count'] == 1
    assert seen['identity'] == OP.identity()
    assert seen['output_root'] == OP.OUTPUT and seen['checkpoint_root'] == tmp_path/'checkpoint'
    assert seen['budget'] is budget and seen['client'].physical_budget is budget
    assert budget.deadline == 123.0
    assert seen['provider']._client is seen['client']
    assert seen['provider']._timeout_seconds == 2450


def test_missing_A_freeze_rejects_before_any_client_or_plan_read():
    with pytest.raises(AssertionError):
        OP.guard({})


def test_reused_actual_bound_config_has_approved_timeouts():
    config = OP.adapter().original().bound_config()
    assert len(config.profiles) == 2
    assert config.profiles[OP.adapter().EXTRACT].attempt_timeout_seconds == 600
    assert config.profiles[OP.adapter().REVIEW].attempt_timeout_seconds == 1200
    assert all(p.timeout_seconds == 2450 for p in config.profiles.values())
    assert config.profiles[OP.adapter().REVIEW].reasoning_effort == 'high'
    assert OP.LIMITS['group_seconds'] == 12600 and OP.LIMITS['group_physical'] == 40


def test_aggregate_reference_binding_and_real_fy_admission_reject_midrun_drift(tmp_path, monkeypatch):
    from research import storage as storage_module
    module = OP.adapter()
    monkeypatch.setattr(OP, 'HERE', tmp_path)
    monkeypatch.setattr(module, 'CHECKPOINT', tmp_path/'execution')
    monkeypatch.setattr(module, 'guard', lambda freeze: None)
    pdf = tmp_path/'public-source.pdf'
    pdf.write_bytes(b'controlled public source, not sent')
    row = dict(instrument_id='002463.SZ', document_version=OP.digest(pdf), pdf=str(pdf))
    path = tmp_path/'a-reference-main.json'
    path.write_text(json.dumps(dict(task='6.FZ', status='source_frozen_before_new_model_input',
        companies=[dict(instrument_id=row['instrument_id'], document_version=row['document_version'])])))
    freeze = dict(runtime_stop_file=str(tmp_path/'a-stop.json'), plan_sha256='controlled-only',
        approval_reference='offline-only', references={row['instrument_id']:dict(path=str(path),sha256=OP.digest(path))})
    assert module.ready_reference is OP.reference_for
    reference = module.ready_reference(freeze, row)
    assert reference['path'] == str(path) and reference['sha256'] == OP.digest(path)
    class Storage:
        def __init__(self, config):
            pass
        def initialize(self):
            pass
    monkeypatch.setattr(storage_module, 'ResearchStorageManager', Storage)
    monkeypatch.setattr(module.original(), 'seed_official_frontier', lambda *args: {'metadata_only': True})
    observed = []
    async def shared(**kwargs):
        observed.append('before_first_send')
        kwargs['admit_send']()
        observed.append('first_admission_passed')
        path.write_text(path.read_text() + '\n')  # Only this controlled A-like fixture.
        kwargs['admit_send']()
        raise AssertionError('changed reference must reject before a second send')
    monkeypatch.setattr(module, 'shared_phases', shared)
    state = module.GroupState(freeze, time.monotonic()+120)
    research = SimpleNamespace(storage=SimpleNamespace())
    result = module.run_company(row, reference, state, object(), research, object(), tmp_path/'owned-db')
    assert observed == ['before_first_send', 'first_admission_passed']
    assert result['state'] == 'failed' and result['error_type'] == 'ValueError'
    assert state.base.stop_sends and state.check() == 'frozen_company_reference_changed'
    assert result['budget']['physical_requests'] == 0
