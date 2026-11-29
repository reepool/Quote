"""6.GA changed scheduling seams only; existing FY/FZ owner tests are hash-reused."""
import importlib.util
import json
from pathlib import Path
import threading
import time

import pytest

PATH = Path(__file__).with_name('b-complete-auto-operator.py')
SPEC = importlib.util.spec_from_file_location('six_ga_offline_check', PATH)
OP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(OP)


@pytest.fixture(autouse=True)
def no_network_or_client(monkeypatch):
    def reject(*args, **kwargs):
        raise AssertionError('6.GA offline check cannot construct client or access network')
    monkeypatch.setattr('socket.getaddrinfo', reject)
    monkeypatch.setattr('socket.create_connection', reject)
    monkeypatch.setattr('utils.llm.LlmClient', reject)


def test_unready_first_reference_does_not_block_ready_later_company(monkeypatch):
    rows = [{'instrument_id': 'waiting'}, {'instrument_id': 'ready'}]
    monkeypatch.setattr(OP.adapter(), 'ready_reference',
        lambda row: {'sha256': 'frozen'} if row['instrument_id'] == 'ready' else None)
    assert OP.available_reference(rows) == (1, rows[1], {'sha256': 'frozen'})
    assert len(rows) == 2  # No attempt or source-list mutation at the ready lookup.


def test_failed_whole_review_chain_stops_dispatch_only_and_local_findings_do_not(tmp_path):
    freeze = {'runtime_stop_file': str(tmp_path/'a-stop.json')}
    state = OP.group_state(freeze, time.monotonic()+120)
    failure = dict(state='failed', first_readable=True, execution_root_key='review:typed-empty')
    state.complete(failure)
    assert state.check() is None
    state.complete(failure)
    assert state.check().startswith('two_consecutive_same_core_execution_failure:')
    assert state.base.stop_sends is False
    state.admit_send = state.base.admit_send
    state.admit_send()  # Normal in-flight sends keep their original limits.
    independent = OP.group_state(freeze, time.monotonic()+120)
    independent.complete(failure)
    independent.complete(dict(state='completed', review_status='completed_with_open_findings',
        execution_root_key='review:typed-empty'))
    independent.complete(failure)
    assert independent.check() is None


def test_actual_run_dispatches_exact20_once_and_rejects_second_group(tmp_path, monkeypatch):
    module = OP.adapter()
    checkpoint = tmp_path/'execution'
    owned = OP.ROOT/'data/QuoteBak/company-profile-6ga-b-zXBzPXe5'
    plan_path = tmp_path/'b-plan.json'
    freeze_path = tmp_path/'a-freeze.json'
    rows = [dict(instrument_id=f'controlled-{i:02}') for i in range(20)]
    plan_path.write_text(json.dumps(dict(roots={'temporary_db': str(owned)}, sources=rows,
        single_run_lock=str(tmp_path/'test.lock'), runtime={'profiles_sha256': 'offline'})))
    freeze_path.write_text(json.dumps(dict(runtime_stop_file=str(tmp_path/'a-stop.json'))))
    monkeypatch.setattr(OP, 'HERE', tmp_path)
    monkeypatch.setattr(OP, 'PLAN', plan_path)
    monkeypatch.setattr(OP, 'CHECKPOINT', checkpoint)
    monkeypatch.setattr(OP, 'guard', lambda freeze: None)
    monkeypatch.setattr(OP, 'protected', lambda: {'offline_substituted_protection': True})
    monkeypatch.setattr(OP, 'runtime_binding', lambda config: dict(profiles_sha256='offline', credential_present={'offline': True}))
    monkeypatch.setattr(module, 'environment', lambda: None)
    monkeypatch.setattr(module, 'configuration', lambda: (object(), object(), object()))
    preflight = []
    monkeypatch.setattr(module, 'preflight', lambda: preflight.append('substituted_no_network'))
    lock, seen = threading.Lock(), []
    def reference(row):
        # The first frozen company waits while another ready company is dispatched.
        return None if row['instrument_id'] == rows[0]['instrument_id'] and not seen else {'sha256': 'controlled'}
    monkeypatch.setattr(module, 'ready_reference', reference)
    def owner(row, reference, state, config, research, access, temp_root):
        with lock:
            seen.append(row['instrument_id'])
        assert temp_root == owned
        result = dict(instrument_id=row['instrument_id'], state='completed')
        state.complete(result)
        return result
    # Substitute company execution only, not the operator scheduling path under test.
    monkeypatch.setattr(module, 'run_company', owner)
    OP.run(freeze_path)
    assert len(seen) == len(set(seen)) == 20 and set(seen) == {r['instrument_id'] for r in rows}
    result = json.loads((checkpoint/'group-result.json').read_text())
    assert result['unstarted'] == [] and result['fixed_denominator'] == 20
    assert len(preflight) == 1
    with pytest.raises(AssertionError, match='already consumed'):
        OP.run(freeze_path)
    assert len(seen) == 20 and len(preflight) == 1
