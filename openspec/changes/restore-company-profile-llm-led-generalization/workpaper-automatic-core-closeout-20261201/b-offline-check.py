"""6.GJ thin adapter checks; no paid or network execution."""
from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace

import pytest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('six_gj_operator_checks', HERE / 'b-operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)


@pytest.fixture(autouse=True)
def offline():
    with op.gh.offline():
        yield


def test_ordinary_identity_and_original_typed_plan_waiting_are_current():
    identity = op.identity()
    assert identity['prompt_version'].endswith('.v24')
    assert identity['workpaper_review_policy'].endswith('.v18.stage-bound')
    assert not {'workpaper_enrichment', 'targeted_reading', 'previous_profile'} & identity.keys()
    module = op.gh.schedule().adapter()
    _, config, _ = module.configuration()
    assert {p.model for p in config.profiles.values()} == {'deepseek-flash', 'grok-4.7'}
    for name, profile in config.profiles.items():
        assert profile.timeout_seconds == 2450
        assert profile.attempt_timeout_seconds == (1200 if name == module.REVIEW else 600)
    for stock in op.STOCKS:
        typed = module.typed_plan(dict(instrument_id=stock, document_version='a' * 64)).model_dump(mode='json')
        assert typed['action'] == 'first_read' and typed['instrument_ids'] == [stock]
        assert typed['authorization_status'] == 'planned'
        assert typed['budget'] == dict(seconds=6000.0, tokens=1000000,
            physical_requests=10, recoveries=3, logical_seconds=2450.0,
            priced_cost_cny='10', billing_mode='development_unpriced')
    assert op.LIMITS['group_seconds'] == 12600 and op.LIMITS['concurrency'] == 4


@pytest.fixture
def frozen(tmp_path, monkeypatch):
    replacements = dict(HERE=tmp_path, PLAN=tmp_path / 'b-plan.json',
        CARD=tmp_path / 'card.md', BASELINE=tmp_path / 'b-baseline.json',
        MANIFEST=tmp_path / 'b-source.json', SOURCE_FREEZE=tmp_path / 'a-source-freeze.json',
        OUTPUT=tmp_path / 'raw6', CHECKPOINT=tmp_path / 'execution', GF=tmp_path / 'gf')
    for name, value in replacements.items():
        monkeypatch.setattr(op, name, value)
        if hasattr(op.gh, name):
            monkeypatch.setattr(op.gh, name, value)
    op.gh.schedule.cache_clear()
    op.CARD.write_text('controlled card', encoding='utf-8')
    sources, references = [], {}
    for stock in op.STOCKS:
        pdf, cache, plan, reference = [tmp_path / (stock + suffix) for suffix in ('.pdf', '.cache', '.plan', '.reference')]
        for path in (pdf, cache, plan, reference):
            # Deliberately invalid JSON; B may hash, never parse A answers.
            path.write_text('opaque controlled reference/source', encoding='utf-8')
        sources.append(dict(instrument_id=stock, pdf=str(pdf), document_version=op.sha(pdf),
            cache_path=str(cache), cache_sha256=op.sha(cache), plan_path=str(plan), plan_sha256=op.sha(plan)))
        references[stock] = dict(path=str(reference), sha256=op.sha(reference))
    op.SOURCE_FREEZE.write_text(json.dumps(dict(sources=[dict(instrument_id=stock,
        reference_path=binding['path'], reference_sha256=binding['sha256'],
        high_risk_cautions='CONTROLLED ANSWER NOT TO MODEL') for stock, binding in references.items()])), encoding='utf-8')
    op.save(op.PLAN, dict(task='6.GJ', fixed_denominator=6, limits=deepcopy(op.LIMITS), sources=sources,
        roots=dict(temporary_db='runtime'), single_run_lock='runtime',
        runtime=dict(files_sha256={str(op.CARD): op.sha(op.CARD)}, profiles_sha256='p')))
    freeze = dict(task='6.GJ', authorized=True, approval_reference='controlled offline check',
        runtime_stop_file=str(tmp_path / 'a-stop.json'), plan_sha256=op.sha(op.PLAN),
        card_sha256=op.sha(op.CARD), full_group_source_references_frozen=True,
        source_freeze_sha256=op.sha(op.SOURCE_FREEZE))
    yield freeze
    op.gh.schedule.cache_clear()


def test_reference_hashes_only_and_saved_review_plan_roundtrip(frozen):
    op.guard(frozen)
    module = op.gh.schedule().adapter()
    assert module.ready_reference(op.read(op.PLAN)['sources'][0])['instrument_id'] == op.STOCKS[0]
    path = op.CHECKPOINT / op.STOCKS[0] / 'run/review-plan.json'
    value = dict(state='planned', items=[dict(work_id='controlled-original')])
    old = value['items']
    op.gh.phase_save(path, value)
    assert value == op.read(path) and value['items'] is not old
    assert op.read(path.with_name('b-review-plan-disk-read.json'))['reloaded_before_review_batch']


@pytest.mark.parametrize('fault', ['reference', 'seventh_company', 'budget', 'unauthorized'])
def test_bad_frozen_scope_cannot_start(frozen, fault):
    freeze = deepcopy(frozen)
    if fault == 'unauthorized':
        freeze['authorized'] = False
    elif fault == 'reference':
        Path(op.reference_bindings()[op.STOCKS[-1]]['path']).write_text('changed', encoding='utf-8')
    else:
        plan = op.read(op.PLAN)
        if fault == 'seventh_company':
            plan['sources'].append({**plan['sources'][0], 'instrument_id': '600000.SH'})
        else:
            plan['limits']['group_tokens'] += 1
        op.save(op.PLAN, plan)
        freeze['plan_sha256'] = op.sha(op.PLAN)
    with pytest.raises(AssertionError):
        op.guard(freeze)
    assert not (op.CHECKPOINT / 'group-started.json').exists()


def test_existing_dispatcher_exact_six_and_duplicate_run_blocked(frozen, monkeypatch):
    scheduler = op.gh.schedule()
    module = scheduler.adapter()
    monkeypatch.setattr(scheduler, 'protected', lambda: dict(main_writes=0))
    monkeypatch.setattr(scheduler, 'runtime_binding', lambda config: dict(profiles_sha256='p', credential_present={'p': True}))
    monkeypatch.setattr(module, 'configuration', lambda: (None, SimpleNamespace(), None))
    monkeypatch.setattr(module, 'preflight', lambda: None)
    attempted = []
    def run_company(row, reference, state, *args):
        attempted.append(row['instrument_id'])
        result = dict(instrument_id=row['instrument_id'], state='completed')
        state.complete(result)
        return result
    monkeypatch.setattr(module, 'run_company', run_company)
    freeze_path = op.HERE / 'b-controlled-freeze.json'
    op.save(freeze_path, frozen)
    with tempfile.TemporaryDirectory(prefix='company-profile-6gj-dispatch-') as runtime:
        disk_read = op.read
        def runtime_read(path):
            value = disk_read(path)
            if Path(path) == op.PLAN:
                value['roots']['temporary_db'] = runtime
                value['single_run_lock'] = str(Path(runtime) / 'run.lock')
            return value
        monkeypatch.setattr(scheduler, 'read', runtime_read)
        scheduler.run(freeze_path)
        assert sorted(attempted) == sorted(op.STOCKS)
        result = op.read(op.CHECKPOINT / 'group-result.json')
        assert result['task'] == '6.GJ' and result['fixed_denominator'] == 6
        assert not result['unstarted']
        with pytest.raises(AssertionError):
            scheduler.run(freeze_path)
        assert len(attempted) == 6
