"""Minimal 6.GH adapter boundaries; no model or network permitted."""
from __future__ import annotations

from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace

import pytest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('six_gh_b_operator_checks', HERE / 'b_operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)


@pytest.fixture(autouse=True)
def no_external_calls():
    with op.offline():
        yield


def test_exact_gg_snapshot_and_current_identity():
    receipt = op.read(op.GG / 'verification.json')
    assert all(op.sha(op.ROOT / p) == h for p, h in receipt['source_hashes'].items())
    identity = op.identity()
    assert identity['prompt_version'].endswith('.v23')
    assert identity['workpaper_review_policy'].endswith('.v17.context-evidence')
    assert identity['workpaper_business_role_review_policy'] == 'source_business_roles.v3.independent-narratives'


def test_original_typed_plans_and_config_have_exact_four_scope_and_limits():
    module = op.schedule().adapter()
    _, config, _ = module.configuration()
    assert {p.model for p in config.profiles.values()} == {'deepseek-flash', 'grok-4.7'}
    for name, profile in config.profiles.items():
        assert profile.timeout_seconds == 2450
        assert profile.attempt_timeout_seconds == (1200 if name == module.REVIEW else 600)
        assert profile.max_retries == profile.max_schema_repair_attempts == 1
    for stock in op.STOCKS:
        body = module.typed_plan(dict(instrument_id=stock, document_version='a' * 64)).model_dump(mode='json')
        assert body['instrument_ids'] == [stock]
        assert body['authorization_status'] == 'planned'
        assert body['knowledge_cutoff'] == '2026-11-25'
        assert body['budget'] == dict(seconds=6000.0, tokens=1000000,
            physical_requests=10, recoveries=3, logical_seconds=2450.0,
            priced_cost_cny='10', billing_mode='development_unpriced')
    assert op.LIMITS['group_seconds'] == 7200
    assert op.LIMITS['group_tokens'] == 4 * op.LIMITS['company_tokens']
    assert op.LIMITS['group_physical'] == 4 * op.LIMITS['company_physical']


@pytest.fixture
def frozen(tmp_path, monkeypatch):
    for name, value in dict(HERE=tmp_path, PLAN=tmp_path / 'b-plan.json',
        OUTPUT=tmp_path / 'raw4', CHECKPOINT=tmp_path / 'execution',
        MANIFEST=tmp_path / 'b-source-manifest.json', BASELINE=tmp_path / 'b-baseline.json',
        GF=tmp_path / 'old-gf', SOURCE_FREEZE=tmp_path / 'a-source-freeze.json').items():
        monkeypatch.setattr(op, name, value)
    op.schedule.cache_clear()
    code = tmp_path / 'runtime.txt'
    code.write_text('unchanged', encoding='utf-8')
    method = tmp_path / 'a-method.json'
    method.write_text('{}', encoding='utf-8')
    sources, references = [], {}
    op.GF.mkdir()
    for stock in op.STOCKS:
        pdf, cache, typed = [tmp_path / (stock + suffix) for suffix in ('.pdf', '.cache', '.plan')]
        for path in (pdf, cache, typed):
            path.write_text(stock, encoding='utf-8')
        reference = op.GF / ('a-reference-' + stock + '.json')
        # Deliberately NOT JSON. Mechanical readiness must only hash A's file.
        reference.write_text('A semantic reference not consumed by B', encoding='utf-8')
        references[stock] = dict(path=str(reference), sha256=op.sha(reference))
        sources.append(dict(instrument_id=stock, pdf=str(pdf), document_version=op.sha(pdf),
            cache_path=str(cache), cache_sha256=op.sha(cache), plan_path=str(typed), plan_sha256=op.sha(typed)))
    plan = dict(task='6.GH', fixed_denominator=4, limits=deepcopy(op.LIMITS), sources=sources,
        roots={'temporary_db': 'runtime only'}, single_run_lock='runtime only',
        runtime=dict(files_sha256={str(code): op.sha(code)}, profiles_sha256='p'))
    op.save(op.PLAN, plan)
    op.save(op.SOURCE_FREEZE, dict(references=references))
    freeze = dict(task='6.GH', authorized=True, approval_reference='offline synthetic boundary check',
        runtime_stop_file=str(tmp_path / 'a-stop.json'), plan_sha256=op.sha(op.PLAN),
        method=dict(path=str(method), sha256=op.sha(method)),
        full_group_source_references_frozen=True, source_freeze_sha256=op.sha(op.SOURCE_FREEZE))
    yield freeze
    op.schedule.cache_clear()


def test_guard_checks_all_four_hashes_without_reading_reference_semantics(frozen):
    op.guard(frozen)
    assert op.schedule().adapter().ready_reference(op.read(op.PLAN)['sources'][0])['instrument_id'] == op.STOCKS[0]


@pytest.mark.parametrize('target', ['authority', 'fifth_stock', 'limits', 'runtime', 'pdf', 'cache', 'plan', 'reference'])
def test_drift_and_bad_authority_stop_before_network_or_attempt(frozen, target):
    freeze = deepcopy(frozen)
    plan = op.read(op.PLAN)
    if target == 'authority':
        freeze['authorized'] = False
    elif target in ('fifth_stock', 'limits'):
        if target == 'fifth_stock':
            plan['sources'].append({**plan['sources'][0], 'instrument_id': '600000.SH'})
        else:
            plan['limits']['group_tokens'] += 1
        op.save(op.PLAN, plan)
        freeze['plan_sha256'] = op.sha(op.PLAN)
    else:
        row = plan['sources'][0]
        paths = dict(runtime=next(iter(plan['runtime']['files_sha256'])), pdf=row['pdf'],
            cache=row['cache_path'], plan=row['plan_path'],
            reference=str(op.GF / ('a-reference-' + op.STOCKS[0] + '.json')))
        Path(paths[target]).write_text('drift', encoding='utf-8')
    with pytest.raises(AssertionError):
        op.guard(freeze)
    assert not (op.CHECKPOINT / 'group-started.json').exists()


def test_review_plan_is_reloaded_from_disk_before_reuse(frozen):
    path = op.CHECKPOINT / op.STOCKS[0] / 'run' / 'review-plan.json'
    plan = dict(state='planned', items=[dict(work_id='original', exact_hash='a' * 64)])
    old_items = plan['items']
    op.phase_save(path, plan)
    assert plan == op.read(path) and plan['items'] is not old_items
    receipt = op.read(path.with_name('b-review-plan-disk-read.json'))
    assert receipt['sha256'] == op.sha(path) and receipt['reloaded_before_review_batch']


def test_original_dispatcher_labels_four_attempts_and_rejects_second_run(frozen, tmp_path, monkeypatch):
    ga = op.schedule()
    module = ga.adapter()
    monkeypatch.setattr(ga, 'protected', lambda: dict(old_research_files_unchanged=544))
    monkeypatch.setattr(ga, 'runtime_binding', lambda config: dict(profiles_sha256='p', credential_present={'p': True}))
    monkeypatch.setattr(module, 'configuration', lambda: (None, SimpleNamespace(), None))
    preflight, attempted = [], []
    monkeypatch.setattr(module, 'preflight', lambda: preflight.append('offline transport substitute'))
    def run_company(row, reference, state, *args):
        attempted.append(row['instrument_id'])
        result = dict(instrument_id=row['instrument_id'], state='completed')
        state.complete(result)
        return result
    monkeypatch.setattr(module, 'run_company', run_company)
    # Exercise original GA.run with a fresh owned QuoteBak runtime root.
    disk_read = op.read
    freeze_path = op.HERE / 'synthetic-freeze.json'
    op.save(freeze_path, frozen)
    with tempfile.TemporaryDirectory(prefix='company-profile-6gh-b-dispatch-') as runtime:
        direct = Path(runtime)
        def direct_read(path):
            value = disk_read(path)
            if Path(path) == op.PLAN:
                value['roots']['temporary_db'] = str(direct)
                value['single_run_lock'] = str(direct / 'run.lock')
            return value
        monkeypatch.setattr(ga, 'read', direct_read)
        ga.run(freeze_path)
        assert sorted(attempted) == sorted(op.STOCKS) and len(preflight) == 1
        assert op.read(op.CHECKPOINT / 'group-started.json')['task'] == '6.GH'
        result = op.read(op.CHECKPOINT / 'group-result.json')
        assert result['task'] == '6.GH' and result['fixed_denominator'] == 4 and not result['unstarted']
        with pytest.raises(AssertionError):
            ga.run(freeze_path)
        assert len(attempted) == 4
