"""6.GI direct proof only: no network, source truth or production writes."""
import asyncio
from copy import deepcopy
from functools import lru_cache
import importlib.util
import json
from pathlib import Path
import socket
from unittest.mock import patch

import pytest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('six_gi_b_operator_checks', HERE / 'b_operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)


@lru_cache(maxsize=1)
def main_reader():
    from research.company_profile.reads import CompanyProfileReadService
    return CompanyProfileReadService(op.MAIN)


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('6.GI checks forbid real network')
    monkeypatch.setattr(socket, 'getaddrinfo', denied)
    monkeypatch.setattr(socket.socket, 'connect', denied)
    monkeypatch.setattr(socket.socket, 'connect_ex', denied)


def test_saved_plan_limits_parent_questions_and_real_source_bindings():
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan
    plan = op.read(op.PLAN)
    assert plan['limits'] == op.LIMITS and plan['fixed_denominator'] == 3
    assert plan['target_question_denominator'] == 4
    assert plan['identity'] == op.identity()
    assert all(op.sha(p) == h for p, h in plan['runtime'].items())
    assert op.protected()['old_research_files_unchanged'] == 552
    _, config, _ = op.helper().configuration()
    for name, profile in config.profiles.items():
        assert profile.attempt_timeout_seconds == (1200 if name == op.REVIEW else 600)
        assert profile.timeout_seconds == 2450
        assert profile.max_retries == profile.max_schema_repair_attempts == 1
    for row in plan['sources']:
        raw = Path(row['plan_path']).read_text()
        bound = WorkpaperEnrichmentPlan.model_validate_json(raw)
        stock = row['instrument_id']
        assert bound.base_work_id == op.PARENTS[stock]
        assert [target.model_dump(mode='json') for target in bound.targets] == op.TARGETS[stock]
        assert bound.base_workpaper_sha256 == row['parent_workpaper_sha256']
        assert op.sha(row['pdf']) == row['document_version']
        assert op.sha(row['cache_path']) == row['cache_sha256']
        assert all(op.sha(seed['path']) == seed['sha256'] for seed in row['seed_files'])
        assert op.jd(main_reader().research_profile(stock)) == row['before_profile_sha256']


def test_adapter_reloads_json_before_constructing_original_task_service():
    from research.company_profile import operations
    from types import SimpleNamespace
    row = op.read(op.PLAN)['sources'][1]
    seen = []
    async def capture(**kwargs):
        assert kwargs['action'] == 'enrich'
        assert kwargs['knowledge_cutoff'] == '2026-11-25'
        assert kwargs['instrument_ids'] == ('000750.SZ',)
        assert kwargs['processing_identity'] == op.identity()
        assert kwargs['enrichment_plan'] == op.read(row['plan_path'])
        assert kwargs['max_items'] == 1 and kwargs['max_elapsed_seconds'] == 5999
        assert len(kwargs['enrichment_plan']['targets']) == 2
        seen.append(True)
        return {'adapter_only': True}
    with patch.object(operations, 'execute_published_task', capture):
        assert asyncio.run(op.invoke(row, storage=object(), access=object(), provider=object(),
            budget=SimpleNamespace(remaining_time=lambda: 5999), output=Path('/unused/read-only'))) == {'adapter_only': True}
    assert seen == [True]


def controlled_supplement(stock, tmp_path, *, status='resolved', damage=None):
    """Reuse actual parent bytes, then a clearly synthetic local support object."""
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import CompanyProfileWorkpaper, workpaper_elements
    from research.company_profile.workpaper_delivery import bind_workpaper_use_review
    from research.company_profile.workpaper_enrichment import workpaper_gap_hash
    from tests.unit.test_research.test_company_profile_workpaper_delivery import model_review, use_review

    row = next(row for row in op.read(op.PLAN)['sources'] if row['instrument_id'] == stock)
    output = tmp_path / 'output'
    op.seed(row, output)
    reader = CompanyProfileReadService(output)
    before = reader.research_profile(stock)
    original = next(item for item in row['seed_files'] if item['work_id'] == row['base_work_id'])
    parent = CompanyProfileRuntimeRecordV3.model_validate_json(Path(original['path']).read_text())
    raw = parent.workpaper.model_dump(mode='json')
    raw.update(quality_review=None, use_review=None, origin='llm_generated')
    sample = deepcopy(raw['elements']['revenue_model']['facts'][0])
    sample['fact_id'] = '6gi-controlled-support'
    for name in raw['elements']:
        raw['elements'][name].update(facts=[], status='unclear', limitations=['控制测试未读此要素。'])
    raw['elements']['revenue_model'].update(facts=[sample], status='observed', limitations=[])
    raw['supply_chain'] = None
    raw['company_features'] = None
    paper = model_review(CompanyProfileWorkpaper.model_validate(raw))
    review = use_review(paper, {sample['fact_id']: 'source_checked'})
    target = next(item['target_gap'] for item in op.read(HERE / 'a-api-baseline.json')['companies']
                  if item['instrument_id'] == stock)
    decision = dict(parent_report=row['report'], parent_work_id=row['base_work_id'],
        parent_workpaper_sha256=row['parent_workpaper_sha256'], parent_gap_sha256=workpaper_gap_hash(target),
        status=status, supporting_fact_ids=[sample['fact_id']], reason='仅本地控制测试，非真实内容新增或源审结论。',
        remaining_questions=['第二个独立收入问题仍未回答。'] if status == 'partial' else [])
    review['gap_decisions'] = [decision]
    if damage == 'report':
        decision['parent_report'] = {**row['report'], 'document_version': 'wrong-report'}
    elif damage == 'fact':
        decision['supporting_fact_ids'] = ['unknown-fact']
    elif damage == 'source_only':
        review['decisions'][0]['disposition'] = 'source_only'
    elif damage == 'unverified':
        paper = paper.model_copy(update={'quality_review': None})
    elif damage == 'gap':
        decision['parent_gap_sha256'] = '0' * 64
    elif damage == 'parent_hash':
        decision['parent_workpaper_sha256'] = '0' * 64
    elif damage == 'parent_work':
        decision['parent_work_id'] = 'unrelated-reading'
    paper = bind_workpaper_use_review(paper, review)
    identity = dict(parent.execution.input_identity.processing_identity)
    for key in ('independent_research_release', 'workpaper_review_recovery'):
        identity.pop(key, None)
    identity['workpaper_enrichment'] = op.read(row['plan_path'])
    execution = parent.execution.model_copy(update={'input_identity': parent.execution.input_identity.model_copy(
        update={'processing_identity': identity})})
    child = parent.model_copy(update={'work_id': '6gi-controlled-' + stock.replace('.', '-'),
        'execution': execution, 'workpaper': paper})
    CompanyProfileResearchWriter(output).persist(child)
    return row, before, CompanyProfileReadService(output).research_profile(stock), output


@pytest.mark.parametrize('stock', list(op.PARENTS))
def test_exact_one_gap_closes_on_each_actual_parent_others_and_prior_facts_survive(stock, tmp_path):
    from research.company_profile.annual_render import render_annual_profiles
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_enrichment import workpaper_gap_hash
    row, before, after, output = controlled_supplement(stock, tmp_path)
    old = {(item['reading_work_id'], workpaper_gap_hash(item)): item for item in before['information_gaps']}
    new = {(item['reading_work_id'], workpaper_gap_hash(item)): item for item in after['information_gaps']}
    wanted = (row['base_work_id'], row['target_gap_sha256'])
    assert new[wanted]['active'] is False and new[wanted]['gap_resolution']['status'] == 'resolved'
    for key, gap in old.items():
        if key != wanted:
            assert new[key].get('active', True) == gap.get('active', True)
            assert 'gap_resolution' not in new[key]
    prior = {(f['reading_work_id'], f['element'], f['fact_id']): f for f in before['facts']}
    current = {(f['reading_work_id'], f['element'], f['fact_id']): f for f in after['facts']}
    assert all(current.get(key) == value for key, value in prior.items())
    assert '本缺项已由有源补读解决' in render_annual_profiles([after])
    reader = CompanyProfileReadService(output)
    exported = reader.export((stock,), export_directory=tmp_path / 'export')
    assert exported['profiles'] == CompanyProfileReadService(output).query((stock,))['profiles']
    assert op.read(Path(exported['export_directory']) / 'annual_profiles.json')['profiles'] == [after]
    assert main_reader().research_profile(stock) == before


def test_partial_guohai_retains_second_question_and_gap(tmp_path):
    row, _, after, _ = controlled_supplement('000750.SZ', tmp_path, status='partial')
    gap = next(g for g in after['information_gaps'] if g.get('gap_resolution'))
    assert gap['active'] is True and gap['gap_resolution']['remaining_questions']
    assert gap['gap_resolution']['status'] == 'partial'
    assert len(op.read(row['plan_path'])['targets']) == 2


@pytest.mark.parametrize('damage', ['report', 'fact', 'source_only', 'unverified'])
def test_wrong_report_or_unsupported_facts_cannot_close_a_gap(damage, tmp_path):
    with pytest.raises(ValueError):
        controlled_supplement('000750.SZ', tmp_path, damage=damage)


@pytest.mark.parametrize('damage', ['gap', 'parent_hash', 'parent_work'])
def test_stale_parent_or_gap_is_explicitly_limited_not_closed(damage, tmp_path):
    _, before, after, _ = controlled_supplement('000750.SZ', tmp_path, damage=damage)
    assert after['gap_follow_up_errors']
    assert not any(g.get('gap_resolution') for g in after['information_gaps'])
    assert sum(g.get('active', True) for g in after['information_gaps']) >= sum(g.get('active', True) for g in before['information_gaps'])


def test_empty_gap_decisions_preserve_existing_serialized_workpapers():
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    for row in op.read(op.PLAN)['sources']:
        for item in row['seed_files']:
            record = CompanyProfileRuntimeRecordV3.model_validate_json(Path(item['path']).read_text())
            payload = record.model_dump(mode='json')
            assert 'gap_decisions' not in json.dumps(payload, ensure_ascii=False)


def test_original_taskservice_enrich_from_disk_plan_is_idempotent_and_three_reads_match(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_review import workpaper_hash
    from research.company_profile.task_entry import _save_result
    from tests.unit.test_research.test_company_profile_enrichment import bootstrap, SupplementProvider
    from tests.unit.test_research.test_company_profile_review_execution import storage_for
    from tests.unit.test_research.test_company_profile_workpaper import PAGES, _report
    from utils.llm.budget import LlmRunBudget
    import time

    _, parent = bootstrap(tmp_path)
    output = tmp_path / 'output'
    reader = CompanyProfileReadService(output)
    planned = reader.plan_enrichment('600000.SH', request_id='gi-controlled-from-disk', targets=[
        {'element': 'revenue_model', 'question': '控制问题一如何赚钱？'},
        {'element': 'revenue_model', 'question': '控制问题二如何赚钱？'}])['enrichment_plan']
    path = tmp_path / 'enrich-plan.json'
    _save_result(path, planned)
    row = dict(instrument_id='600000.SH', checkpoint=tmp_path / 'checkpoint', plan_path=str(path), plan_sha256=op.sha(path))
    source = SimpleNamespace(source=lambda *args: {'report': _report(), 'pages': PAGES})
    monkeypatch.setattr(op, 'helper', lambda: source)
    monkeypatch.setattr(op, 'identity', lambda: workpaper_processing_identity(real=False, review=True))
    provider = SupplementProvider()
    storage = storage_for(tmp_path)
    budget = LlmRunBudget(deadline=time.monotonic() + 180, prices={}, max_tokens=1000000, max_requests=10,
        run_authorization='company_profile_workpaper_development.2026-11-11')
    kwargs = dict(storage=storage, access=None, provider=provider, budget=budget, output=output)
    first = asyncio.run(op.invoke(row, **kwargs))
    assert first['state'] == 'completed' and first['action'] == 'enrich'
    assert len(provider.calls) == 3
    assert all(c['payload']['targeted_reading']['targets'] == planned['targets'] for c in provider.calls)
    # A second application-service instance consumes the same saved plan without sending.
    second = asyncio.run(op.invoke(row, **kwargs))
    assert second['state'] == 'completed' and len(provider.calls) == 3
    current = CompanyProfileReadService(output).research_profile('600000.SH')
    assert current['latest_reading_work_id'] != parent.work_id
    assert current['readings'][-1]['enrichment']['base_workpaper_sha256'] == workpaper_hash(parent.workpaper)
    assert any(f['fact'] for f in current['facts'] if f['reading_work_id'] != parent.work_id)
    exported = CompanyProfileReadService(output).export(('600000.SH',), export_directory=tmp_path / 'export')
    assert exported['profiles'] == CompanyProfileReadService(output).query(('600000.SH',))['profiles']
    assert op.read(Path(exported['export_directory']) / 'annual_profiles.json')['profiles'] == [current]
