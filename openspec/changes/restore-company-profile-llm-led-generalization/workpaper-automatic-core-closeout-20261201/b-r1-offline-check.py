"""R1 source-boundary and explicit-v6 wiring proofs; no live calls."""
import asyncio
from copy import deepcopy
import gzip
import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

from research.company_profile.models import ReportIdentity
from research.company_profile.workpaper_sections import (
    index_sections, build_section_packet, extract_selected_layout, selected_pages, SectionSelection,
)
from research.company_profile.workpaper_llm import (
    run_workpaper, EARNING_FIRST_SECTION_GUIDE_VERSION as V6,
    NESTED_NUMBERING_PREPROCESSING_VERSION as V9, EARNING_FIRST_INSTRUCTIONS,
)
from research.company_profile.workpaper_review import review_workpaper
from tests.unit.test_research import test_company_profile_stage_bound_contract as gh
from tests.unit.test_research import test_company_profile_6gj_automatic_core as gj
from tests.unit.test_research.test_company_profile_independent_core_policy import v3_material
from tests.unit.test_research.test_company_profile_review_failures import gateway
from tests.unit.test_research.test_company_profile_workpaper import _report
from tests.unit.test_utils.test_llm_gateway import _response

HERE = Path(__file__).resolve().parent
ROOT = Path('/home/python/Quote')
BASE_IDENTITY = gh.identity


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('R1 tests forbid network/model calls')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)


def identity():
    return {**BASE_IDENTITY(), 'section_guide_version': V6, 'preprocessing_version': V9}


def test_generic_dotted_parent_owns_plain_children_and_stops_at_next_dotted_sibling():
    pages = [dict(page=1, text='第十节 说明\n34、项目\n(1).具体方法\n总则。\n（1）第一种方法\n甲。\n'),
             dict(page=2, text='（2）第二种方法\n乙。\n(2).其他模式\n不属于前项。\n35、下项\n后文。')]
    old = index_sections(pages)
    new = index_sections(pages, nested_parenthetical_items=True)
    parent = next(s for s in new if s.section_path[-1] == '(1).具体方法')
    old_parent = next(s for s in old if s.section_id == parent.section_id)
    assert old_parent.next_title == '（1）第一种方法'
    assert parent.next_title == '(2).其他模式' and parent.end_page == 2
    children = [s for s in new if s.section_path[-1] in {'（1）第一种方法', '（2）第二种方法'}]
    assert all(s.section_path[:-1] == parent.section_path and s.level > parent.level for s in children)
    assert [s.section_id for s in old] == [s.section_id for s in new]
    assert [(s.start_page, s.start_offset) for s in old] == [(s.start_page, s.start_offset) for s in new]
    packet = build_section_packet(_report(), pages, new,
        SectionSelection(selected_section_ids=[parent.section_id], rationale='controlled syntax', stop_reason='bounded'))
    assert '乙。' in packet.model_text() and '不属于前项' not in packet.model_text()


def movie_material():
    row = next(r for r in json.loads((HERE / 'b-plan.json').read_text())['sources'] if r['instrument_id'] == '600977.SH')
    artifact = json.loads(gzip.decompress(Path(row['cache_path']).read_bytes()))
    report = ReportIdentity(instrument_id=row['instrument_id'], report_id=row['asset_id'],
        document_version=row['document_version'], report_period=row['report_period'], published_at=row['published_at'])
    return row, artifact['pages'], report


def test_real_selected_movie_subsection_includes_six_business_methods_only_on_v9():
    row, pages, report = movie_material()
    before = index_sections(pages)
    after = index_sections(pages, nested_parenthetical_items=True)
    old = next(s for s in before if s.section_id == 'section-0567')
    new = next(s for s in after if s.section_id == old.section_id)
    assert old.next_title == '（1）影视服务收入' and old.end_page == 138
    assert new.end_page == 139 and new.next_title.startswith('(2).')
    selection = SectionSelection(selected_section_ids=[new.section_id], rationale='actual saved section ID', stop_reason='owning subsection')
    pdf = Path(row['pdf']).read_bytes()
    packets = []
    for index in (before, after):
        section = next(s for s in index if s.section_id == old.section_id)
        layout = extract_selected_layout(pdf, selected_pages(index, selection), native_pages=pages,
            section_bounds=[section], preserve_note_markers=True)
        packet = build_section_packet(report, layout, index, selection, remap_layout=True,
            skip_unlocatable_sections=True, preserve_note_markers=True)
        for evidence in packet.evidence:
            for span in evidence.source_spans:
                page = next(p for p in layout if p['page'] == span.page)
                assert page['text'][span.start:span.end] == span.quote
        packets.append(packet)
    assert '（1）影视服务收入' not in packets[0].model_text()
    assert all(name in packets[1].model_text() for name in ('影视服务收入', '影视制作收入', '放映收入', '发行收入', '其他服务收入', '让渡资产使用权'))
    assert '35、 合同成本' not in packets[1].model_text()


def test_v5_six_real_navigation_payloads_and_instructions_remain_byte_compatible():
    original = json.loads((HERE / 'b-saved-input-check.json').read_text())['ordinary_vs_targeted']
    rows = json.loads((HERE / 'b-plan.json').read_text())['sources']
    class Stop(Exception): pass
    class Capture:
        offline_only = True
        def workpaper_request(self, **kwargs):
            self.request = kwargs
            raise Stop
    for row, prior in zip(rows, original):
        pages = json.loads(gzip.decompress(Path(row['cache_path']).read_bytes()))['pages']
        report = ReportIdentity(instrument_id=row['instrument_id'], report_id=row['asset_id'],
            document_version=row['document_version'], report_period=row['report_period'], published_at=row['published_at'])
        provider = Capture()
        with pytest.raises(Stop):
            run_workpaper(report=report, pages=pages, processing_identity=gh.identity(), provider=provider, work_id='v5-unchanged')
        digest = lambda value: hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
        assert digest(provider.request['payload']) == prior['current_navigation']['payload_sha256']
        assert digest(provider.request['instructions']) == prior['current_navigation']['instructions_sha256']


def test_v6_reaches_selection_extraction_and_single_review_without_new_stage_or_schema():
    pages, packet, replies = v3_material()
    replies[3] = {'repaired_facts': replies[3]['narrative_facts']}
    provider, _, transport, client, _ = gateway([_response(r) for r in replies])
    try:
        value = run_workpaper(report=_report(), pages=pages, processing_identity=identity(), provider=provider, work_id='r1-v6')
        final, _ = review_workpaper(value.workpaper, packet=packet, provider=provider, work_id='r1-v6', identity=identity())
        assert final.quality_review.status == 'completed'
        assert final.elements.revenue_model.facts[0].fact_id == 'review-add:missing-role'
        assert final.generation.prompt_version == gh.V24 and final.generation.section_guide_version == V6
        assert final.generation.preprocessing_version == V9
        assert len(transport.calls) == 5
        for i, call in enumerate(transport.calls):
            systems = '\n'.join(m['content'] for m in call['payload']['messages'] if m['role'] == 'system')
            assert (EARNING_FIRST_INSTRUCTIONS in systems) is (i < 3)
            assert 'targeted_reading' not in json.loads(call['payload']['messages'][-1]['content'])
    finally:
        asyncio.run(client.close())


def test_original_ordinary_taskservice_nonempty_v6_v9_saved_review(tmp_path, monkeypatch):
    monkeypatch.setattr(gh, 'identity', identity)
    gj.test_ordinary_taskservice_nonempty_saved_plan_and_fresh_reads_without_targets(tmp_path, monkeypatch)


@pytest.mark.parametrize('fault', ['unknown', 'no_final', 'bad_final'])
def test_v6_does_not_relax_target_or_final(fault, monkeypatch):
    monkeypatch.setattr(gh, 'identity', identity)
    gh.test_new_repair_target_and_own_final_guards_stay_strict(fault)


def r1_operator():
    spec = importlib.util.spec_from_file_location('r1_budget_checks', HERE / 'b-r1-operator.py')
    module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    return module


def test_actual_remaining_budgets_keep_first_ledger_and_common_original_deadline(tmp_path):
    import time
    op = r1_operator()
    first_plan = json.loads((HERE / 'b-plan.json').read_text())
    epoch = json.loads((HERE / 'execution/group-started.json').read_text())['started_epoch']
    for original in first_plan['sources']:
        if original['instrument_id'] not in op.STOCKS:
            continue
        bound = op.original_limits(original)
        row = {**original, 'cumulative': bound}
        budget = op.budget_for(row, tmp_path / (row['instrument_id'] + '.json'), time.monotonic() + 10000)
        assert bound['absolute_deadline_epoch'] == epoch + 6000
        assert abs(budget.deadline - time.monotonic() - (epoch + 6000 - time.time())) < 1
        assert budget.max_requests + bound['first_physical'] == 10
        assert budget.max_tokens + bound['first_tokens'] == 1000000
        assert budget.prior_logical_attempts == json.loads(Path(bound['original_ledger']).read_text())['attempts']
        assert op.sha(bound['original_ledger']) == bound['original_ledger_sha256']
    assert '000069.SZ' not in op.STOCKS and op.REVIEW_ONLY == {'000058.SZ'}


def test_expired_original_deadline_blocks_new_budget_even_with_tokens_left(tmp_path):
    op = r1_operator()
    row = json.loads((HERE / 'b-plan.json').read_text())['sources'][0]
    bound = op.original_limits(row)
    bound['absolute_deadline_epoch'] = 1
    with pytest.raises(ValueError, match='no new window'):
        op.budget_for({**row, 'cumulative': bound}, tmp_path / 'no-ledger.json', 1)
    assert not (tmp_path / 'no-ledger.json').exists()


def test_r1_five_only_dispatch_keeps_existing_scheduler_and_once_marker(tmp_path, monkeypatch):
    import tempfile
    import time
    from types import SimpleNamespace
    op = r1_operator()
    monkeypatch.setattr(op, 'R1', tmp_path)
    monkeypatch.setattr(op, 'PLAN', tmp_path / 'b-r1-plan.json')
    monkeypatch.setattr(op, 'CHECKPOINT', tmp_path / 'execution')
    monkeypatch.setattr(op, 'RAW', tmp_path / 'raw6/company_profile_common_core.v1')
    monkeypatch.setattr(op, 'guard', lambda _: None)
    monkeypatch.setattr(op.first, 'protected', lambda: dict(main_writes=0))
    scheduler = op.scheduler(); module = scheduler.adapter()
    monkeypatch.setattr(module, 'configuration', lambda: (None, SimpleNamespace(), None))
    monkeypatch.setattr(module, 'preflight', lambda: None)
    monkeypatch.setattr(module, 'ready_reference', lambda row: dict(path='controlled', sha256='h'))
    calls = []
    def controlled(row, reference, state, *args):
        calls.append(row['instrument_id']); result = dict(instrument_id=row['instrument_id'], state='completed')
        state.complete(result); return result
    monkeypatch.setattr(module, 'run_company', controlled)
    with tempfile.TemporaryDirectory(prefix='company-profile-6gj-r1-dispatch-') as root:
        op.save(op.PLAN, dict(sources=[dict(instrument_id=s) for s in op.STOCKS],
            roots=dict(temporary_db=root), single_run_lock=str(Path(root) / 'run.lock'),
            group_absolute_deadline_epoch=time.time() + 300,
            runtime=dict(profiles_sha256='p', credential_present={'p': True})))
        freeze = tmp_path / 'b-r1-controlled-freeze.json'
        op.save(freeze, dict(runtime_stop_file=str(tmp_path / 'a-stop.json')))
        scheduler.run(freeze)
        assert sorted(calls) == sorted(op.STOCKS) and '000069.SZ' not in calls
        result = op.read(op.CHECKPOINT / 'group-result.json')
        assert result['fixed_denominator'] == 5 and result['task'] == '6.GJ.R1'
        assert op.read(op.CHECKPOINT / 'group-started.json')['task'] == '6.GJ.R1'
        with pytest.raises(AssertionError):
            scheduler.run(freeze)


def test_saved_current_sege_recheck_v6_uses_no_selection_extraction_or_old_opinions(tmp_path):
    from dataclasses import replace
    import shutil
    from research.company_profile.operations import CompanyProfileTaskService
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper import workpaper_elements
    from research.company_profile.workpaper_review import CURRENT_DRAFT_REVIEW_POLICY, current_review_draft
    from research.storage import ResearchStorageManager
    from research.business_profile_production_operations import BusinessProfileAnnouncementFrontierRepository
    from tests.unit.test_research.test_business_profile_production_operations import _announcement
    from utils.config_manager import ResearchConfig, ResearchStorageConfig

    op = r1_operator()
    stock = '000058.SZ'
    row = next(r for r in json.loads((HERE / 'b-plan.json').read_text())['sources'] if r['instrument_id'] == stock)
    output = tmp_path / 'output'; namespace = output / 'company_profile_common_core.v1'; namespace.mkdir(parents=True)
    original = op.first.OUTPUT / 'company_profile_common_core.v1'
    old = {}
    for path in original.glob('bp-work-*.json'):
        if json.loads(path.read_text())['report']['instrument_id'] == stock:
            shutil.copy2(path, namespace / path.name); old[path.name] = op.sha(path)
    reader = CompanyProfileReadService(output)
    latest = json.loads((HERE / f'execution/{stock}/run/automatic-final-api.json').read_text())['latest_reading_work_id']
    plan = reader.plan_review_recovery(stock, request_id='r1-current-controlled', reading_work_id=latest,
        source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)
    base = reader._latest_by_instrument(work_id=latest, include_enrichments=True)[stock]
    seed, _, _ = reader._prepare_review_recovery(base, source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)
    reply = dict(reviewed_fact_ids=[f.fact_id for e in workpaper_elements(seed).values() for f in e.facts], findings=[])
    provider, _, transport, client, budget = gateway([_response(reply)])
    budget.prices = {k: replace(v, context_tokens=1000000) for k, v in budget.prices.items()}
    db = str(tmp_path / 'research.db')
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(db_path=db,
        financials_db_path=db, valuation_db_path=db, interests_db_path=db, attach_quotes_db=False)))
    pages = json.loads(gzip.decompress(Path(row['cache_path']).read_bytes()))['pages']
    try:
        storage.initialize()
        BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(
            instrument=dict(instrument_id=stock, symbol='000058', exchange='SZSE'),
            record=_announcement(row['source_announcement_id'], '公司2025年年度报告', published_at=row['published_at']))
        service = CompanyProfileTaskService(storage=storage, output_root=output, checkpoint_root=tmp_path / 'checkpoint',
            provider=provider, processing_identity=identity(), execution_budget=budget, token_budget=1000000,
            page_source=lambda _: dict(report=base.report.model_dump(mode='json'), pages=pages, source_pdf_path=row['pdf']))
        result = asyncio.run(service.execute_review_batch([json.loads(json.dumps(plan))],
            knowledge_cutoff='2026-11-25', max_elapsed_seconds=180))
        assert result['items'][0]['review_status'] in {'completed', 'completed_with_open_findings'}, result
        assert len(transport.calls) == 1
        payload = json.loads(transport.calls[0]['payload']['messages'][-1]['content'])
        assert payload['draft'] == current_review_draft(seed)
        assert not {'quality_review', 'use_review', 'targeted_reading'} & payload['draft'].keys()
        assert EARNING_FIRST_INSTRUCTIONS in transport.calls[0]['payload']['messages'][0]['content']
        assert all(op.sha(namespace / name) == value for name, value in old.items())
        queried = service.reads.query([stock])
        exported = service.reads.export([stock], export_directory=tmp_path / 'export')
        assert queried['profiles'] == exported['profiles'] == CompanyProfileReadService(output).query([stock])['profiles']
    finally:
        asyncio.run(client.close())
