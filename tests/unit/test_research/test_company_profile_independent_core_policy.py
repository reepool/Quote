"""6.GD controlled wire/consumption proofs, never a real-model quality claim."""
import asyncio
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest

from research.company_profile.workpaper import (
    BUSINESS_ROLE_INDEPENDENT_CORE_POLICY as V3, BUSINESS_ROLE_REVIEW_FLAG,
    CompanyProfileWorkpaper, WorkpaperDraftResponse, WorkpaperFact,
    _check_fact_source, bind_workpaper_draft, normalize_workpaper_draft,
    workpaper_draft_wire_schema, workpaper_repair_wire_schema,
)
from research.company_profile.workpaper_llm import run_workpaper, workpaper_processing_identity
from research.company_profile.workpaper_review import review_workpaper
from tests.unit.test_research.test_company_profile_business_role_review_policy import material, sha
from tests.unit.test_research.test_company_profile_qualitative_core_policy import wire_exercise
from tests.unit.test_research.test_company_profile_review_failures import gateway
from tests.unit.test_research.test_company_profile_workpaper import _report
from tests.unit.test_research.test_company_profile_workpaper_review import Provider
from tests.unit.test_utils.test_llm_gateway import _response

CHANGE = Path(__file__).resolve().parents[3] / 'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization'
GC = CHANGE / 'workpaper-core-gap-effect-20261129'
GA = CHANGE / 'workpaper-complete-auto-prospective20-20261129'


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('6.GD B forbids real network/model calls')
    monkeypatch.setattr('socket.getaddrinfo', denied)
    monkeypatch.setattr('socket.create_connection', denied)


def identity():
    result = workpaper_processing_identity(real=False, review=True, subject_scope_limits=True,
        business_role_review_policy=V3)
    result.update(quality_review_profile='review', repair_profile='test')
    # This historical v3 suite freezes the v23 dual-array wire. v24 has its own tests.
    from research.company_profile.workpaper import WORKPAPER_COMPACT_PROMPT_VERSION, WORKPAPER_CONTEXT_REVIEW_POLICY
    from research.company_profile.workpaper_llm import SECTION_GUIDE_VERSION
    result.update(prompt_version=WORKPAPER_COMPACT_PROMPT_VERSION,
        workpaper_review_policy=WORKPAPER_CONTEXT_REVIEW_POLICY, section_guide_version=SECTION_GUIDE_VERSION,
        source_binding_policy='company_workpaper_source_literals.column-wrapped-amounts.v8')
    return result


def v3_material():
    pages, packet, replies = material()
    raw = replies[1]
    for element in raw['elements'].values():
        element['narrative_facts'] = []
    core = raw['elements']['business_structure']
    core['narrative_facts'] = core['facts']
    core['facts'] = []
    bad = deepcopy(raw['elements']['scale_and_mix']['facts'][0])
    bad.update(fact_id='bad-amount', text='公司商品购销收入777.00元。')
    bad['metrics'][0].update(name='商品购销收入', raw_value='777.00', value='777.00')
    core['facts'] = [bad]
    malformed = deepcopy(bad)
    malformed['fact_id'] = 'bad-format'
    malformed['metrics'][0]['value'] = 'not-a-number'
    core['facts'].append(malformed)
    replies[3] = {'repaired_facts': [], 'narrative_facts': replies[3]['repaired_facts']}
    return pages, packet, replies


def bind(raw, packet):
    return bind_workpaper_draft(WorkpaperDraftResponse.model_validate(normalize_workpaper_draft(
        raw, business_role_policy=V3)), report=packet.report, reading_scope=packet.reading_scope,
        evidence=packet.evidence, origin='controlled_fixture')


def test_explicit_wire_schema_and_local_flatten_keep_original_authored_core():
    _, packet, replies = v3_material()
    original = deepcopy(replies[1])
    draft_schema = workpaper_draft_wire_schema(business_role_policy=V3)
    repair_schema = workpaper_repair_wire_schema(business_role_policy=V3)
    assert draft_schema['$defs']['WorkpaperNarrativeFact']['properties']['metrics']['maxItems'] == 0
    assert 'narrative_facts' in repair_schema['required']
    assert 'narrative_facts' not in json.dumps(workpaper_draft_wire_schema())
    paper = bind(original, packet)
    core = paper.elements.business_structure
    assert [f.fact_id for f in core.facts] == ['main']
    assert core.facts[0].model_dump(mode='json') == original['elements']['business_structure']['narrative_facts'][0]
    assert any('bad-format' in note for note in core.limitations)
    assert any('bad-amount' in note for note in paper.standardization_notes)
    assert any('独立业务叙述缺项' in n for n in paper.elements.revenue_model.limitations)
    assert paper.schema_version == 'company_profile_workpaper.v1'
    assert all('narrative_facts' not in e for e in paper.model_dump(mode='json')['elements'].values())
    assert replies[1] == original


@pytest.mark.parametrize('fault', ['metrics', 'missing_metrics', 'typed', 'bad_prose', 'duplicate', 'unknown_evidence'])
def test_invalid_narrative_is_not_cleaned_or_allowed_to_poison_an_independent_core(fault):
    _, packet, replies = v3_material()
    raw = replies[1]
    bad = deepcopy(raw['elements']['business_structure']['narrative_facts'][0])
    bad['fact_id'] = 'bad-narrative'
    if fault == 'metrics':
        bad['metrics'] = deepcopy(raw['elements']['scale_and_mix']['facts'][0]['metrics'])
    elif fault == 'missing_metrics':
        bad.pop('metrics')
    elif fault == 'typed':
        bad['subject_scope'] = 'invented-scope'
    elif fault == 'bad_prose':
        bad['text'] = '公司收入777.00元。'
    elif fault == 'duplicate':
        bad['fact_id'] = 'main'
    elif fault == 'unknown_evidence':
        bad['evidence_ids'] = ['unknown-source']
    raw['elements']['business_structure']['narrative_facts'].append(bad)
    before = deepcopy(raw)
    if fault in ('duplicate', 'unknown_evidence'):
        with pytest.raises(ValueError, match='duplicate|outside'):
            bind(raw, packet)
    else:
        paper = bind(raw, packet)
        assert [f.fact_id for f in paper.elements.business_structure.facts] == ['main']
        assert any('bad-narrative' in n for n in paper.elements.business_structure.limitations)
    assert raw == before


def test_gateway_task_service_writer_query_export_fresh_nonempty(tmp_path):
    from research.business_profile_production_operations import BusinessProfileAnnouncementFrontierRepository
    from research.company_profile.operations import CompanyProfileTaskService
    from research.company_profile.reads import CompanyProfileReadService
    from research.storage import ResearchStorageManager
    from tests.unit.test_research.test_business_profile_production_operations import _announcement
    from utils.config_manager import ResearchConfig, ResearchStorageConfig

    pages, _, replies = v3_material()
    provider, _, transport, client, budget = gateway([_response(r) for r in replies])
    db = str(tmp_path / 'research.db')
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(db_path=db,
        financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(tmp_path / 'quotes.db'), attach_quotes_db=False)))
    try:
        storage.initialize()
        BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(
            instrument=dict(instrument_id='600000.SH', symbol='600000', exchange='SSE'),
            record=_announcement('independent-core-fixture', '公司2025年年度报告', published_at='2026-04-01T16:00:00+00:00'))
        service = CompanyProfileTaskService(storage=storage, output_root=tmp_path / 'output',
            checkpoint_root=tmp_path / 'checkpoints', page_source=lambda _: dict(report=_report(), pages=pages),
            provider=provider, processing_identity=identity(), execution_budget=budget, token_budget=1_000_000)
        result = asyncio.run(service.execute('run', knowledge_cutoff='2026-11-29',
            instrument_ids=('600000.SH',), max_items=1, max_elapsed_seconds=180))
        assert result['state'] == 'completed', result
        query = asyncio.run(service.execute('query', instrument_ids=('600000.SH',)))
        exported = asyncio.run(service.execute('export', instrument_ids=('600000.SH',), output_directory=tmp_path / 'export'))
        fresh = CompanyProfileReadService(tmp_path / 'output')
        assert query['profiles'] == exported['profiles'] == fresh.query(('600000.SH',))['profiles']
        paper = CompanyProfileWorkpaper.model_validate(query['profiles'][0]['workpaper'])
        assert paper.elements.business_structure.facts[0].fact_id == 'main'
        assert paper.elements.revenue_model.facts[0].fact_id == 'review-add:missing-role'
        assert paper.elements.revenue_model.facts[0].metrics == ()
        assert paper.quality_review.findings[0].resolution == 'corrected_pending_trust'
        assert paper.quality_review.status == 'completed'
        assert any('bad-amount' in n for n in paper.standardization_notes)
        assert any('bad-format' in n for n in paper.elements.business_structure.limitations)
        api = fresh.research_profile('600000.SH')
        visible = {f['fact_id'] for f in api['facts'] if f['fact'] is not None}
        assert {'main', 'revenue', 'review-add:missing-role'} <= visible
        assert not {'bad-amount', 'bad-format'} & visible
        assert api == CompanyProfileReadService(tmp_path / 'output').research_profile('600000.SH')
        assert not query['profiles'][0]['core_complete']  # controlled is not real quality
        assert len(transport.calls) == 5
        assert len(set(service.runtime.writer.paths)) == 1  # original sole writer
        for call in transport.calls[1:]:
            body = json.loads(call['payload']['messages'][-1]['content'])
            assert body[BUSINESS_ROLE_REVIEW_FLAG] == V3
        for index in (1, 3):
            payload = transport.calls[index]['payload']
            assert 'response_format' not in payload  # local isolation precedes schema retry
            assert 'WorkpaperNarrativeFact' in payload['messages'][0]['content']
        assert provider.workpaper_receipts[1]['response_payload'] == replies[1]
        assert provider.workpaper_receipts[3]['response_payload'] == replies[3]
    finally:
        asyncio.run(client.close())


@pytest.mark.parametrize('fault', ['accepted', 'no_final', 'wrong_final_id', 'wrong_final_evidence', 'final_rejected', 'metrics', 'bad_prose', 'unknown_evidence', 'duplicate', 'unknown_id'])
def test_independent_repair_needs_own_final_and_cannot_cross_group_identity_allowlist(fault):
    pages, packet, replies = v3_material()
    paper = bind(replies[1], packet)
    repair = deepcopy(replies[3])
    candidate = repair['narrative_facts'][0]
    if fault == 'metrics':
        candidate['metrics'] = deepcopy(replies[1]['elements']['scale_and_mix']['facts'][0]['metrics'])
    elif fault == 'bad_prose':
        candidate['text'] += '营业收入777.00元。'
    elif fault == 'unknown_evidence':
        candidate['evidence_ids'] = ['unknown-source']
    elif fault == 'duplicate':
        repair['repaired_facts'] = [deepcopy(candidate)]
    elif fault == 'unknown_id':
        candidate['fact_id'] = 'unflagged'
    final = deepcopy(replies[4])
    if fault == 'no_final':
        old, _ = review_workpaper(paper, packet=packet, provider=Provider(deepcopy(replies[2:])),
            work_id='old-controlled-final', identity=identity())
        paper = paper.model_copy(update={'quality_review': old.quality_review})
        final = ValueError('CONTROLLED final unavailable')
    elif fault == 'wrong_final_id':
        final['checked_fact_ids'] = ['old-final-id']
    elif fault == 'final_rejected':
        final['checks'][0]['accepted'] = False
    elif fault == 'wrong_final_evidence':
        final['checks'][0]['evidence_ids'] = ['unknown-final-source']
    provider = Provider([replies[2], repair, final])
    reviewed, _ = review_workpaper(paper, packet=packet, provider=provider,
        work_id='controlled-6gd', identity=identity())
    assert reviewed.elements.business_structure.facts == paper.elements.business_structure.facts
    assert bool(reviewed.elements.revenue_model.facts) is (fault == 'accepted')
    if fault == 'accepted':
        assert provider.calls[-1]['payload']['candidates'] == [WorkpaperFact.model_validate(candidate).model_dump(mode='json')]
    elif fault in ('metrics', 'bad_prose', 'unknown_evidence'):
        assert len(provider.calls) == 2
        assert any('修订源检查隔离' in n for n in reviewed.standardization_notes)
    elif fault in ('duplicate', 'unknown_id'):
        assert 'unflagged or duplicate' in reviewed.quality_review.error
    reviewed.validate_pages(pages)


@pytest.mark.parametrize('bad_kind', ['number', 'typed', 'narrative_metrics'])
def test_actual_gateway_repair_withholds_bad_sibling_without_losing_narrative(bad_kind):
    pages, packet, replies = v3_material()
    second = deepcopy(replies[2]['findings'][0])
    second.update(finding_id='optional-amount', explanation='CONTROLLED optional amount defect')
    replies[2]['findings'].append(second)
    bad = deepcopy(replies[1]['elements']['business_structure']['facts'][0])
    bad['fact_id'] = 'review-add:optional-amount'
    if bad_kind == 'typed':
        bad['metrics'][0]['value'] = 'not-a-number'
    if bad_kind == 'narrative_metrics':
        replies[3]['narrative_facts'].append(bad)
    else:
        replies[3]['repaired_facts'].append(bad)
    provider, _, transport, client, _ = gateway([_response(r) for r in replies])
    try:
        result = run_workpaper(report=_report(), pages=pages, processing_identity=identity(),
            provider=provider, work_id='v3-gateway-repair')
        reviewed, _ = review_workpaper(result.workpaper, packet=packet, provider=provider,
            work_id='v3-gateway-repair', identity=identity())
        assert reviewed.elements.revenue_model.facts[0].fact_id == 'review-add:missing-role'
        assert reviewed.quality_review.findings[1].resolution == 'repair_rejected'
        assert len(transport.calls) == 5
        body = json.loads(transport.calls[-1]['payload']['messages'][-1]['content'])
        assert [c['fact_id'] for c in body['candidates']] == ['review-add:missing-role']
        assert provider.workpaper_receipts[3]['response_payload'] == replies[3]
    finally:
        asyncio.run(client.close())


def test_company_features_and_source_native_years_keep_original_capacity():
    from tests.unit.test_research.test_company_profile_workpaper_features import material as feature_material
    _, packet, raw, _ = feature_material()
    original = deepcopy(raw['company_features'])
    for element in raw['elements'].values():
        element['narrative_facts'] = []
    core = raw['elements']['business_structure']
    core['narrative_facts'], core['facts'] = core['facts'], []
    result = bind(raw, packet)
    from research.company_profile.workpaper import WorkpaperElement
    assert result.company_features == WorkpaperElement.model_validate(original)
    assert len(result.company_features.facts) == 2 and result.company_features.facts[1].metrics
    # Year digits in source-authored prose are not forbidden by empty metrics.
    pages, packet, replies = v3_material()
    narrative = replies[1]['elements']['business_structure']['narrative_facts'][0]
    narrative['text'] = '公司计划2026年扩建仓库，尚未完成。'
    narrative['period'] = '2026年计划'
    result = bind(replies[1], packet)
    assert result.elements.business_structure.facts[0].text == narrative['text']


def test_v3_grouped_decimal_ordinary_fact_recovers_before_typed_check_and_gateway_consumption():
    from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, GROUPED_DECIMAL_METRIC_FORMAT_POLICY
    from research.company_profile.workpaper_sections import build_section_packet, index_sections
    from tests.unit.test_research.test_company_profile_workpaper import _selection
    pages, _, replies = v3_material()
    pages = tuple({**p, 'text': p['text'].replace('100.00', '1,234.00')} for p in pages)
    packet = build_section_packet(_report(), pages, index_sections(pages), _selection(index_sections(pages)))
    ordinary = replies[1]['elements']['scale_and_mix']['facts'][0]
    ordinary['text'] = '报告表列本期营业收入1,234.00元。'
    ordinary['metrics'][0].update(raw_value='1,234.00', value='1,234.00')
    original = deepcopy(replies[1])
    normalized = normalize_workpaper_draft(original, business_role_policy=V3,
        metric_format_policy=GROUPED_DECIMAL_METRIC_FORMAT_POLICY)
    fact = normalized['elements']['scale_and_mix']['facts'][0]
    assert fact['metrics'][0]['value'] == '1234.00'
    assert fact['metrics'][0]['raw_value'] == '1,234.00'
    assert fact['text'] == ordinary['text']
    assert original == replies[1]
    provider, _, _, client, _ = gateway([_response(r) for r in replies[:2]])
    try:
        policy = {**identity(), METRIC_FORMAT_FLAG: GROUPED_DECIMAL_METRIC_FORMAT_POLICY}
        result = run_workpaper(report=_report(), pages=pages, processing_identity=policy,
            provider=provider, work_id='v3-grouped-decimal')
        retained = result.workpaper.elements.scale_and_mix.facts[0]
        assert retained.metrics[0].value == '1234.00'
        assert retained.metrics[0].raw_value == '1,234.00'
        assert retained.text == ordinary['text']
        assert result.workpaper.elements.business_structure.facts[0].fact_id == 'main'
        assert provider.workpaper_receipts[1]['response_payload'] == original
        result.workpaper.validate_pages(pages)
    finally:
        asyncio.run(client.close())


def test_v2_full_wire_bytes_remain_equal_to_frozen_gb_receipt():
    baseline = json.loads((CHANGE / 'workpaper-qualitative-core-policy-20261129/b-self-check.json').read_text())
    calls, _ = wire_exercise()
    assert [sha(c['payload']) for c in calls] == baseline['wire_proof']['payload_sha256']


@pytest.mark.parametrize('code', ['600377.SH', '601398.SH', '601007.SH', '601818.SH'])
def test_saved_ga_rejection_still_rejects_beside_controlled_independent_main(code):
    diagnostics = json.loads((GA / 'b-saved-rejection-diagnostics.json').read_text())
    row = next(r for r in diagnostics['companies'] if r['instrument_id'] == code)
    target = row['local_rejected_targets'][0]
    path = Path(target['saved_path'])
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    raw = json.loads(path.read_text())
    saved = CompanyProfileWorkpaper.model_validate(raw['workpaper'])
    bad = raw
    for part in target['json_pointer'].strip('/').split('/'):
        bad = bad[int(part)] if isinstance(bad, list) else bad[part]
    with pytest.raises(ValueError, match='absent from cited source'):
        _check_fact_source(WorkpaperFact.model_validate(bad), {e.evidence_id: e for e in saved.evidence}, check_units=True)
    # Separately authored controlled assertion: not made by deleting bad.metrics/text.
    main = saved.elements.business_structure.facts[0]
    narrative = dict(fact_id='controlled-main-role', text=main.text, subject_scope=main.subject_scope,
        period=main.period, evidence_ids=list(main.evidence_ids), metrics=[])
    draft = {'elements': saved.elements.model_dump(mode='json')}
    for element in draft['elements'].values():
        element['narrative_facts'] = []
    core = draft['elements']['business_structure']
    core['narrative_facts'] = [narrative]
    core['facts'].append(deepcopy(bad))
    paper = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(normalize_workpaper_draft(
        draft, business_role_policy=V3)), report=saved.report, reading_scope=saved.reading_scope,
        evidence=saved.evidence, origin='controlled_fixture')
    assert any(f.fact_id == 'controlled-main-role' and not f.metrics for f in paper.elements.business_structure.facts)
    assert not any(f.fact_id == bad['fact_id'] for f in paper.elements.business_structure.facts)
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before == target['saved_sha256']


@pytest.mark.parametrize('code', ['601818.SH', '300059.SZ'])
def test_gc_saved_positive_extraction_facts_preserved_without_financial_rerun(code):
    path = next((GC / 'b-raw' / code / 'company_profile_common_core.v1').glob('bp-work-*.json'))
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    record = json.loads(path.read_text())
    paper = CompanyProfileWorkpaper.model_validate(record['workpaper'])
    raw = next(r['response_payload'] for r in record['workpaper_receipts'] if r['purpose'] == 'extract_profile_workpaper')
    old = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(normalize_workpaper_draft(raw)),
        report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    new_raw = deepcopy(raw)
    for element in new_raw['elements'].values():
        element['narrative_facts'] = []
    new = bind_workpaper_draft(WorkpaperDraftResponse.model_validate(normalize_workpaper_draft(new_raw, business_role_policy=V3)),
        report=paper.report, reading_scope=paper.reading_scope, evidence=paper.evidence)
    assert any(e['facts'] for e in old.elements.model_dump().values())
    for name in raw['elements']:
        assert getattr(old.elements, name).facts == getattr(new.elements, name).facts
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_gc_ninghu_saved_failed_numeric_repairs_do_not_consume_independent_toll_narrative():
    from research.company_profile.workpaper_sections import SectionPacket
    path = next((GC / 'b-raw/600377.SH/company_profile_common_core.v1').glob('bp-work-*.json'))
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    raw = json.loads(path.read_text())
    saved = CompanyProfileWorkpaper.model_validate(raw['workpaper'])
    receipts = {r['purpose']: r['response_payload'] for r in raw['workpaper_receipts']}
    repair = deepcopy(receipts['repair_profile_workpaper'])
    target = 'review-add:OM-toll-revenue'
    old = next(f for f in repair['repaired_facts'] if f['fact_id'] == target)
    narrative = dict(fact_id=target, text='公司经营收费公路并收取通行费。', subject_scope=old['subject_scope'],
        period=old['period'], evidence_ids=old['evidence_ids'], metrics=[])
    repair['narrative_facts'] = [narrative]  # explicit controlled replacement, not an automated fallback
    repair['repaired_facts'] = [f for f in repair['repaired_facts'] if f['fact_id'] != target]
    # Exact saved first-review input, not the filtered successor.
    # GC already retained the actual input for its current-draft source review.
    checkpoint = json.loads((path.parent / 'checkpoints' / path.name).read_text())
    seed = CompanyProfileWorkpaper.model_validate(checkpoint['review_seed'])
    packet = SectionPacket(report=seed.report, reading_scope=seed.reading_scope, evidence=seed.evidence,
        transcription_version=seed.reading_scope.transcription_version)
    # Keep source-ready ordinary candidates, exactly as original source checks decide.
    valid = []
    for f in repair['repaired_facts']:
        try:
            _check_fact_source(WorkpaperFact.model_validate(f), {e.evidence_id: e for e in seed.evidence}, check_units=True)
        except ValueError:
            continue
        valid.append(f['fact_id'])
    final = {'checked_fact_ids': [*valid, target], 'checks': [dict(fact_id=fid, accepted=True,
        evidence_ids=narrative['evidence_ids'], explanation='CONTROLLED ONLY: new final, not old GC verdict') for fid in [*valid, target]]}
    provider = Provider([receipts['review_profile_workpaper'], repair, final])
    reviewed, _ = review_workpaper(seed, packet=packet, provider=provider, work_id='controlled-gc-6gd', identity=identity())
    assert any(f.fact_id == target and f.text == narrative['text'] and not f.metrics for f in reviewed.elements.revenue_model.facts)
    assert any('OM-construction-revenue' in n and '修订源检查隔离' in n for n in reviewed.standardization_notes)
    assert provider.calls[-1]['purpose'] == 'verify_profile_workpaper_repair'
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before
