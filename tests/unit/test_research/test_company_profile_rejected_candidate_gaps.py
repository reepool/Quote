"""Rejected model candidates remain concrete gaps, never republished fact values."""
import hashlib
import json
from pathlib import Path

import pytest

from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.workpaper import WorkpaperReviewFinding, workpaper_elements
from research.company_profile.workpaper_delivery import (
    bind_workpaper_use_review, project_workpaper_delivery,
)
from tests.unit.test_research.test_company_profile_workpaper_delivery import (
    material, model_review, use_review,
)

ROOT = Path(__file__).resolve().parents[3]
RUN = ROOT/'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-complete-auto-prospective20-20261129'


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def reject(*args, **kwargs):
        raise AssertionError('saved candidate gap checks cannot call models or network')
    monkeypatch.setattr('socket.getaddrinfo', reject)
    monkeypatch.setattr('socket.create_connection', reject)
    monkeypatch.setattr('utils.llm.LlmClient', reject)


@pytest.mark.parametrize('stock,target', [
    ('002475.SZ', 'mc-001'),
    ('600377.SH', 'review-add:om-construction-revenue'),
])
def test_real_saved_rejections_are_active_API_query_export_fresh_gaps(tmp_path, stock, target):
    api_path = RUN/'execution'/stock/'run/automatic-final-api.json'
    if not api_path.is_file():
        pytest.skip('sealed real regression material unavailable')
    original = json.loads(api_path.read_text())
    api_digest = hashlib.sha256(api_path.read_bytes()).hexdigest()
    ids = {r['work_id'] for r in original['readings']}
    namespace = tmp_path/'output/company_profile_common_core.v1'
    namespace.mkdir(parents=True)
    originals = {}
    for work_id in ids:
        source = RUN/'raw20/company_profile_common_core.v1'/(work_id+'.json')
        originals[source] = hashlib.sha256(source.read_bytes()).hexdigest()
        (namespace/source.name).symlink_to(source)  # Original JSON stays read-only; no full copies.
    reader = CompanyProfileReadService(tmp_path/'output')
    annual = reader.research_profile(stock)
    assert annual['facts'] == original['facts']  # Gaps change, not visible or withheld facts.
    gap = next(g for g in annual['information_gaps'] if g.get('fact_id') == target and g.get('active', True))
    assert gap['status'] == 'unclear' and gap['review_basis'] == 'model_source_check'
    assert gap['model_finding_ids'] and gap['evidence_ids'] and gap['reasons']
    assert gap['reading_work_id'] == original['latest_reading_work_id']
    assert not {'text', 'metrics', 'original_fact', 'revised_fact'} & gap.keys()
    assert not any(f.get('fact') and f['fact_id'] == target for f in annual['facts'])
    if stock == '600377.SH':
        assert any('metric number is absent from cited source' in reason for reason in gap['reasons'])
    else:
        assert any(f['fact_id'] == target and f['state'] == 'superseded' and f['fact'] is None for f in annual['facts'])
    old_gaps = [g for g in annual['information_gaps'] if g['reading_work_id'] == original['base_work_id']]
    assert old_gaps and all(g['active'] is False for g in old_gaps)
    query = reader.query([stock])
    delivery = query['profiles'][0]['workpaper_delivery']
    assert any(g.get('fact_id') == target for g in delivery['information_gaps'])
    # Actual final-accepted repairs are visible and do not receive a rejected-fact gap.
    paper = query['profiles'][0]['workpaper']
    visible_ids = {f['fact_id'] for f in delivery['facts'] if f['fact'] is not None}
    accepted_ids = {f['revised_fact']['fact_id'] for f in paper['quality_review']['findings']
        if f['resolution'] == 'corrected_pending_trust' and f.get('revised_fact')} & visible_ids
    assert accepted_ids
    assert not accepted_ids & {g.get('fact_id') for g in delivery['information_gaps']
        if g.get('review_basis') == 'model_source_check' and 'metric_indices' not in g and g.get('field') != 'subject_scope'}
    reader.export([stock], export_directory=tmp_path/'export')
    assert json.loads((tmp_path/'export/annual_profiles.json').read_text())['profiles'] == [annual]
    exported = json.loads((tmp_path/'export/research_profiles.json').read_text())['profiles'][0]
    assert exported['delivery'] == delivery
    fresh = CompanyProfileReadService(tmp_path/'output')
    assert fresh.research_profile(stock) == annual and fresh.query([stock]) == query
    assert hashlib.sha256(api_path.read_bytes()).hexdigest() == api_digest
    assert all(hashlib.sha256(path.read_bytes()).hexdigest() == digest for path, digest in originals.items())


@pytest.mark.parametrize('resolution', ['repair_rejected', 'verification_failed', 'quarantined', 'unresolved'])
@pytest.mark.parametrize('removed', [False, True])
def test_existing_rejected_fact_has_concrete_gap_with_or_without_current_slot(resolution, removed):
    paper = model_review(material())
    fact = paper.elements.business_structure.facts[0]
    finding = WorkpaperReviewFinding(finding_id='rejected-main', element='business_structure',
        severity='material', issue_type='unsupported_claim', affected_fact_id=fact.fact_id,
        evidence_ids=fact.evidence_ids, explanation='原源核未支持该业务断言，候选不得作为正文。',
        resolution=resolution, original_fact=fact, revised_fact=fact if resolution == 'repair_rejected' else None)
    review = paper.quality_review.model_copy(update={'findings': (finding,)})
    elements = paper.elements
    if removed:
        elements = elements.model_copy(update={'business_structure':
            elements.business_structure.model_copy(update={'facts': ()})})
    paper = paper.model_copy(update={'quality_review': review, 'elements': elements})
    before = paper.model_dump_json()
    result = project_workpaper_delivery(paper)
    gap = next(g for g in result['information_gaps'] if g.get('fact_id') == fact.fact_id)
    assert gap['element'] == 'business_structure' and gap['model_finding_ids'] == ['rejected-main']
    assert gap['reasons'] == [finding.explanation]
    assert not any(f.get('fact') and f['fact_id'] == fact.fact_id for f in result['facts'])
    assert paper.model_dump_json() == before


def test_visible_independent_supported_fact_does_not_gain_false_gap():
    paper = model_review(material())
    fact = paper.elements.business_structure.facts[0]
    finding = WorkpaperReviewFinding(finding_id='old-risk', element='business_structure',
        severity='minor', issue_type='other', affected_fact_id=fact.fact_id, evidence_ids=fact.evidence_ids,
        explanation='旧模型意见不覆盖新的独立源核决定。', resolution='repair_rejected', original_fact=fact)
    paper = paper.model_copy(update={'quality_review': paper.quality_review.model_copy(update={'findings': (finding,)})})
    paper = bind_workpaper_use_review(paper, use_review(paper, {fact.fact_id: 'source_checked'}))
    result = project_workpaper_delivery(paper)
    assert next(f for f in result['facts'] if f['fact_id'] == fact.fact_id)['fact'] is not None
    assert not any(g.get('fact_id') == fact.fact_id for g in result['information_gaps'])


def test_unreviewed_legacy_shape_is_unchanged():
    paper = material()
    delivery = project_workpaper_delivery(paper)
    expected = [{'element': name, 'status': group.status, 'reasons': list(group.limitations)}
        for name, group in workpaper_elements(paper).items()
        if group.status != 'observed' or group.limitations]
    assert delivery['information_gaps'] == expected


def test_original59_preserves_facts_metrics_sources_authors_and_limits(monkeypatch):
    from research.company_profile import workpaper_delivery as module
    main = ROOT/'data/research/company_profile_research_v1_20261123'
    if not main.is_dir() or not (RUN/'b-plan.json').is_file():
        pytest.skip('protected original59 regression material unavailable')
    # Recover the exact frozen pre-fix implementation in memory, not an approximation.
    source = Path(module.__file__).read_text()
    begin = source.index('    # Rejected replacements can remove the original slot entirely.')
    end = source.index('    suggested_acquisitions = [', begin)
    old_source = source[:begin] + source[end:]
    expected_hash = json.loads((RUN/'b-plan.json').read_text())['runtime']['files_sha256'][str(Path(module.__file__).resolve())]
    assert hashlib.sha256(old_source.encode()).hexdigest() == expected_hash
    old_namespace = dict(vars(module))
    exec(compile(old_source, '<exact frozen delivery before additive gaps>', 'exec'), old_namespace)
    reader = CompanyProfileReadService(main)
    fixed20 = {row['instrument_id'] for row in json.loads((RUN/'a-sample-manifest.json').read_text())['companies']}
    stocks = sorted(set(reader._latest_by_instrument()) - fixed20)
    assert len(stocks) == 59
    with monkeypatch.context() as patched:
        patched.setattr(module, 'project_workpaper_delivery', old_namespace['project_workpaper_delivery'])
        before = {stock: reader.research_profile(stock) for stock in stocks}
    after = {stock: reader.research_profile(stock) for stock in stocks}
    for stock in stocks:
        assert {k:v for k,v in before[stock].items() if k not in {'information_gaps','suggested_acquisitions'}} == {
            k:v for k,v in after[stock].items() if k not in {'information_gaps','suggested_acquisitions'}}
        for field in ('information_gaps', 'suggested_acquisitions'):
            assert all(item in after[stock][field] for item in before[stock][field])
