"""Independent use restrictions must not erase source-bound saved supplements."""
import json

import pytest

from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import CompanyProfileStageRuntime
from research.company_profile.workpaper_delivery import bind_workpaper_use_review
from research.company_profile.workpaper_enrichment import matches_enrichment_read_parent
from research.company_profile.workpaper_llm import workpaper_processing_identity
from research.company_profile.workpaper_review import workpaper_hash
from tests.unit.test_research.test_company_profile_enrichment import bootstrap, SupplementProvider
from tests.unit.test_research.test_company_profile_workpaper import PAGES
from tests.unit.test_research.test_company_profile_workpaper_delivery import material, use_review


def test_saved_supplement_survives_added_restriction_and_keeps_original_parent_hash(tmp_path):
    writer, parent = bootstrap(tmp_path)
    reader = CompanyProfileReadService(tmp_path / 'output')
    plan = reader.plan_enrichment('600000.SH', request_id='restriction-regression', targets=[{
        'element': 'products_services', 'question': '公司提供哪些产品和服务？',
    }])['enrichment_plan']
    provider = SupplementProvider()
    runtime = CompanyProfileStageRuntime(writer=writer, provider=provider)
    item = {'work_id': 'saved-supplement', 'report': parent.report, 'pages': PAGES,
            'processing_identity': {**workpaper_processing_identity(real=False, review=True),
                                    'workpaper_enrichment': plan}}
    for stage in ('acquire', 'parse', 'semantic', 'verify', 'publish'):
        assert runtime.run_stage(stage, item)['status'] == 'success'
    child_path = writer.output_root / 'saved-supplement.json'
    child_before = child_path.read_bytes()
    before = reader.research_profile('600000.SH')
    assert len(before['readings']) == 2
    restricted = bind_workpaper_use_review(parent.workpaper, use_review(parent.workpaper, {'main': 'source_only'}))
    writer.persist(parent.model_copy(update={'workpaper': restricted}))
    calls_before = len(provider.calls)
    after = reader.research_profile('600000.SH')
    assert len(after['readings']) == 2
    main = next(e for e in after['facts'] if e['reading_work_id'] == parent.work_id and e['fact_id'] == 'main')
    assert main['state'] == 'source_only' and main['fact'] is None
    old_child = [e for e in before['facts'] if e['reading_work_id'] == 'saved-supplement']
    new_child = [e for e in after['facts'] if e['reading_work_id'] == 'saved-supplement']
    assert new_child == old_child and any(e['fact'] is not None for e in new_child)
    assert after['readings'][1]['enrichment'] == plan
    assert child_path.read_bytes() == child_before and len(provider.calls) == calls_before
    fresh = CompanyProfileReadService(tmp_path / 'output')
    assert fresh.research_profile('600000.SH') == after
    fresh.export(('600000.SH',), export_directory=tmp_path / 'export')
    exported = json.loads((tmp_path / 'export/annual_profiles.json').read_text())
    assert exported['profiles'] == [after]
    # A new paid execution still must use the exact current parent, not this
    # read-only compatibility check; the historical child remains untouched.
    from research.company_profile.workpaper_enrichment import enrichment_plan_from_record
    current_plan = enrichment_plan_from_record(parent.model_copy(update={'workpaper': restricted}),
        request_id='new-request', targets=plan['targets'])
    assert current_plan.base_workpaper_sha256 == workpaper_hash(restricted)
    assert current_plan.base_workpaper_sha256 != plan['base_workpaper_sha256']


@pytest.mark.parametrize('field', ['elements', 'evidence', 'reading_scope', 'quality_review', 'limitations'])
def test_annotation_match_does_not_ignore_authored_or_model_review_changes(field):
    paper = material()
    original = workpaper_hash(paper)
    restricted = bind_workpaper_use_review(paper, use_review(paper, {'main': 'source_only'}))
    assert matches_enrichment_read_parent(restricted, original)
    changed = restricted.model_copy(update={field: None if field != 'limitations' else ('changed',)})
    # Serialization of incomplete test values suffices to challenge hash scope;
    # real records additionally require their existing strict typed validation.
    if field == 'quality_review':
        from tests.unit.test_research.test_company_profile_workpaper_delivery import model_review
        changed = model_review(restricted)
    assert not matches_enrichment_read_parent(changed, original)


def test_previous_nonempty_annotation_is_not_guessed_from_a_later_one():
    paper = material()
    first = bind_workpaper_use_review(paper, use_review(paper, {'main': 'source_checked'}))
    later = bind_workpaper_use_review(paper, use_review(paper, {'main': 'source_only'}))
    assert not matches_enrichment_read_parent(later, workpaper_hash(first))
