"""An explicitly published same-report successor wins without changing old roots."""
import json
from pathlib import Path

import pytest

from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
from research.company_profile.workpaper import workpaper_elements, workpaper_fact_hash
from research.company_profile.workpaper_delivery import bind_workpaper_use_review
from research.company_profile.workpaper_review import workpaper_hash

ROOT=Path(__file__).resolve().parents[3]
ART=ROOT/'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization'


@pytest.fixture
def publication(tmp_path):
    fy=ART/'workpaper-prospective20-closeout-20261128'
    fz=ART/'workpaper-automatic-delivery-check-20261129'
    if not (fz/'a-audit-side.json').is_file():
        pytest.skip('sealed real report regression material unavailable')
    prior=json.loads((fy/'execution/603605.SH/run/first-api.json').read_text())
    new=json.loads((fz/'execution/603605.SH/run/automatic-final-api.json').read_text())
    def record(root,work):
        return CompanyProfileRuntimeRecordV3.model_validate_json((root/'company_profile_common_core.v1'/f'{work}.json').read_text())
    old=record(fy/'raw20',prior['base_work_id'])
    parent=record(fz/'raw4',new['base_work_id'])
    candidate=record(fz/'raw4',new['latest_reading_work_id'])
    # All fixture facts already have independent original-source judgments.
    decisions=[dict(fact_id=f.fact_id,fact_sha256=workpaper_fact_hash(f),disposition='source_checked',
        evidence_ids=list(f.evidence_ids),reason='Existing independently audited regression material')
        for group in workpaper_elements(candidate.workpaper).values() for f in group.facts]
    paper=bind_workpaper_use_review(candidate.workpaper,dict(report=candidate.report.model_dump(mode='json'),
        reviewer='controlled regression',reference='a-audit-side.json',reference_sha256='0'*64,decisions=decisions))
    body=candidate.model_dump(mode='json');body['work_id']='a-published-successor'
    marker=dict(previous_root_work_id=old.work_id,previous_root_workpaper_sha256=workpaper_hash(old.workpaper),
        previous_reading_work_id=old.work_id,previous_reading_workpaper_sha256=workpaper_hash(old.workpaper))
    body['execution']['input_identity']['processing_identity']['independent_research_release']=marker
    body['workpaper']=paper.model_dump(mode='json')
    released=CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(body,ensure_ascii=False))
    writer=CompanyProfileResearchWriter(tmp_path/'output')
    for item in (old,parent,released):writer.persist(item)
    return tmp_path,writer,old,parent,released


def test_exact_release_selects_all_read_surfaces_and_keeps_history(publication):
    tmp,writer,old,parent,released=publication
    reader=CompanyProfileReadService(tmp/'output');stock=old.report.instrument_id
    profile=reader.research_profile(stock)
    assert profile['latest_reading_work_id']==released.work_id
    assert reader.research_profiles([stock])['profiles']==[profile]
    assert reader.research_profile_catalog()['profiles'][0]['latest_reading_work_id']==released.work_id
    assert reader.query([stock])['profiles'][0]['work_id']==released.work_id
    reader.export([stock],export_directory=tmp/'export')
    assert json.loads((tmp/'export/annual_profiles.json').read_text())['profiles']==[profile]
    assert CompanyProfileReadService(tmp/'output').research_profile(stock)==profile
    assert reader._latest_by_instrument(work_id=old.work_id)[stock].work_id==old.work_id
    assert (writer.output_root/f'{old.work_id}.json').read_text()==old.model_dump_json(indent=2)


@pytest.mark.parametrize('damage',['root','root_hash','reading','reading_hash','foreign_report','no_independent_review','legacy_marker'])
def test_invalid_or_old_marker_keeps_legacy_selection(publication,damage):
    tmp,writer,old,parent,released=publication
    body=released.model_dump(mode='json');marker=body['execution']['input_identity']['processing_identity']['independent_research_release']
    if damage=='root':marker['previous_root_work_id']='missing'
    elif damage=='root_hash':marker['previous_root_workpaper_sha256']='1'*64
    elif damage=='reading':marker['previous_reading_work_id']='missing'
    elif damage=='reading_hash':marker['previous_reading_workpaper_sha256']='1'*64
    elif damage=='foreign_report':
        body['report']['document_version']='foreign';body['workpaper']['report']['document_version']='foreign'
        # Exercise selection over typed record models; source loading rejects foreign evidence earlier.
        changed=released.model_copy(update={'report':released.report.model_copy(update={'document_version':'foreign'})})
    elif damage=='no_independent_review':body['workpaper']['use_review']=None
    else:marker.clear();marker.update(task='old release without explicit root binding')
    if damage!='foreign_report':changed=CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(body,ensure_ascii=False))
    reader=CompanyProfileReadService(tmp/'output')
    assert reader._latest_by_instrument(records=[old,parent,changed])[old.report.instrument_id].work_id==old.work_id


def test_conflicting_explicit_releases_keep_predecessor(publication):
    tmp,writer,old,parent,released=publication
    other=released.model_copy(update={'work_id':'z-conflicting-successor'})
    reader=CompanyProfileReadService(tmp/'output')
    chosen=reader._latest_by_instrument(records=[old,parent,released,other])
    assert chosen[old.report.instrument_id].work_id==old.work_id
