"""Append exact A-approved research readings via original writer; zero calls.

Automatic raw records and scores are immutable. Independent use decisions can
only withhold a wrong fact/metric or preserve an explicitly limited source fact.
One company is checked at a time to avoid redundant whole-database readers.
"""
from __future__ import annotations
import argparse
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT=Path('/home/python/Quote'); sys.path.insert(0,str(ROOT))
HERE=Path(__file__).resolve().parent
MAIN=ROOT/'data/research/company_profile_research_v1_20261123'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
read=lambda p:json.loads(Path(p).read_text())
jd=lambda v:hashlib.sha256(json.dumps(v,ensure_ascii=False,sort_keys=True).encode()).hexdigest()


def main():
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3,CompanyProfileResearchWriter
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_delivery import bind_workpaper_use_review
    from research.company_profile.workpaper import WorkpaperUseReview,workpaper_elements
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--approval',type=Path,required=True)
    args=parser.parse_args(); approval=read(args.approval)
    assert approval['authorized'] and approval['independent_source_audit_complete']
    assert sha(HERE/'a-quality-result.json')==approval['quality_result_sha256']
    baseline=read(HERE/'a-protection-baseline.json')['research']
    assert len(baseline)==504 and all(sha(ROOT/path)==value for path,value in baseline.items())
    assert not (HERE/'a-publication.json').exists(),'one publication only'
    writer=CompanyProfileResearchWriter(MAIN); results=[]; expected=[]
    for target in approval['companies']:
        stock=target['instrument_id']; first_path=Path(target['first_record_path']); final_path=Path(target['automatic_record_path'])
        assert sha(first_path)==target['first_record_sha256'] and sha(final_path)==target['automatic_record_sha256']
        assert sha(target['audit_path'])==target['audit_sha256']
        first=CompanyProfileRuntimeRecordV3.model_validate_json(first_path.read_text())
        automatic=CompanyProfileRuntimeRecordV3.model_validate_json(final_path.read_text())
        assert first.report==automatic.report and first.report.instrument_id==stock
        assert first.workpaper.use_review is None and automatic.workpaper.use_review is None
        assert automatic.workpaper.quality_review is not None
        assert not any(p.name in {first_path.name,final_path.name} for p in writer.output_root.glob('*.json'))
        paper=bind_workpaper_use_review(automatic.workpaper,WorkpaperUseReview.model_validate(target['use_review']))
        # Semantic contents, source evidence, model authors and model review remain exact.
        before=automatic.workpaper.model_dump(mode='json'); after=paper.model_dump(mode='json')
        after.pop('use_review',None)
        assert before==after
        payload=automatic.model_dump(mode='json'); payload['workpaper']=paper.model_dump(mode='json')
        identity=payload['execution']['input_identity']['processing_identity']
        identity['independent_research_release']={'task':'6.GF','source_work_id':automatic.work_id,
            'source_record_sha256':sha(final_path),'A_audit_sha256':sha(target['audit_path']),
            'new_model_calls':0,'independent_limitations_only':True,'automatic_scores_unchanged':True}
        payload['work_id']='bp-work-'+jd({'source':automatic.work_id,'audit':target['audit_sha256'],'use_review':target['use_review']})[:24]
        # The existing runtime contract is strict in Python (tuples) and uses
        # JSON arrays on disk. Revalidate through its canonical JSON boundary.
        safe=CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(payload,ensure_ascii=False))
        with TemporaryDirectory(prefix='company-profile-6gf-publish-') as temporary:
            stage=CompanyProfileResearchWriter(temporary); stage.persist(first); stage.persist(safe)
            reader=CompanyProfileReadService(temporary); profile=reader.research_profile(stock)
            assert profile['latest_reading_work_id']==safe.work_id
            assert all(row['reading_work_id']==safe.work_id for row in profile['facts'] if row['fact'] is not None)
            for decision in target['use_review']['decisions']:
                if decision['disposition'] in {'source_only','withheld'}:
                    assert not any(row['fact_id']==decision['fact_id'] and row['fact'] is not None for row in profile['facts'])
            exported=reader.export((stock,),export_directory=Path(temporary)/'export')
            assert exported['profiles']==reader.query((stock,))['profiles']
            assert read(Path(exported['export_directory'])/'annual_profiles.json')['profiles']==[profile]
            assert CompanyProfileReadService(temporary).research_profile(stock)==profile
        # Append only after the isolated same-report original-owner proof passes.
        for record in (first,safe):
            path=writer.output_root/(record.work_id+'.json'); assert not path.exists(); writer.persist(record)
        expected.append(profile)
        results.append({'instrument_id':stock,'first_work_id':first.work_id,'automatic_work_id':automatic.work_id,
            'safe_work_id':safe.work_id,'safe_record_path':str(writer.output_root/(safe.work_id+'.json')),
            'safe_record_sha256':sha(writer.output_root/(safe.work_id+'.json')),'profile_sha256':jd(profile),
            'use_review_decisions':len(target['use_review']['decisions']),'visible_facts':sum(row['fact'] is not None for row in profile['facts']),
            'visible_metrics':sum(len(row['fact']['metrics']) for row in profile['facts'] if row['fact'] is not None),
            'local_query_export_fresh_equal':True})
        print(json.dumps({'published':stock,'safe_work_id':safe.work_id}),flush=True)
    assert len(results)==20 and all(sha(ROOT/path)==value for path,value in baseline.items())
    # One authority batch for the actual HTTP check; no fresh whole79 reader here.
    batch={'schema_version':'company_profile_research_batch.v1','state':'found',
        'requested_instrument_ids':[r['instrument_id'] for r in results],'delivered':20,'profiles':expected,
        'missing_instrument_ids':[],'missing':[],'coverage_assessment':'selected_scope_only',
        'full_report_completeness':'not_assessed','research_only':True,'production_authorization':'not_authorized'}
    (HERE/'a-safe-api20.json').write_text(json.dumps(batch,ensure_ascii=False,indent=2)+'\n')
    outcome={'task':'6.GF','state':'published','companies':results,'old504_files_unchanged':True,
        'old79_companies_preserved':True,'new_company_count':20,'expected_total_companies':99,
        'visible_facts':sum(r['visible_facts'] for r in results),'visible_metrics':sum(r['visible_metrics'] for r in results),
        'approved_manifest_sha256':sha(args.approval),'expected_batch_sha256':jd(batch),'model_calls':0,
        'automatic_scores_changed':False,'original_automatic_records_changed':False,'deployed_HTTP':'pending separate approved-network check'}
    (HERE/'a-publication.json').write_text(json.dumps(outcome,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in outcome.items() if k!='companies'},ensure_ascii=False))


if __name__=='__main__':main()
