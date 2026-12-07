"""Extract a terminal GY reading for independent audit, without scoring it."""
from pathlib import Path
import argparse
import importlib.util
import json

HERE=Path(__file__).resolve().parent
GX=HERE.parent/'workpaper-review-effect-and-stage-decision-20261206'
spec=importlib.util.spec_from_file_location('gx_readonly_inspection',GX/'inspect_result.py')
original=importlib.util.module_from_spec(spec)
spec.loader.exec_module(original)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--code',required=True);parser.add_argument('--out',type=Path,required=True)
    args=parser.parse_args()
    output=args.out.resolve()
    bak=Path('/home/python/Quote/data/QuoteBak')
    if not output.is_relative_to(bak) or not output.relative_to(bak).parts[0].startswith('company-profile-6gy-') or output.exists():
        raise ValueError('new owned GY temporary audit output required')
    runtime=json.loads((HERE/'execution/runtime.json').read_text())
    plan,ph=original.read(runtime['plans'][args.code]['path'])
    run=Path(plan['checkpoint_root'])/'executions'/plan['run_id']
    result,rh=original.read(run/'result.json')
    item,=result['items']
    if not item.get('work_id'):raise ValueError('no saved current reading')
    namespace=Path(plan['output_root'])/'company_profile_common_core.v1'
    before_path=namespace/(plan['review_plans'][0]['reading_work_id']+'.json')
    after_path=namespace/(item['work_id']+'.json')
    before,bh=original.read(before_path);after,ah=original.read(after_path)
    old,new=original.facts(before['workpaper']),original.facts(after['workpaper'])
    assert before['report']==after['report']
    changes=[{'fact_id':fid,'before':old.get(fid),'after':new.get(fid)}for fid in sorted(old.keys()|new.keys())if old.get(fid)!=new.get(fid)]
    reference,refh=original.read(runtime['reference_path'])
    ids={r['fact_id']for r in reference['challenge_targets']if r['instrument_id']==args.code}
    ids.update(r['fact_id']for r in reference['correct_controls'][args.code]['facts'])
    ids.update(r['fact_id']for r in changes)
    quality=after['workpaper'].get('quality_review')or{}
    ids.update(r['affected_fact_id']for r in quality.get('findings',[])if r.get('affected_fact_id'))
    receipts=[r for r in after.get('workpaper_receipts',[])if r.get('receipt_origin')!='retained_receipt']
    value={'instrument_id':args.code,'terminal':result['state'],'item':item,'plan_sha256':ph,'result_sha256':rh,
        'reference_sha256':refh,'original_record_path':str(before_path),'original_record_sha256':bh,
        'current_record_path':str(after_path),'current_record_sha256':ah,'quality_review':quality,
        'authored_changes':changes,'selected_objects':{fid:{'before':old.get(fid),'after':new.get(fid)}for fid in sorted(ids)},
        'source_evidence':{e['evidence_id']:e for e in after['workpaper']['evidence']},
        'new_calls':[{k:v for k,v in r.items()if k not in {'raw_content','response_payload'}}for r in receipts],
        'repair_and_final_responses':[{k:r.get(k)for k in ('purpose','response_hash','model','response_payload')}for r in receipts if r['purpose']!='review_profile_workpaper'],
        'semantic_scoring':'Not performed; human/independent source judgment still required.'}
    output.parent.mkdir(parents=True,exist_ok=True)
    with output.open('x')as stream:json.dump(value,stream,ensure_ascii=False,indent=2)
    print(json.dumps({'stock':args.code,'status':quality.get('status'),'changes':len(changes),'out':str(output)}))


if __name__=='__main__':main()
