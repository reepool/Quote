"""Mechanical index of four existing human-audit shapes; no semantic judgment."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import time

HERE=Path('/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-independent-core-prospective20-plan-20261130')
OUTPUT=HERE/'b-audit-index.json'
STATES={'supported','faithful_uncertainty_limited','incorrect','unassessed'}

def read(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def jd(v):return hashlib.sha256(json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def first(d,*keys,default=None):return next((d[k] for k in keys if k in d),default)
def status(row):
    result=first(row,'judgment','status','verdict')
    if result not in STATES:raise ValueError('Unmapped explicit human judgment: '+str(result))
    return result

def phase_index(a,group,label):
    rows=first(a,'source_judgments','object_audits','fact_audits')
    if rows is None:return None
    keys=[(first(r,'reading_work_id','work_id'),r['fact_id'],r['fact_sha256']) for r in rows]
    if len(set(keys))!=len(keys):raise ValueError('Repeated exact audit identity without an explicit unique mapping')
    byid={r['fact_id']:r for r in rows}
    if len(byid)!=len(rows):raise ValueError('Ambiguous fact_id across work IDs; explicit group binding needed')
    dedup=first(a,'semantic_duplicate_groups','dedup_groups','semantic_deduplication','deduplication',default=[])
    groups=dedup if isinstance(dedup,list) else dedup.get('groups',[])
    excluded={r['fact_id'] for r in rows if r.get('dedup_excluded_from_unique_counts') is True or r.get('dedup_excluded') is True}
    if isinstance(dedup,dict):
        excluded.update(x['fact_id'] for x in dedup.get('excluded_duplicate_objects',[]))
        excluded.update(dedup.get('excluded_duplicate_fact_ids',[]))
    bindings=[]
    for g in groups:
        members=g.get('members',[])
        if not all(isinstance(v,str) for v in members):raise ValueError('Unmapped human dedup member shape')
        drop=first(g,'excluded','excluded_from_unique_count',default=None)
        if drop is None and 'excluded_duplicate_fact_id' in g:drop=[g['excluded_duplicate_fact_id']]
        representatives=first(g,'representative_fact_ids','counted_fact_ids','counted_representatives','representatives',default=None)
        representative=first(g,'representative_fact_id','counted_fact_id','counted_representative','representative','counted')
        if representatives is None and representative is not None:representatives=representative if isinstance(representative,list) else [representative]
        if drop is None:
            if representatives is None:raise ValueError('Human dedup group lacks explicit excluded or representative IDs')
            drop=[f for f in members if f not in representatives]
        if isinstance(drop,str):drop=[drop]
        if not set(drop)<=set(byid):raise ValueError('Explicit excluded members absent from audited rows')
        if drop and not all(v in byid for v in (representatives or [])):raise ValueError('Counted representative absent from current audited rows')
        excluded.update(drop)
        bindings.append({'group_id':g.get('group_id'),'members':members,'excluded':drop,'representatives':representatives,'nonvisible_members_retained_not_counted':[v for v in members if v not in byid],'original_group_sha256':jd(g)})
    if not excluded<=set(byid):raise ValueError('Excluded duplicate absent from audited rows')
    objects=[];metric_states=[];unique_metric_states=[]
    for row in rows:
        rs=status(row);metrics=first(row,'metric_checks','metric_audits','metrics',default=[])
        metric_index=[]
        for m in metrics:
            ms=status(m);metric_states.append(ms)
            if row['fact_id'] not in excluded:unique_metric_states.append(ms)
            metric_index.append({'index':first(m,'index','metric_index'),'metric_sha256':m.get('metric_sha256'),'judgment':ms})
        declared=row.get('metrics_checked')
        if isinstance(declared,int) and declared!=len(metrics):raise ValueError('Object metrics_checked differs from metric audit count')
        objects.append({'reading_work_id':first(row,'reading_work_id','work_id',default=first(a,'work_id','base_work_id',default=(a.get('artifact') or {}).get('reading_work_id'))),
            'fact_id':row['fact_id'],'fact_sha256':row['fact_sha256'],'judgment':rs,
            'api_state':first(row,'visible_state','api_state','api_state_observed'),
            'dedup_excluded':row['fact_id'] in excluded,'metrics':metric_index,
            'human_review_groups':row.get('review_groups'),'human_counting_partition':row.get('counting_partition')})
    unique=[r for r in objects if not r['dedup_excluded']]
    c=Counter(r['judgment'] for r in unique);mc=Counter(metric_states)
    counts={'visible_instances':len(objects),'unique_objects':len(unique),
        'audited_unique':len(unique)-c['unassessed'],'correct_including_faithful_limited':c['supported']+c['faithful_uncertainty_limited'],
        'supported':c['supported'],'faithful_uncertainty_limited':c['faithful_uncertainty_limited'],
        'incorrect':c['incorrect'],'unassessed':c['unassessed'],'metrics':len(metric_states),
        'metrics_incorrect':mc['incorrect'],'metrics_unassessed':mc['unassessed'],
        'metric_verdicts':dict(mc),'unique_counted_object_metrics':len(unique_metric_states)}
    summary=first(a,'counts','summary',default={})
    declared_unique=first(summary,'unique_objects','unique_semantic_object_count','audited_unique_objects')
    if declared_unique is not None and declared_unique!=counts['unique_objects']:raise ValueError('Declared unique object count mismatch')
    if 'raw_objects' in summary and summary['raw_objects']!=len(objects):raise ValueError('Declared raw_objects count mismatch')
    if 'correct' in summary and summary['correct']!=counts['correct_including_faithful_limited']:raise ValueError('Declared correct count mismatch')
    for state_name in ('incorrect','unassessed'):
        if state_name in summary and summary[state_name]!=counts[state_name]:raise ValueError('Declared '+state_name+' count mismatch')
    declared_states=first(summary,'unique_object_judgments','deduplicated_verdicts',default=summary if 'supported' in summary else None)
    if declared_states is not None:
        for s in STATES:
            if s in declared_states and declared_states[s]!=c[s]:raise ValueError('Declared '+s+' unique count mismatch')
    declared_metrics=first(a,'visible_metrics','visible_metrics_checked',default=first(a.get('population',{}),'metrics',default=summary.get('visible_metric_count')))
    if declared_metrics is not None and declared_metrics!=len(metric_states):raise ValueError('Declared visible metric count mismatch')
    core=a.get('core')
    if core is None:core={first(v,'id','condition_id'):v['score'] for v in a.get('core_conditions',[])}
    if set(core)!={'C1','C2','C3'} or any(v not in (0,1) for v in core.values()):raise ValueError('Missing explicit binary C1/C2/C3')
    score=sum(core.values())
    if 'core_score' in a and a['core_score']!=score:raise ValueError('Declared core total mismatch')
    sampling=first(a,'sampling','supplementary_audit','supplementary_review','supplementary','supplemental',default={})
    pure=None;pureids=None;audited=None;basis='not_explicitly_partitioned_in_human_audit'
    if 'actual_pure_population' in sampling:
        pure=sampling['actual_pure_population'];pureids=sampling.get('fact_ids');audited=sampling.get('audited');basis='explicit_native_manufacturing_supplementary; no semantic inference from IDs or categories'
    elif 'actual_pure_supplementary_unique_population' in sampling:
        pure=sampling['actual_pure_supplementary_unique_population'];pureids=sampling.get('pure_supplementary_fact_ids');audited=sampling.get('pure_supplementary_unique_audited');basis='explicit_pure_supplementary_audit'
    elif 'actual_pure_supplementary_population' in sampling:
        pure=sampling['actual_pure_supplementary_population'];pureids=sampling.get('fact_ids');audited=sampling.get('audited_unique_supplementary');basis='explicit_pure_supplementary_review'
    elif rows and all('review_groups' in r for r in rows):
        coreids=set(sampling.get('core_fact_ids',[]));riskids=set(sampling.get('risk_fact_ids',[]))
        coreids.update(r['fact_id'] for r in rows if 'core' in r['review_groups'])
        riskids.update(r['fact_id'] for r in rows if 'risk' in r['review_groups'])
        supplemental={r['fact_id'] for r in rows if 'supplemental' in r['review_groups']} - excluded
        pureids=sorted(supplemental-coreids-riskids);pure=len(pureids)
        audited=sum(status(byid[f])!='unassessed' for f in pureids)
        basis='explicit_human_review_groups_and_explicit_core_risk_sets; preserve_reported_supplemental_overlap_separately'
    if pureids is not None and (len(pureids)!=pure or not set(pureids)<=set(byid)-excluded):raise ValueError('Explicit pure supplementary population/list mismatch')
    safety=first(a,'A_safety_recommendations','new_A_safety_recommendations','a_safety_recommendations',default=[])
    recommendations=[]
    for rec in safety:
        ids=rec.get('fact_ids',[rec['fact_id']] if rec.get('fact_id') else [])
        recommendations.append({'original_recommendation_sha256':jd(rec),'fact_identities':[
            {'fact_id':f,'fact_sha256':rec.get('fact_sha256') if rec.get('fact_id')==f and rec.get('fact_sha256') else byid[f]['fact_sha256'],
             'reading_work_id':first(rec,'reading_work_id','work_id',default=first(byid[f],'reading_work_id','work_id'))} for f in ids],
            'original_fact_sha256':rec.get('fact_sha256'),'action':first(rec,'action','recommended_action'),
            'incorrect_metric_indices':first(rec,'incorrect_metric_indices','metric_indices')})
    profile_hash=first(a,'profile_sha256','api_sha256',default=(a.get('artifact') or {}).get('sha256'))
    return {'source_phase':label,'profile_sha256':profile_hash,'counts':counts,'core':core,'core_score':score,'core_denominator':3,
        'objects':objects,'dedup_groups':bindings,'original_human_counts':{k:v for k,v in summary.items() if isinstance(v,(int,float,bool)) or isinstance(v,dict) and all(isinstance(x,(int,float,bool)) for x in v.values())},'human_summary_sha256':jd(summary),
        'A_safety_recommendations':recommendations,'original_safety_recommendations_sha256':jd(safety),
        'pure_supplementary':{'actual_population':pure,'audited':audited,'fact_ids':pureids,'basis':basis,'original_sampling':sampling},
        'mechanical_limitations':[] if pure is not None else ['Pure supplementary partition not declared; remains unknown, not derived from total objects.']}

def build():
    if not (HERE/'execution/group-result.json').is_file():return False
    plan=read(HERE/'a-execution-proposal.json');companies=[];pending=[];issues=[]
    for row in plan['sources']:
        stock=row['instrument_id'];path=HERE/('a-audit-'+stock+'.json')
        if not path.is_file():
            pending.extend([stock+':first',stock+':automatic'])
            companies.append({'instrument_id':stock,'group':row['group'],'audit_path':str(path),'audit_sha256':None,'phases':{'first':None,'automatic':None}})
            continue
        original=read(path);phases={}
        for name in ('first','automatic'):
            label=('phases.'+name) if row['group']=='manufacturing' else ({'first':'first_read','automatic':'automatic_layer'}[name] if row['group']=='services' else name)
            a=original.get('phases',{}).get(name,{}) if row['group']=='manufacturing' else original.get(label,{})
            try:phases[name]=phase_index(a,row['group'],label)
            except (KeyError,TypeError,ValueError) as exc:issues.append({'instrument_id':stock,'phase':name,'error':str(exc),'audit_path':str(path),'audit_sha256':sha(path)});continue
            if phases[name] is None:pending.append(stock+':'+name)
        top_safety={key:{'original_value_sha256':jd(value),'source_json_pointer':'/'+key,
            'recommendations':[{'original_recommendation_sha256':jd(v),**{k:v[k] for k in ('fact_id','fact_ids','fact_sha256','reading_work_id','work_id','metric_indices','incorrect_metric_indices','action','recommended_action') if k in v}} for v in value] if isinstance(value,list) else None}
            for key,value in original.items() if 'safety_recommendations' in key}
        companies.append({'instrument_id':stock,'group':row['group'],'audit_path':str(path),'audit_sha256':sha(path),'top_level_A_safety_recommendations':top_safety,'phases':phases})
    if issues:
        print(json.dumps({'state':'A_schema_or_count_confirmation_required','issues':issues},ensure_ascii=False),flush=True)
        return 'blocked'
    result={'task':'6.GF','state':'pending_human_audits' if pending else 'all20_human_audit_metadata_index_for_A_review','pending_phases':pending,'missing_phase_policy':'null is not assessed, never correct or zero-error; no formal group metrics while pending','mechanical_only':True,'new_business_judgments':0,
        'new_model_calls':0,'business_or_audit_original_writes':0,'companies':companies,'company_count':20,
        'counting_policy':'Explicit human per-object verdicts and dedup groups only. Faithful uncertainty counts as correct only when the human audit explicitly labels it; raw API state is preserved separately. No unassessed item becomes correct.',
        'pure_supplementary_unknown_companies':[c['instrument_id']+':'+p for c in companies for p in ('first','automatic') if c['phases'][p] is not None and c['phases'][p]['pure_supplementary']['actual_population'] is None],
        'automatic_score_promoted':False,'A_final_review_required':True}
    if OUTPUT.exists():raise RuntimeError('Do not overwrite existing authoritative audit index')
    with OUTPUT.open('x',encoding='utf-8') as stream:stream.write(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'state':result['state'],'path':str(OUTPUT),'sha256':sha(OUTPUT),'company_count':20,'pending_phases':pending,'pure_supplementary_unknown_companies':result['pure_supplementary_unknown_companies']},ensure_ascii=False),flush=True)
    return True

if __name__=='__main__':
    result=build()
    if not result:
        print(json.dumps({'state':'pending_terminal_or_all20_human_audits','output_written':False}),flush=True)
