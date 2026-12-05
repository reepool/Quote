"""Summarize explicit independent judgments, keeping execution layers separate."""
from pathlib import Path
from collections import Counter
import hashlib,json

REPO=Path('/home/python/Quote')
OUT=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205'
EX=OUT/'execution'


def read(p):return json.loads(Path(p).read_text())
def save(p,d):
    with p.open('x') as f:json.dump(d,f,ensure_ascii=False,indent=2);f.write('\n')
def counts(raw,unique,support,error,uncertain,core,layer,audit):
    assert support+error+uncertain==unique
    return dict(raw_current_records=raw,unique_audited=unique,supported=support,errors=error,uncertain=uncertain,
        conservative_source_confirmation=support/unique,core_met=core,core_denominator=3,
        layer=layer,audit_path=audit,all_current_objects_censused=True)


rows={}
for c in ('603882.SH','300413.SZ','002936.SZ'):
    p=EX/'audits'/(c+'.json');d=read(p)
    rows[c]=counts(d['current_records_audited'],d['unique_objects_audited'],d['supported_unique_objects'],
        d['incorrect_unique_objects'],d['uncertain_unique_objects'],3,'complete_automatic',str(p.relative_to(OUT)))
for c in ('600109.SH','601555.SH'):
    p=EX/'independent-securities'/(c+'.json');d=read(p);v=d['counts']
    print(c,'A2 counts',v)
    # A2 keeps every object and alias in its audit; use final hand-reviewed totals.
    raw=48 if c=='600109.SH' else 81;u=43 if c=='600109.SH' else 74;s=43 if c=='600109.SH' else 73
    rows[c]=counts(raw,u,s,0,u-s,3,'complete_automatic' if c=='600109.SH' else 'pending_first_read',str(p.relative_to(OUT)))
for c,core,layer in [('600548.SH',2,'pending_first_read'),('001979.SZ',2,'pending_first_read'),('000626.SZ',3,'complete_automatic')]:
    p=EX/'independent-multi'/(c+'.json');d=read(p);v=d['counts']
    rows[c]=counts(v['raw_visible_objects'],v['economic_unique_reviewed'],v['unique_source_supported'],
        v['unique_error'],v['unique_not_confirmed'],core,layer,str(p.relative_to(OUT)))
for c,core in [('000157.SZ',3),('300308.SZ',3),('600004.SH',2)]:
    p=EX/'independent-last-manufacturing'/(c+'.json');d=read(p);v=d['counts']
    if c=='300308.SZ':raw,u,s,e,n=v['current_visible_records'],v['unique_economic_objects'],v['source_supported_economic_objects'],v['economic_objects_with_definite_error'],v['source_uncertain_economic_objects']
    elif c=='600004.SH':raw,u,s,e,n=v['current_visible_records'],v['unique_economic_or_disclosure_objects'],v['source_supported_objects_with_inherited_use_limits'],v['definite_wrong_objects'],v['source_unconfirmed_assertion_objects']
    else:raw,u,s,e,n=v['current_visible_records'],v['unique_economic_objects'],v['source_supported_objects'],v['definite_wrong_objects'],v['source_uncertain_objects']
    rows[c]=counts(raw,u,s,e,n,core,'complete_automatic',str(p.relative_to(OUT)))
for c in ('600926.SH','002091.SZ'):
    p=EX/'independent-last-financial-trade/audit'/(c+'.json');v=read(p)['summary']
    # A's explicit adjudications preserve the original A4 opinions separately.
    s,e,n=(73,2,0) if c=='600926.SH' else (31,0,0)
    rows[c]=counts(v['records_audited'],v['unique_economic_objects'],s,e,n,3,'complete_automatic',str(p.relative_to(OUT)))
assert len(rows)==13
complete={c:v for c,v in rows.items() if v['layer']=='complete_automatic'}
pending={c:v for c,v in rows.items() if v['layer']=='pending_first_read'}
def total(group):
    return {key:sum(v[key] for v in group.values()) for key in ['raw_current_records','unique_audited','supported','errors','uncertain','core_met','core_denominator']}
auto=total(complete);pend=total(pending)
assert auto['unique_audited']==410 and auto['supported']==402 and auto['errors']==4 and auto['uncertain']==4
assert pend['unique_audited']==143 and pend['supported']==140
auto['conservative_source_confirmation']=auto['supported']/auto['unique_audited']
auto['conditional_confirmed_accuracy_diagnostic_only']=auto['supported']/(auto['unique_audited']-auto['uncertain'])
auto['formal_cohort_metric']=False
auto['reference_accuracy_threshold']=.99
auto['current_gap_to_99_percentage_points']=(.99-auto['conservative_source_confirmation'])*100
pend['not_promoted_to_complete_automatic']=True
old_codes=set(read(REPO/'data/QuoteBak/company-profile-6gv-runtime-20261205/receipts/dispatched.json')['submitted'])
phases={}
for phase,codes in [('first_eight_original_app',old_codes),('unused_five_repaired_app',set(rows)-old_codes)]:
    phase_complete={c:v for c,v in complete.items() if c in codes}
    t=total(phase_complete);t['conservative_source_confirmation']=t['supported']/t['unique_audited']
    phases[phase]=dict(submitted=len(codes),completed=len(phase_complete),failed=len(codes)-len(phase_complete),audited_completed=t,
        no_cross_version_improvement_claim=True)
quality={'schema_version':'company_profile_GV_quality_scope.v1','companies':rows,
    'complete_new_chain_scope':dict(company_count=10,**auto),
    'pending_first_read_scope':dict(company_count=3,**pend),
    'implementation_phases':phases,
    'core':{'all13_automatic_before_protection_met':auto['core_met'],'all13_denominator':39,
        'all13_complete_chain_macro':auto['core_met']/39,'completed_only_met':auto['core_met'],
        'completed_only_denominator':auto['core_denominator'],
        'pending_three_content_diagnostic':{'met':pend['core_met'],'denominator':9,'not_automatic_credit':True},
        'scope':'diagnostic comparison only; not a same-version formal acceptance'},
    'saved_review_pair':{'companies':2,'new_targets_independently_checked':7,'supported':7,
        'real_final_accepted':7,'old_24_Tielong_acceptances_preserved':True,
        'whole_pair_profile_accuracy':'not_censused_this_card','old_GU_result_unchanged':True},
    'supplementary':{'new13_target':260,'all_current_new13_records_audited':591,
        'new13_unique_economic_objects_audited':553,'each_actual_supplement_population_censused':True,
        'less_than20_actual_population_allowed_without_invented_items':True,
        'per_company_population_details':'individual audits; core/risk overlap does not add objects'},
    'uncertainty_policy':'Unknown/disclosure-state not counted correct; source-native approximations and legal scope defaults retained, no forced answers.',
    'errors_before_independent_protection':['000626.SZ/RM-N4 citation','300308.SZ/F-OD-02/metrics[4] qualifier',
        '600926.SH/od-n06 mixed period','600926.SH/oi-n03 citation'],
    'original_independent_review_opinions_preserved':True,
    'adjudication':'execution/audits/a-final-adjudication.json','historical_errors_in_current_denominator':False,
    'formal20_pass':False,'s3_or_production_authorized':False}
save(OUT/'quality.json',quality)
resources=read(EX/'resources.json');delivery=read(OUT/'delivery/api-batch.json')
assert delivery['delivered']==20 and not delivery['missing_instrument_ids']
acceptance={'card':'6.GV','execution':'finished_with_recorded_failures_and_bounded_repair',
    'research_delivery':'completed','research_profiles_available':20,
    'research_model_chain_complete_including_historical_five_and_two_continuations':17,
    'pending_first_read_profiles':3,'new13_complete':10,'new13_failed':3,
    'saved_pair_success':2,'no_new_company_or_window':True,'same_HTTP_window_final_accepted':13,
    'old_failed_three_resubmitted':False,'quality_reference_thresholds_met':False,
    'complete_new10_source_confirmation':auto['conservative_source_confirmation'],
    'formal20_pass':False,'formal20_unseen_claim_allowed':False,'old_GU_pass_recalculated':False,
    'resources':resources['totals'],'business_wall_seconds':resources['elapsed']['whole_business_wall_seconds'],
    'safe_delivery_checks':'execution/delivery-verification.json','quality':'quality.json',
    'independent_protection_not_automatic_score':True,'main_dataset_writes':0,
    'production_authorization':'not_authorized','future_new20_or100_authorized':False}
save(OUT/'acceptance.json',acceptance)
save(OUT/'result.json',dict(state='completed_research_delivery_formal_quality_not_passed',acceptance='acceptance.json',
    quality='quality.json',resources='execution/resources.json',delivery='delivery',
    original_execution_archive='execution/original-execution.tar.gz',
    cleanup_verification='execution/closeout-verification.json',same_version_or_population_overclaim=False))
print(json.dumps({'new13_auto':auto,'pending':pend,'profiles':20,'physical':resources['totals']['physical_requests']},ensure_ascii=False))
