"""Summarize A's source judgments, manually deduplicating economic assertions."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parent
EVIDENCE=Path('/home/python/Quote/data/QuoteBak/company-profile-6gu-live-b-evidence-20261205')
PACKS={'601633.SH':'great-wall-A-final-1','603899.SH':'603899-A-final-1',
       '920009.BJ':'920009-A-final-1','000582.SZ':'000582-A-terminal-1','600131.SH':'600131-A-terminal-1'}
# A read both complete assertions and their currently visible metrics/limits.
# These are explicit per-output judgments, not value-similarity, regex truth
# scoring, per-company collection rules or mutation of the original records.
DUPLICATES={
 '601633.SH':{
  'rm-n2':(['rm-n1','sm-f4'],'Product classes and domestic/foreign split already stated; no additional assertion.'),
  'oi-n2':(['bs-n5'],'The same vertical integration and service-system statement is fully contained there.'),
  'cc-n1':(['bs-n3','bs-n5'],'The same ONE GWM value-chain/global-region assertions are already present.'),
  'cc-n2':(['od-n2'],'The same direct-user channel and promotion expense cause is included in the fuller driver statement.'),
  'mc-f1':(['mc-n1'],'Same subsidiary acquisition, 80 percent and price; the fuller statement retains date and ownership relationships.')},
 '603899.SH':{
  'SM-005':(['SM-003','MC-001'],'Same office-direct/Kelipu annual sales amount; more-decimal versus rounded yuan/万元 representations remain raw aliases, not independent economic events.'),
  'SM-N001':(['SM-003','SM-004','SM-006'],'The overview only restates the already disclosed module/product/geographic splits and main module sizes; its actual citation repair remains process evidence.'),
  'CCM-N003':(['RM-001','PS-001'],'Channels and the same online marketing/shop-management responsibility are fully stated by those objects.')},
 '920009.BJ':{
  'N-REV-002':(['N-PROD-002'],'Dealer/direct own-brand and private-label ODM distinction is fully contained in the repaired product statement.'),
  'N-REV-003':(['F-SCALE-003'],'Same four product/revenue categories, without an additional economic assertion.')},
 '000582.SZ':{
  'rm-1':(['bs-2'],'Same four port service activities and service consideration.'),
  'sm-f3':(['rm-f2'],'Current surviving metrics repeat the same port-sector annual revenue and 100 percent share; geographic/sales-mode slices are not merged merely for equal amounts.'),
  'sm-2':(['sm-f4'],'Same company throughput and 9.10 percent growth, same year and bound p11.'),
  'sm-f5':(['sm-3'],'The two current gross-margin values are fully contained in the fuller same-table comparison statement.'),
  'sm-1':(['od-7'],'Same revenue, parent-profit and adjusted-profit growth statements, included in the fuller driver explanation.'),
  'oi-f1':(['oi-3','oi-4','oi-5'],'After existing capacity limits, all seven currently visible equipment/R&D measures are repeated by those fuller objects; withheld historical metrics are not scored.'),
  'oi-6':(['oi-f2'],'Same year-end headcount/professional counts in the corrected combined workforce statement.'),
  'oi-7':(['oi-f2'],'Same annual outsourced hours and remuneration in the corrected combined statement.'),
  'oi-f3':(['oi-8'],'Same top-five procurement total and share; the fuller object additionally retains names.'),
  'oi-1':(['bs-2','ps-1'],'Same service classes and cargo types, without an added operating assertion.'),
  'cc-1':(['cc-f1'],'Same top-five sales total, share and related-party percentage.'),
  'cc-2':(['cc-f1'],'Same five named customers already named by the current detailed sales metrics and their total.'),
  'cc-f2':(['cc-3'],'Same six line counts, all contained in the fuller line/network statement.'),
  'cc-4':(['cc-f3'],'Same domestic geographic revenue/share statement; not a merge of different statistical slices.'),
  'od-f2':(['od-7'],'Its three surviving current revenue/profit-growth measures are included there; previously limited metrics remain historical.'),
  'mc-f1':(['mc-1'],'Same 23 consolidated subsidiaries and two removed/one added.'),
  'mc-f4':(['mc-5'],'Same Greenport 60-to-100-percent stake change.'),
  'N-RM-03':(['ps-1'],'The enriched handling/storage services and cargo list are fully contained in the earlier product/service statement.')},
 '600131.SH':{
  'F-REV-003':(['sc-f3'],'Same total/main-business revenue and cost; classification/unit captions do not create another economic fact.'),
  'N-REV-001':(['rm-n1'],'The shorter recognition-policy statement is fully contained in the same original p136 policy statement.'),
  'mc-n2':(['bs-n2','od-n1'],'Same new big-data field and 2025 remapping/comparative-restatement basis, already explicit in those objects.')}}
NONASSERTIVE={'000582.SZ':{'od-f1','mc-f3'}}


def read(path):return json.loads(Path(path).read_text())


indexes={};totals=dict(current_records=0,duplicate_records=0,nonassertive_records=0,
                      unique_audited_objects=0,supported=0,incorrect=0,uncertain=0)
for code,directory in PACKS.items():
    pack=read(EVIDENCE/directory/'pack.json')
    objects={o['fact_id']:o for o in pack['automatic_objects']}
    judged={d['fact_id']:d for d in read(ROOT/'audits'/f'{code}.json')['decisions']}
    assert set(objects)==set(judged)
    duplicates=DUPLICATES.get(code,{})
    excluded=NONASSERTIVE.get(code,set())
    for key,(targets,reason) in duplicates.items():
        assert key in objects and all(t in objects for t in targets)
        assert judged[key]['source_support']=='supported_with_current_disclosed_limits'
        assert key not in {'F-REV-002','mc-6'}, 'Never remove an error/uncertainty as a duplicate'
    for key in excluded:
        assert not objects[key]['fact']['metrics'], 'A topic with live metrics is an actual assertion'
    kept=[o for key,o in objects.items() if key not in duplicates and key not in excluded]
    correct=[o for o in kept if judged[o['fact_id']]['source_support']=='supported_with_current_disclosed_limits']
    wrong=[o for o in kept if judged[o['fact_id']]['source_support']=='incorrect_ownership_path']
    uncertain=[o for o in kept if judged[o['fact_id']]['source_support']=='unclear_disclosure_state_inference']
    assert len(correct)+len(wrong)+len(uncertain)==len(kept)
    core=set(read(ROOT/'audits'/f'{code}.json')['core']['supporting_ids'])
    # Classification only controls reporting strata. Truth is A's decisions.
    risk_extra={'F-REV-002','mc-6','N-MAT-001','N-MAT-002','N-MAT-003','N-MAT-004',
                'mc-n1','mc-n2','mc-n3','mc-n4','bs-n1','bs-n2','bs-n3','bs-n4',
                'review-add:review-04','N-RM-01','N-RM-02'}
    strata={'core':[],'risk':[],'supplement':[]}
    for o in kept:
        group='core' if o['fact_id'] in core else ('risk' if o['fact']['metrics'] or o['fact_id'] in risk_extra else 'supplement')
        strata[group].append(o['fact_id'])
    row=dict(records=len(objects),duplicate_count=len(duplicates),nonassertive_count=len(excluded),
        unique_audited=len(kept),supported=len(correct),incorrect=len(wrong),uncertain=len(uncertain),
        conservative_source_confirmation=len(correct)/len(kept),
        conditional_confirmed_accuracy=len(correct)/(len(correct)+len(wrong)),
        strata=strata,scored_objects=[dict(reading_work_id=o['reading_work_id'],fact_id=o['fact_id'],
            fact_sha256=o['fact_sha256'],source_support=judged[o['fact_id']]['source_support']) for o in kept],
        duplicate_aliases=[dict(fact_id=k,retained_targets=v[0],rationale=v[1]) for k,v in duplicates.items()],
        nonassertive_excluded=[dict(fact_id=k,rationale='Topic-only title after all original metrics were already limited; no current economic assertion to score.') for k in sorted(excluded)])
    indexes[code]=row
    for target,value in (('current_records',row['records']),('duplicate_records',row['duplicate_count']),
      ('nonassertive_records',row['nonassertive_count']),('unique_audited_objects',row['unique_audited']),
      ('supported',row['supported']),('incorrect',row['incorrect']),('uncertain',row['uncertain'])):totals[target]+=value
totals['conservative_source_confirmation']=totals['supported']/totals['unique_audited_objects']
totals['conditional_confirmed_accuracy']=totals['supported']/(totals['supported']+totals['incorrect'])
totals['supplement_population_audited']=sum(len(r['strata']['supplement']) for r in indexes.values())
result=dict(schema_version='company_profile_6gu_unique_audit.v1',author='A',companies=indexes,totals=totals,
    definition='Unique current economic assertions, including their visible metrics/context. Exact semantic restatements are scored once; partial-overlap objects with an additional substantive assertion remain separate. No facts, original model scores or raw artifacts changed.',
    wrong_or_uncertain_never_removed_as_duplicates=True,all_229_current_records_read_before_deduplication=True,
    formal_accuracy_scope='Only five completed full-auto companies; two failed chains and thirteen undispatched are not silently counted correct.',
    uncertainty_policy='Uncertain is not a confirmed error and is not credited as confirmed correct; conditional accuracy is diagnostic, not the formal 99-percent metric.',
    supplemental_target=dict(per_company=20,group=400,actual_scope='stopped cohort, five completed outputs; census of their actual unique supplement population, insufficient population explicitly reported'),
    historic_results_or_old_errors_in_denominator=False)
with (ROOT/'unique-object-index.json').open('x') as stream:json.dump(result,stream,ensure_ascii=False,indent=2)
print(json.dumps(totals))
