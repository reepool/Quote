"""Reuse exact public GU sources and A references for the authorized 13; no models."""
from collections import Counter
from pathlib import Path
import hashlib
import json
import shutil
import tarfile

REPO=Path('/home/python/Quote')
ROOT=Path(__file__).resolve().parent
OLD=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205'
RUN=REPO/'data/QuoteBak/company-profile-6gv-runtime-20261205'
OUT=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205'
COHORT='repair-and-remaining13-20261205'
CODES=('603882.SH','300413.SZ','002936.SZ','600109.SH','601555.SH','600548.SH','001979.SZ','000626.SZ','000157.SZ','300308.SZ','600004.SH','600926.SH','002091.SZ')


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(p):return json.loads(Path(p).read_text())
def save(p,value):
    p.parent.mkdir(parents=True,exist_ok=True)
    with p.open('x') as s:json.dump(value,s,ensure_ascii=False,indent=2);s.write('\n')


assert read(OLD/'acceptance.json')['undispatched_instruments']==list(CODES)
index=read(OLD/'execution/original-evidence-index.json')
archive=OLD/'execution'/index['archive']
assert sha(archive)==index['sha256']
with tarfile.open(archive,'r:gz') as tar:
    original={name:json.load(tar.extractfile('source/'+name+'.json')) for name in ('assets','cohort','cache-index')}
    original_dispatch=json.load(tar.extractfile('receipts/dispatched.json'))
assert original_dispatch['unsubmitted']==list(CODES)
assets={c:original['assets'][c] for c in CODES}
cache={c:original['cache-index']['assets'][c] for c in CODES}
relocation={r['instrument_id']:r for r in read(OLD/'execution/cache-relocation.json')['artifacts']}
refs=read(OLD/'reference-freeze.json')['references']
reference_freeze={}
for c in CODES:
    a,e,ref=assets[c],cache[c],refs[c]
    assert sha(a['path'])==a['content_hash']==e['content_hash']==ref['document_version']
    if c in relocation:
        moved=relocation[c]
        assert moved['original']==e['artifact_path'] and moved['sha256']==e['artifact_sha256']
        e['artifact_path']=moved['canonical']
    assert sha(e['artifact_path'])==e['artifact_sha256']
    assert sha(REPO/ref['reference_path'])==ref['reference_sha256']
    reference_freeze[c]=dict(ref,reused_same_source_reference=True,core_count=3)
rows=[x for x in original['cohort']['companies'] if x['instrument_id'] in CODES]
by_code={r['instrument_id']:r for r in rows}
rows=[by_code[c] for c in CODES]
groups=dict(Counter(r['group'] for r in rows))
assert sorted(groups.values())==[2,3,4,4]
cohort=dict(order=list(CODES),knowledge_cutoff=original['cohort']['knowledge_cutoff'],
    strata_counts=groups,reused_unsubmitted=list(CODES),new_replacements=[],companies=rows)
RUN.mkdir()
source=RUN/'source-inputs'
for name,value in [('assets',assets),('cohort',cohort),('cache-index',{'assets':cache})]:save(source/(name+'.json'),value)
manifest=dict(schema_version='company_profile_6gu_source_manifest.v1',cohort_id=COHORT,
    **{name:dict(path=str(source/(file+'.json')),sha256=sha(source/(file+'.json')))
       for name,file in [('assets','assets'),('cohort','cohort'),('cache_index','cache-index')]})
save(source/'manifest.json',manifest)
save(OUT/'reference-freeze.json',dict(cohort_id=COHORT,company_count=13,core_conditions=39,
    all_reused_from_same_official_sources=True,not_sent_to_business_models=True,references=reference_freeze))
save(OUT/'authorization.json',dict(card='company-profile-repair-and-remaining-delivery-card.md',
    user_authorization='同意你的建议，授权执行。',authorized=True,
    scope=dict(saved_review_continuation=['920015.BJ','600125.SH'],fresh_complete_runs=list(CODES),
               offline_only_ownership_table_diagnosis='600131.SH',existing_safe_profiles_no_new_calls=5),
    cohort_is_development_successor_not_formal_20=True,old_GU_result_unchanged=True,
    group_limits=dict(tokens=67000000,physical_requests=432,recoveries=168,
                      business_seconds=104400,priced_cost_cny='280',unknown_prices='unknown'),
    production_authorization='not_authorized',main_dataset_writes_allowed=False))
save(ROOT/'source-check.json',dict(official_pdf_hashes_checked=13,native_cache_hashes_checked=13,
    independent_references_checked=13,core_conditions=39,source_only_runtime=True,
    no_old_model_answers_or_A_reference_bodies_in_runtime=True,new_model_calls=0,
    previous_GU_roots_already_clean=True,unknown_parallel_roots_untouched=True,
    archive_sha256=index['sha256']))
shutil.copy2(OLD/'runtime/runner.py',RUN/'runner.py')
save(RUN/'contract.json',dict(task='6.GV authorized remaining13 development delivery',cohort_id=COHORT,
    scope=dict(companies=13,reused_unsubmitted=13,new_replacements=0,strata_counts_sorted=[2,3,4,4]),
    per_company=dict(seconds=18000,tokens=5000000,physical_requests=32,recoveries=12,
        max_per_logical_request=3,logical_seconds=2700,priced_cost_cny='20'),
    group=dict(dispatch_seconds=86400,tail_seconds=18000,total_seconds=104400,
        tokens=65000000,physical_requests=416,recoveries=156,priced_cost_cny='260'),
    new_card_total=dict(tokens=67000000,physical_requests=432,recoveries=168,priced_cost_cny='280'),
    old_GU_failure_unchanged=True,not_formal_twenty_acceptance=True,
    sending_requires_final_freeze_and_same_process_network_preflight=True,
    references_not_sent=True,shared_config_or_main_service_changes=False))
print(json.dumps(dict(public_sources_ready=13,references_reused=13,groups=groups,model_calls=0),ensure_ascii=False))
