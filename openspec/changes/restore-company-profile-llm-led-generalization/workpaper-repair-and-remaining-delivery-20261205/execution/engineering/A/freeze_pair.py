"""Bind the reviewed saved plans and one shared frozen application snapshot."""
from pathlib import Path
import hashlib,json,os,shutil,ast

REPO=Path('/home/python/Quote')
ROOT=REPO/'data/QuoteBak/company-profile-6gv-pair-20261205'
RUN=REPO/'data/QuoteBak/company-profile-6gv-runtime-20261205'
B2=REPO/'data/QuoteBak/company-profile-6gv-b2-20261205'
OUT=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205'
os.environ['QUOTE_DEV_LOG_DIR']=str(ROOT/'logs')


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(p):return json.loads(Path(p).read_text())
def save(p,d):
    p.parent.mkdir(parents=True,exist_ok=True)
    with p.open('x') as f:json.dump(d,f,ensure_ascii=False,indent=2);f.write('\n')


one=read(REPO/'data/QuoteBak/company-profile-6gv-b1-20261205/verification-v10.json')
for name,h in one['code_sha256'].items():assert sha(REPO/'research/company_profile'/name)==h
two=read(B2/'result.json')
for name,h in two['files_sha256'].items():
    p=REPO/name if '/' in name else REPO/'research/company_profile'/name
    assert sha(p)==h,('B2 source changed',name)
for name in ('runtime.py','task_entry.py','workpaper_review.py','workpaper_llm.py','workpaper_sections.py','reads.py','operations.py'):
    p=REPO/'research/company_profile'/name
    ast.parse(p.read_text())
    assert sha(p)==sha(RUN/'app/research/company_profile'/name)
for folder in ('plans','upstream','logs'):(ROOT/folder).mkdir(exist_ok=True)
(ROOT/'app').symlink_to(RUN/'app',target_is_directory=True)
shutil.copy2(B2/'saved_review_operator.py',ROOT/'upstream/saved_review_operator.py')
source_records={}
for name in ('jinhua','tielong'):
    planned=B2/'plans'/name/'task-plan.planned.json'
    assert sha(planned)==two['plans'][name]['sha256']
    plan=read(planned)
    assert plan['authorization_status']=='planned' and plan['section_guide_version'].endswith('core-source-pairing.v9')
    plan.update(authorization_status='authorized',approval_reference='6.GV: user explicitly authorized merged repair and remaining13 delivery on 2026-12-05; frozen A card',knowledge_cutoff='2026-11-25')
    save(ROOT/'plans'/(name+'.authorized.json'),plan)
    namespace=Path(plan['output_root'])/'company_profile_common_core.v1'
    files=list(namespace.glob('bp-work-*.json'))
    assert len(files)==2 and not list(Path(plan['checkpoint_root']).rglob('started.json'))
    source_records.update({str(p):sha(p) for p in files})
files={str(p.relative_to(ROOT)):sha(p) for folder in ('source','plans','upstream') for p in (ROOT/folder).rglob('*') if p.is_file()}
files['run_pair.py']=sha(ROOT/'run_pair.py')
save(ROOT/'seal.json',{'files':files,'source_records':source_records,
    'remaining13_seal_sha256':sha(RUN/'seal.json'),'shared_read_only_app':str(RUN/'app'),
    'user_authorized':True,'old_GU_result_or_budget_reopened':False,
    'per_company':{'seconds':6000,'tokens':1000000,'physical_requests':8,'recoveries':6,'logical_seconds':2700},
    'only_missing_repair_and_own_final':True,'old_source_guide':'v9','new13_source_guide':'v10'})
target=OUT/'execution'
for filename in ('seal.json','public-source-check.json'):
    dest=target/'pair'/filename;dest.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(ROOT/filename,dest)
for filename in ('seal.json','policy.json','contract.json'):
    dest=target/'remaining13'/filename;dest.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(RUN/filename,dest)
save(target/'a-engineering-review.json',{
    'B1_v10_tests_passed':16,'B2_saved_resume_targeted_checks_passed':34,
    'counts_reported_separately_not_summed_as_unique':True,
    'code_review':'source receipt/seed/hash/owner/coverage/action/final guards and legacy paths preserved; no remaining known blocking defect',
    'extra_direct_owners':'reads and operations only validate/forward the saved input through the same authoritative service',
    'ordinary_HTTP_13':'GET200, actual13 plans/v10/high_output/unique-ID/budgets checked, zero accepted submissions',
    'new_calls':0,'upstream_unknown_prices':'unknown','main_dataset_writes':0,
    'source_only_frozen_application_sha256':sha(RUN/'source/snapshot-files.json'),
    'pair_seal_sha256':sha(ROOT/'seal.json'),'remaining13_seal_sha256':sha(RUN/'seal.json')})
print('pair and thirteen execution inputs frozen; no models called')
