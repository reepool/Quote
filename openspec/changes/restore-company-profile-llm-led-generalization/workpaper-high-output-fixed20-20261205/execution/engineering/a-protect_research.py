"""Use the frozen sole writer/read owner for a local safe research copy; no models."""
import asyncio
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys

REPO = Path('/home/python/Quote')
ROOT = Path(__file__).resolve().parent
RUNTIME = REPO/'data/QuoteBak/company-profile-6gu-b2-runtime-20261205'
DELIVERY = REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/execution'
SAFE = ROOT/'safe-output'
assert not SAFE.exists()
assert (RUNTIME/'receipts/stopped.json').exists() and (RUNTIME/'receipts/dispatched.json').exists()
assert all(os.environ.get(k)==str(REPO/'data/QuoteBak') for k in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'))
(ROOT/'logs').mkdir(exist_ok=True)
os.environ['QUOTE_DEV_LOG_DIR']=str(ROOT/'logs')
sys.dont_write_bytecode=True


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def guard(event,args):
    if event in {'socket.connect','socket.connect_ex','socket.getaddrinfo','socket.bind','sqlite3.connect','subprocess.Popen'}:
        raise PermissionError('local protection forbids network, process and database access')
    targets=[]
    if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)) and args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
        targets=[args[0]]
    elif event in {'os.mkdir','os.remove','os.rmdir','os.chmod','os.truncate'}: targets=[args[0]]
    elif event in {'os.rename','os.link','os.symlink'}: targets=list(args[:2])
    for value in targets:
        assert Path(os.fsdecode(value)).resolve().is_relative_to(ROOT), 'write outside local protection root'


sys.addaudithook(guard)
spec=importlib.util.spec_from_file_location('reading_helper',REPO/'data/QuoteBak/company-profile-6gu-live-b-evidence-20261205/reading_pack.py')
helper=importlib.util.module_from_spec(spec);spec.loader.exec_module(helper)
reads=helper.owner(RUNTIME)
from research.company_profile.runtime import CompanyProfileRuntimeRecordV3,CompanyProfileResearchWriter
from research.company_profile.workpaper import workpaper_elements,workpaper_fact_hash
from research.company_profile.workpaper_delivery import bind_workpaper_use_review

namespace='company_profile_common_core.v1'
(SAFE/namespace).mkdir(parents=True)
original={str(p.relative_to(RUNTIME/'output')):sha(p) for p in (RUNTIME/'output').rglob('*') if p.is_file()}
for path in (RUNTIME/'output'/namespace).glob('*.json'):
    shutil.copy2(path,SAFE/namespace/path.name)
reader=reads.CompanyProfileReadService(output_root=SAFE)
before=reader.research_profile('600131.SH')
path=SAFE/namespace/'bp-work-cd554105366cb69a041d3aa4.json'
record=CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())
facts={f.fact_id:f for e in workpaper_elements(record.workpaper).values() for f in e.facts}
fact=facts['F-REV-002']
assert '间接持股40%' in fact.text
reference=DELIVERY/'audits/600131.SH.json'
review=dict(report=record.report.model_dump(mode='json'),reviewer='A independent original-PDF review',
    reference=str(reference),reference_sha256=sha(reference),decisions=[dict(fact_id=fact.fact_id,
        fact_sha256=workpaper_fact_hash(fact),disposition='source_only',evidence_ids=list(fact.evidence_ids),
        reason='原PDF物理207页40位于直接持股栏，间接栏为空；当前断言把持股路径写反，整条仅供源参考，不作为已核结论采用。',
        limitation='联营权益持股路径及该对象数据待进一步核实；原自动稿、原响应和首次分数保留。')])
guarded=bind_workpaper_use_review(record.workpaper,review)
CompanyProfileResearchWriter(SAFE).persist(record.model_copy(update={'workpaper':guarded}))
after=reads.CompanyProfileReadService(output_root=SAFE).research_profile('600131.SH')
visible=lambda p:{(f['reading_work_id'],f['fact_id']):f['fact'] for f in p['facts'] if f.get('fact')}
b,a=visible(before),visible(after)
key=(record.work_id,fact.fact_id)
assert key in b and key not in a
assert {k:v for k,v in b.items() if k!=key}==a, 'protection changed other current facts'
assert len(before['readings'])==len(after['readings'])==3, 'protection broke enrichment lineage'
codes=read(RUNTIME/'source/cohort.json')['order']
safe_reader=reads.CompanyProfileReadService(output_root=SAFE)
profiles=safe_reader.research_profiles(codes)
with (ROOT/'safe-research-profiles.json').open('x') as stream:json.dump(profiles,stream,ensure_ascii=False,indent=2)
export=safe_reader.export(codes,export_directory=ROOT/'safe-export')
fresh=reads.CompanyProfileReadService(output_root=SAFE)
assert fresh.research_profiles(codes)==profiles
assert fresh.query(codes)==safe_reader.query(codes)
for name,digest in original.items(): assert sha(RUNTIME/'output'/name)==digest
result=dict(network_calls=0,model_calls=0,original_output_hashes_unchanged=True,
    main_dataset_writes=0,protected_fact=dict(reading_work_id=record.work_id,fact_id=fact.fact_id,
        original_fact_sha256=workpaper_fact_hash(fact),disposition='source_only'),
    research_profile=dict(before_visible=len(b),after_visible=len(a),readings=3,other_facts_unchanged=True),
    before_after_query_fresh_consistent=True,
    export={key:export[key] for key in ('action','state','requested_instrument_ids','missing_instrument_ids','delivered','written_files') if key in export},
    original_automatic_scores_unchanged=True,
    beibu_note='mc-6 is separately marked as disclosure-state uncertainty in the independent audit. Do not mutate its parent paper and invalidate its already completed enrichment chain solely to force this noncore issue to a determined answer.')
with (ROOT/'research-protection.json').open('x') as stream:json.dump(result,stream,ensure_ascii=False,indent=2)
print(json.dumps(dict(protected_fact='600131/F-REV-002',before=len(b),after=len(a),readings=3,model_calls=0)))
