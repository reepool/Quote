"""Use the original writer/read owners to assemble the authorized research handoff."""
from pathlib import Path
import asyncio,hashlib,json,logging,os,sys,types

REPO=Path('/home/python/Quote')
ROOT=Path(__file__).resolve().parent
RUN=REPO/'data/QuoteBak/company-profile-6gv-runtime-20261205'
OLD=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205'
OUT=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205'
SAFE=ROOT/'merged-output'
APP=RUN/'app'
sys.dont_write_bytecode=True
assert not SAFE.exists(),'final safe assembly is written once'
assert (REPO/'data/QuoteBak/company-profile-6gv-unused-controller-20261205/receipts/dispatched.json').exists(),'wait for final five closure'
assert all(os.environ.get(k)==str(REPO/'data/QuoteBak') for k in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'))


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(p):return json.loads(Path(p).read_text())
def save(p,v):
    p.parent.mkdir(parents=True,exist_ok=True)
    with p.open('x') as f:json.dump(v,f,ensure_ascii=False,indent=2);f.write('\n')
def guard(event,args):
    if event in {'socket.connect','socket.getaddrinfo','socket.bind','sqlite3.connect','subprocess.Popen','os.system'}:
        raise PermissionError('safe assembly forbids network, DB and subprocess')
sys.addaudithook(guard)
for name in ('research','research.company_profile','utils'):
    m=types.ModuleType(name);m.__path__=[str(APP.joinpath(*name.split('.')))];sys.modules[name]=m
sys.modules['utils'].date_utils_logger=logging.getLogger('gv-safe')
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import CompanyProfileRuntimeRecordV3,CompanyProfileResearchWriter
from research.company_profile.workpaper import workpaper_elements,workpaper_fact_hash
from research.company_profile.workpaper_delivery import bind_workpaper_use_review
from research.company_profile.annual_render import render_annual_profiles

roots=[OLD/'execution/delivery/records',
    REPO/'data/QuoteBak/company-profile-6gv-b2-20261205/plans/jinhua/output/company_profile_common_core.v1',
    REPO/'data/QuoteBak/company-profile-6gv-b2-20261205/plans/tielong/output/company_profile_common_core.v1',
    RUN/'output/company_profile_common_core.v1']
writer=CompanyProfileResearchWriter(SAFE)
original_hashes={}
collected={}
for root in roots:
    for p in root.glob('bp-work-*.json'):
        raw=p.read_text();record=CompanyProfileRuntimeRecordV3.model_validate_json(raw)
        original_hashes[str(p)]=sha(p)
        prior=collected.get(record.work_id)
        if prior is not None:
            assert prior==raw,'same work ID has different source records'
            continue
        collected[record.work_id]=raw
        writer.persist(record)
codes=read(OLD/'reference-freeze.json')['references'].keys()
reader=CompanyProfileReadService(SAFE)
before=reader.research_profile('000626.SZ')
file=SAFE/'company_profile_common_core.v1/bp-work-5ca890be9e850f0b41bc3c0d.json'
record=CompanyProfileRuntimeRecordV3.model_validate_json(file.read_text())
fact=next(f for e in workpaper_elements(record.workpaper).values() for f in e.facts if f.fact_id=='RM-N4')
assert fact.evidence_ids==('source-0003',) and '2026年2月' in fact.text
reference=OUT/'execution/independent-multi/000626.SZ.json'
use=dict(report=record.report.model_dump(mode='json'),reviewer='A independent original-source review',
    reference=str(reference),reference_sha256=sha(reference),decisions=[dict(fact_id=fact.fact_id,
        fact_sha256=workpaper_fact_hash(fact),disposition='source_only',evidence_ids=list(fact.evidence_ids),
        reason='该条唯一绑定物理11页，正文关于订单农业/起步薄弱/2026年2月种业设立位于物理12页，所绑引文覆盖不足。原报告可支持不等于本条已完成来源绑定。',
        limitation='该条仅供源参考，不据此形成已核结论；未静默补引或改写正文，原自动稿和首次评分保留。')])
guarded=bind_workpaper_use_review(record.workpaper,use)
writer.persist(record.model_copy(update={'workpaper':guarded}))
reader=CompanyProfileReadService(SAFE)
after=reader.research_profile('000626.SZ')
visible=lambda p:{(f['reading_work_id'],f['fact_id']):f['fact'] for f in p['facts'] if f.get('fact')}
b,a=visible(before),visible(after);key=(record.work_id,'RM-N4')
assert key in b and key not in a and {k:v for k,v in b.items() if k!=key}==a
assert before['readings']==after['readings'] or len(before['readings'])==len(after['readings'])
# Preserve the correctly approximate narrative; withhold only the original
# metric position that erased 约 in its exact qualifier. Never invent a value.
optical_path=SAFE/'company_profile_common_core.v1/bp-work-7500960b8fc5def0eb594e82.json'
optical=CompanyProfileRuntimeRecordV3.model_validate_json(optical_path.read_text())
optical_fact=next(f for e in workpaper_elements(optical.workpaper).values() for f in e.facts if f.fact_id=='F-OD-02')
assert optical_fact.metrics[4].qualifier=='exact' and '约64%' in optical_fact.text
optical_before=reader.research_profile('300308.SZ')
optical_reference=OUT/'execution/independent-last-manufacturing/300308.SZ.json'
optical_review=dict(report=optical.report.model_dump(mode='json'),reviewer='A independent original-source review',
    reference=str(optical_reference),reference_sha256=sha(optical_reference),decisions=[dict(
        fact_id=optical_fact.fact_id,fact_sha256=workpaper_fact_hash(optical_fact),disposition='source_checked',
        evidence_ids=list(optical_fact.evidence_ids),reason='正文明确为Lightcounting预测并保约64%，其他原指标/引文有据；仅第4号原指标的exact限定丢失原约数含义。',
        limitation='保留预测/约数/行业统计范围，不作为公司收入或确定精确占比使用。',
        metric_restrictions=[dict(metric_index=4,reason='原文为约64%，该指标标exact；局部退出精确指标展示，原文和其他指标保留，不猜改值。')])])
writer.persist(optical.model_copy(update={'workpaper':bind_workpaper_use_review(optical.workpaper,optical_review)}))
reader=CompanyProfileReadService(SAFE)
optical_after=reader.research_profile('300308.SZ')
op_key=(optical.work_id,'F-OD-02')
old_op,new_op=visible(optical_before),visible(optical_after)
assert old_op[op_key]['text']==new_op[op_key]['text']==optical_fact.text
assert len(old_op[op_key]['metrics'])==5 and len(new_op[op_key]['metrics'])==4
assert {k:v for k,v in old_op.items() if k!=op_key}=={k:v for k,v in new_op.items() if k!=op_key}
bank_path=SAFE/'company_profile_common_core.v1/bp-work-cffb032ff7cf1238e4b21c1a.json'
bank=CompanyProfileRuntimeRecordV3.model_validate_json(bank_path.read_text())
bank_facts={f.fact_id:f for e in workpaper_elements(bank.workpaper).values() for f in e.facts}
bank_before=reader.research_profile('600926.SH')
bank_reference=OUT/'execution/independent-last-financial-trade/audit/600926.SH.json'
bank_decisions=[]
for fid,reason in [('od-n06','该条将2025已上线/迭代事项与source-0049物理57页的2026经营管理措施混合，却标2025年度；不能作为全条2025实际动作使用。'),
                   ('oi-n03','该条唯一source-0046物理50页支持线上/线下/上海中心，但客服中心在物理51页；本条引用未覆盖该分句，原报告可证不等于自身已绑。')]:
    f=bank_facts[fid]
    bank_decisions.append(dict(fact_id=fid,fact_sha256=workpaper_fact_hash(f),disposition='source_only',
        evidence_ids=list(f.evidence_ids),reason=reason,
        limitation='仅本条供源参考，其他真实内容保持；不静默改期间、删分句或补引，原自动结果保留。'))
bank_use=dict(report=bank.report.model_dump(mode='json'),reviewer='A independent original-source adjudication',
    reference=str(bank_reference),reference_sha256=sha(bank_reference),decisions=bank_decisions)
writer.persist(bank.model_copy(update={'workpaper':bind_workpaper_use_review(bank.workpaper,bank_use)}))
reader=CompanyProfileReadService(SAFE)
bank_after=reader.research_profile('600926.SH')
bb,ba=visible(bank_before),visible(bank_after)
removed={(bank.work_id,'od-n06'),(bank.work_id,'oi-n03')}
assert removed<=bb.keys() and not removed&ba.keys()
assert {k:v for k,v in bb.items() if k not in removed}==ba
sgit=reader.research_profile('600131.SH')
assert not any(f.get('fact') and f['fact_id']=='F-REV-002' for f in sgit['facts'])
iron=reader.research_profile('600125.SH')
assert sum(f.get('fact') is not None and f['reading_work_id']=='bp-work-d74e4b149933b7e7f87e792e' for f in iron['facts'])==16
profiles=reader.research_profiles(list(codes))
fresh=CompanyProfileReadService(SAFE)
assert fresh.research_profiles(list(codes))==profiles
assert fresh.query(list(codes))==reader.query(list(codes))
export=reader.export(list(codes),export_directory=ROOT/'merged-export')
annual=read(ROOT/'merged-export/annual_profiles.json')
assert annual['profiles']==profiles['profiles']
text=(ROOT/'merged-export/annual_profiles.md').read_text()
assert '公司间接持股40%' not in render_annual_profiles([sgit])
delivery=OUT/'delivery';delivery.mkdir(exist_ok=True)
save(delivery/'api-batch.json',profiles)
for name in ('annual_profiles.json','annual_profiles.md'):
    source=ROOT/'merged-export'/name;target=delivery/name
    with target.open('xb') as f:f.write(source.read_bytes())
for p in (SAFE/'company_profile_common_core.v1').glob('*.json'):
    target=delivery/'records'/p.name;target.parent.mkdir(exist_ok=True)
    with target.open('xb') as f:f.write(p.read_bytes())


async def http_check():
    import httpx
    from fastapi import FastAPI
    api=types.ModuleType('api');api.__path__=[str(APP/'api')];sys.modules['api']=api
    from api import company_profile_routes as routes
    app=FastAPI();app.dependency_overrides[routes.annual_profile_reader]=lambda:reader
    app.include_router(routes.router,prefix='/api/v1')
    async def pulse():
        while True:await asyncio.sleep(.01)
    timer=asyncio.create_task(pulse())
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app),base_url='http://local') as client:
            batch=await client.post('/api/v1/research/company/annual-profiles/query',json={'instrument_ids':list(codes)})
            assert batch.status_code==200 and batch.json()==profiles
            for code in codes:
                response=await client.get('/api/v1/research/company/'+code+'/annual-profile')
                if code in profiles['missing_instrument_ids']:assert response.status_code==404
                else:assert response.status_code==200 and response.json()==reader.research_profile(code)
    finally:
        timer.cancel();await asyncio.gather(timer,return_exceptions=True)
loop=asyncio.new_event_loop()
try:loop.run_until_complete(http_check())
finally:loop.close()
assert all(sha(Path(p))==h for p,h in original_hashes.items())
save(OUT/'execution/delivery-verification.json',dict(original_records_unchanged=True,
    original_record_hashes=original_hashes,delivered=profiles['delivered'],missing=profiles['missing_instrument_ids'],
    query_export_fresh_batch_and_details_equal=True,network_model_calls=0,main_service_changes=0,
    yuan_da_local_protection=dict(work_id=record.work_id,fact_id='RM-N4',fact_sha256=workpaper_fact_hash(fact),
        before_current=len(b),after_current=len(a),other_facts_unchanged=True),
    optical_single_metric_restriction=dict(work_id=optical.work_id,fact_id='F-OD-02',metric_index=4,
        narrative_and_other_metrics_unchanged=True),
    bank_local_protections=dict(work_id=bank.work_id,fact_ids=['od-n06','oi-n03'],
        before_current=len(bb),after_current=len(ba),other_facts_unchanged=True),
    old_SGIT_protection_preserved=True,old_Tielong_independent_enrichment16_preserved=True,
    mixed_versions_and_research_layers_not_formal20=True))
print(json.dumps({'safe_profiles':profiles['delivered'],'known_bad_facts_limited':4,'single_metric_limited':1,
    'query_export_fresh_offline_HTTP':'equal','old_originals_changed':False}))
