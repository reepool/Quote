"""One bounded GU offline closeout; no task, model, DB or network execution."""
import asyncio
from datetime import datetime
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import tarfile
import types

REPO = Path('/home/python/Quote')
ROOT = Path(__file__).resolve().parent
RUNTIME = REPO/'data/QuoteBak/company-profile-6gu-b2-runtime-20261205'
FIX = REPO/'data/QuoteBak/company-profile-6gu-fix-b-20261205'
DEST = REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205'
OUT = DEST/'execution'
sys.dont_write_bytecode = True
os.environ['QUOTE_DEV_LOG_DIR'] = str(ROOT/'logs')
assert all(os.environ.get(k) == str(REPO/'data/QuoteBak') for k in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'))


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def deny(event, args):
    if event in {'socket.connect', 'socket.connect_ex', 'socket.getaddrinfo', 'socket.bind',
                 'sqlite3.connect', 'subprocess.Popen', 'os.system'}:
        raise PermissionError('GU closeout is offline only: '+event)


sys.addaudithook(deny)
assert read(RUNTIME/'receipts/stopped.json')['upper_bound'] == 0.9
dispatch = read(RUNTIME/'receipts/dispatched.json')
codes = read(RUNTIME/'source/cohort.json')['order']
assert len(codes) == 20 and len(dispatch['submitted']) == 7 and len(dispatch['unsubmitted']) == 13
spec = importlib.util.spec_from_file_location('gu_helper', REPO/'data/QuoteBak/company-profile-6gu-live-b-evidence-20261205/reading_pack.py')
helper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helper)
reads = helper.owner(RUNTIME)
reader = reads.CompanyProfileReadService(output_root=ROOT/'safe-output')
fresh = reads.CompanyProfileReadService(output_root=ROOT/'safe-output')
profiles = reader.research_profiles(codes)
assert profiles == fresh.research_profiles(codes) == read(ROOT/'safe-research-profiles.json')
assert reader.query(codes) == fresh.query(codes)
annual = read(ROOT/'safe-export/annual_profiles.json')
assert annual['profiles'] == profiles['profiles']
assert len(profiles['profiles']) == 7 and len(profiles['missing_instrument_ids']) == 13
sgit = reader.research_profile('600131.SH')
assert len(sgit['readings']) == 3
assert not any(f.get('fact') and f['fact_id'] == 'F-REV-002' for f in sgit['facts'])
assert '间接持股40%' not in (ROOT/'safe-export/annual_profiles.md').read_text()


async def verify_http():
    import httpx
    from fastapi import FastAPI
    api = types.ModuleType('api')
    api.__path__ = [str(RUNTIME/'app/api')]
    sys.modules['api'] = api
    from api import company_profile_routes as routes
    app = FastAPI()
    app.dependency_overrides[routes.annual_profile_reader] = lambda: reader
    app.include_router(routes.router, prefix='/api/v1')
    # Same bounded test-loop pulse used in the accepted CLI/HTTP fixture.
    async def pulse():
        while True:
            await asyncio.sleep(.01)
    timer = asyncio.create_task(pulse())
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://offline.local') as client:
            batch = await asyncio.wait_for(client.post('/api/v1/research/company/annual-profiles/query', json={'instrument_ids': codes}), 60)
            assert batch.status_code == 200 and batch.json() == profiles
            for code in dispatch['submitted']:
                response = await asyncio.wait_for(client.get('/api/v1/research/company/'+code+'/annual-profile'), 60)
                assert response.status_code == 200 and response.json() == reader.research_profile(code)
            missing = await asyncio.wait_for(client.get('/api/v1/research/company/'+dispatch['unsubmitted'][0]+'/annual-profile'), 60)
            assert missing.status_code == 404
    finally:
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)
    return {'seven_details_equal_reader': True, 'batch_equals_fresh_equals_export': True,
            'undispatched_detail_404': True, 'in_process_ASGI': True, 'main_service_changed': False}


print('saved query/export/fresh verified; checking local ASGI', flush=True)
loop = asyncio.new_event_loop()
try:
    http = loop.run_until_complete(verify_http())
finally:
    loop.close()
print('local ASGI verified; packaging delivery', flush=True)
delivery = OUT/'delivery'
delivery.mkdir(exist_ok=True)
for name in ('annual_profiles.json','annual_profiles.md'):
    shutil.copy2(ROOT/'safe-export'/name, delivery/name)
shutil.copy2(ROOT/'safe-research-profiles.json', delivery/'api-batch.json')
for p in (ROOT/'safe-output/company_profile_common_core.v1').glob('*.json'):
    target = delivery/'records'/p.name
    target.parent.mkdir(exist_ok=True)
    shutil.copy2(p, target)
shutil.copy2(ROOT/'research-protection.json', OUT/'research-protection.json')
shutil.copy2(ROOT/'unique-object-index.json', OUT/'unique-object-index.json')
resources = read(REPO/'data/QuoteBak/company-profile-6gu-live-b-evidence-20261205/resources-final/pack.json')
assert resources['totals']['physical_requests'] == 48 and resources['totals']['charged_tokens'] == 2305757
for company in resources['companies']:
    if company['observation'] != 'ledger_present':
        continue
    terminal = read(RUNTIME/'receipts/http'/(company['instrument_id']+'-terminal.json'))['status']
    company['task_id'] = terminal['task_id']
    company['terminal_state'] = terminal['state']
    company['created_at'] = terminal['created_at']
    company['updated_at'] = terminal['updated_at']
    company['task_elapsed_seconds'] = (datetime.fromisoformat(terminal['updated_at'])-datetime.fromisoformat(terminal['created_at'])).total_seconds()
starts = [datetime.fromisoformat(c['created_at']).timestamp() for c in resources['companies'] if 'created_at' in c]
ends = [datetime.fromisoformat(c['updated_at']).timestamp() for c in resources['companies'] if 'updated_at' in c]
resources['timing'] = {'business_wall_seconds_from_marker_to_last_terminal': max(ends)-read(RUNTIME/'receipts/run-started.json')['wall_time'],
    'summed_company_task_seconds': sum(c.get('task_elapsed_seconds', 0) for c in resources['companies']),
    'pdf_and_reference_preparation_included': False, 'parallelism': 1,
    'post_run_independent_audit_time_measured': False}
save(OUT/'resources.json', resources)
score = read(ROOT/'unique-object-index.json')
grades = {c: ('usable' if v['conservative_source_confirmation'] >= .98 and not v['incorrect'] else 'limited')
          for c, v in score['companies'].items()}
assert sum(g == 'usable' for g in grades.values()) == 3
acceptance = {'schema_version':'company_profile_gu_acceptance.v1', 'result':'failed',
    'fixed_company_denominator':20, 'started':7, 'completed':5, 'failed':2, 'undispatched':13,
    'failed_instruments':['920015.BJ','600125.SH'], 'undispatched_instruments':dispatch['unsubmitted'],
    'stop':read(RUNTIME/'receipts/stopped.json'),
    'core':{'formal_satisfied':15,'formal_denominator':60,'formal_macro_recall':.25,
            'completed_only_satisfied':15,'completed_only_denominator':15,
            'best_possible_if_remaining_13_successful':.9,'required':.95},
    'accuracy':dict(score['totals'], required=.99, scope='only_five_completed_automatic_chains',
        conservative_source_confirmation=194/196, conditional_confirmed_accuracy=194/195,
        conditional_accuracy_is_diagnostic_only=True, full_twenty_accuracy='not_assessed',
        first_read_separate_accuracy='not_scored', uncertainty_not_counted_as_correct=True,
        aliases_and_topic_only_records='execution/unique-object-index.json'),
    'supplement':{'group_target':400,'actual_unique_population_in_five_completed_chains':75,
        'audited':75,'coverage_of_actual_population':1,'remaining_companies':'not_assessed',
        'target_is_not_mandatory_model_output_count':True},
    'company_grades_automatic':grades, 'formal_usable_automatic':3,
    'research_usable_after_independent_local_protection':4,
    'research_protection_not_automatic_remediation_score':True,
    'strata':{'manufacturing':{'total':6,'started':4,'completed':3,'failed':1,'undispatched':2,'core':9,'core_denominator':18,'accuracy':104/104},
              'service':{'total':6,'started':3,'completed':2,'failed':1,'undispatched':3,'core':6,'core_denominator':18,'accuracy':90/92},
              'financial':{'total':4,'started':0,'completed':0,'undispatched':4,'core':0,'core_denominator':12,'accuracy':'not_assessed'},
              'multi_business':{'total':4,'started':0,'completed':0,'undispatched':4,'core':0,'core_denominator':12,'accuracy':'not_assessed'}},
    'legacy_scores_in_current_denominator':False, 'original_scores_revised':False,
    'offline_fix':{'policy':'unique_existing_fact_id.v1','unique_related_tests_passed':41,
        'portable_fixture_affected_tests_passed':11,'portable_fixture_skipped':0,
        'real_calls':0,'new_semantic_quality_demonstrated':False},
    'resources':resources['totals'], 'production_authorization':'not_authorized',
    'run_remaining_13_authorized':False,'new_cohort_authorized':False,'s3_authorized':False,
    'main_dataset_writes':0, 'api_scope':'isolated saved research package, not installed on LAN service'}
acceptance['exchange_breakdown'] = {}
for suffix in ('SH','SZ','BJ'):
    scope = [c for c in codes if c.endswith('.'+suffix)]
    audited = [score['companies'][c] for c in scope if c in score['companies']]
    n = sum(c['unique_audited'] for c in audited)
    acceptance['exchange_breakdown'][suffix] = {'total':len(scope),
        'started':sum(c in dispatch['submitted'] for c in scope), 'completed':len(audited),
        'core_satisfied':3*len(audited), 'core_denominator':3*len(scope),
        'unique_objects_audited':n, 'supported':sum(c['supported'] for c in audited),
        'accuracy':sum(c['supported'] for c in audited)/n if n else 'not_assessed',
        'usable_automatic':sum(grades.get(c)=='usable' for c in scope)}
save(DEST/'acceptance.json', acceptance)
save(DEST/'execution-result.json', {'result':'failed','acceptance':'acceptance.json',
    'research_delivery':'execution/delivery','source_audits':'execution/audits',
    'real_resources':'execution/resources.json', 'offline_verification':'execution/engineering/verification.json',
    'timing':resources['timing'],'http_verification':http})

engineering = OUT/'engineering'
engineering.mkdir(exist_ok=True)
for p in FIX.iterdir():
    if p.is_file() and p.suffix in {'.md','.json','.xml','.py'}:
        shutil.copy2(p, engineering/p.name)
diagnosis = REPO/'data/QuoteBak/company-profile-6gu-live-b-diagnosis-20261205'
for name in ('diagnosis.md','diagnosis.json','reproduce.py'):
    if (diagnosis/name).is_file():shutil.copy2(diagnosis/name, engineering/('original-'+name))

# Preserve the exact new reusable native artifacts outside disposable task roots.
from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactStore
assets = read(RUNTIME/'source/assets.json')
cache_index = read(RUNTIME/'source/cache-index.json')['assets']
relocations = []
for code in ('000157.SZ','300308.SZ','600926.SH','002091.SZ'):
    row = cache_index[code]
    original = Path(row['artifact_path'])
    assert original.is_relative_to(REPO/'data/QuoteBak/company-profile-6gu-b-20261205/native-cache')
    assert sha(original) == row['artifact_sha256']
    target = BusinessProfilePdfArtifactStore().artifact_path(assets[code]['path'],
        source_content_hash=row['content_hash'],extractor_version=row['owner_version'],parameter_hash=row['parameter_hash'])
    assert target.is_relative_to(REPO/'data/filings/announcements/blobs')
    existed = target.exists()
    if existed:
        assert sha(target) == row['artifact_sha256'], 'never overwrite another existing cache'
    else:
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open('xb') as stream:stream.write(original.read_bytes())
    assert sha(target) == sha(original)
    relocations.append({'instrument_id':code,'original':str(original),'canonical':str(target),
        'sha256':sha(target),'bytes':target.stat().st_size,'already_present_identical':existed})
save(OUT/'cache-relocation.json',{'frozen_seals_not_rewritten':True,'reparsed_or_downloaded':False,'artifacts':relocations})

# Authority originals once; omit env, DBs, full PDF/cache, and derivative exports.
items = []
for folder in ('checkpoints','output/company_profile_common_core.v1','receipts/http','source'):
    items.extend(p for p in (RUNTIME/folder).rglob('*') if p.is_file() and not p.name.endswith('.lock'))
for name in ('seal.json','contract.json','policy.json','A-run-grant.json','source-manifest.json','SOURCE-MANIFEST.md','runner.py'):
    items.append(RUNTIME/name)
for p in (RUNTIME/'receipts').glob('*.json'):
    if p.name not in {'view-consistency.json','prepared.json','frozen-http-readiness.json','verified-http-readiness.json'}:
        items.append(p)
for name in ('runtime.py','task_entry.py','workpaper_llm.py','workpaper_review.py','core_evidence_selection.py','core_skeleton.py'):
    items.append(RUNTIME/'app/research/company_profile'/name)
entries = sorted(set(items))
archive = OUT/'original-execution.tar.gz'
index = []
with archive.open('xb') as raw, gzip.GzipFile(fileobj=raw,mode='wb',mtime=0) as zipped, tarfile.open(fileobj=zipped, mode='w') as tar:
    for p in entries:
        assert not p.is_symlink() and p.resolve().is_relative_to(RUNTIME)
        name = str(p.relative_to(RUNTIME))
        assert not any(x in name.split('/') for x in ('.env','db','tmp','logs','cache'))
        index.append({'path':name,'bytes':p.stat().st_size,'sha256':sha(p)})
        tar.add(p,arcname=name,recursive=False)
with tarfile.open(archive,'r:gz') as tar:
    assert len(tar.getmembers()) == len(index)
    for item in index:
        assert hashlib.sha256(tar.extractfile(item['path']).read()).hexdigest() == item['sha256']
save(OUT/'original-evidence-index.json', {'archive':archive.name,'sha256':sha(archive),
    'bytes':archive.stat().st_size,'files':index,'original_protocol_reasoning_scan':read(RUNTIME/'receipts/collection-1796454645465162568.json')['reasoning_protocol_scan'],
    'preparation_originals':'../preparation-evidence.tar.gz','pdf_and_cache_references':'source/assets.json, source/cache-index.json plus cache-relocation.json',
    'config_source_attestation':'seal.json/source/code-inputs.json; frozen code includes pre-existing dirty bytes, not a claim of clean HEAD',
    'excluded':'env/credentials/databases/cache/full PDF/redundant derived exports/log duplicates; no original task result changed'})
save(OUT/'delivery-verification.json', {'http':http,'query_export_fresh':True,
    'protected_wrong_fact_not_visible':True,'unrelated_facts_and_three_reading_lineage_preserved':True,
    'network_model_calls':0,'main_service_restarted':False,'main_dataset_writes':0})
print(json.dumps({'packaged':len(index),'archive_bytes':archive.stat().st_size,
    'profiles':7,'formal_result':'failed','wall_seconds':resources['timing']['business_wall_seconds_from_marker_to_last_terminal']},ensure_ascii=False))
