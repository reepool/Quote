"""One fixed, explicitly approved GY group through the original task owner."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import argparse
import asyncio
import hashlib
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import types
from urllib.parse import urlsplit

REPO=Path('/home/python/Quote')
HERE=Path(__file__).resolve().parent
CARD=HERE.parent
BAK=REPO/'data/QuoteBak'
COMPLETE={'completed','completed_with_open_findings'}


def read(path):return json.loads(Path(path).read_text())
def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def save(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    temporary=path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')
    temporary.replace(path)


def bootstrap(app):
    sys.path.insert(0,str(app));sys.path.insert(0,str(HERE))
    for name in ('research','research.company_profile','research.providers','utils'):
        module=types.ModuleType(name)
        module.__path__=[str(app.joinpath(*name.split('.')))]
        sys.modules[name]=module
    from utils import logging_manager
    logging_manager.LoggingManager().configure(logging_manager.LogConfig(enable_console=False,enable_file=False))
    for name in dir(logging_manager):
        if name.endswith('_logger') or name in ('logger','LogContext','log_execution','log_performance'):
            setattr(sys.modules['utils'],name,getattr(logging_manager,name))


def prepare():
    authority=CARD/'execution/runtime.json'
    if authority.exists():raise ValueError('GY already has a runtime; never replace it')
    manifest=read(HERE/'input-manifest.json');approval=read(CARD/'approval.json')
    assert approval['authorization']=='approved' and approval['order']==manifest['order']
    root=Path(tempfile.mkdtemp(prefix='company-profile-6gy-live-'));app=root/'app';app.mkdir()
    sources={}
    names=subprocess.check_output(['git','ls-files','-z'],cwd=REPO).decode().split('\0')
    for name in names:
        path=Path(name)
        if not name or path.parts[0] in {'tests','scripts','openspec','docs','data','.codex'}:continue
        if path.suffix not in {'.py','.json','.toml','.yaml','.yml'} or not (REPO/path).is_file():continue
        target=app/path;target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(REPO/path,target);sources[name]=sha(target)
    shutil.copyfile(REPO/'.env',app/'.env');os.chmod(app/'.env',0o600)
    plans={}
    for code in manifest['order']:
        row=manifest['records'][code];original=REPO/row['plan_path'];plan=read(original)
        assert plan['authorization_status']=='planned' and not plan['approval_reference']
        assert plan['budget']['tokens']==approval['per_company_tokens'][code]
        assert plan['budget']['physical_requests']==approval['per_company_physical'][code]
        assert plan['budget']['seconds']==12000 and plan['budget']['logical_seconds']==2700
        assert plan['budget']['recoveries']==6 and plan['budget']['max_per_logical_request']==1
        assert plan['workpaper_review_policy'].endswith('v19.focused-source-review') and plan['focused_review_shard_size']==10
        run=Path(plan['checkpoint_root'])/'executions'/plan['run_id']
        if (run/'started.json').exists():raise ValueError('company entry already used:'+code)
        seed=Path(plan['output_root'])/'company_profile_common_core.v1'/(row['original_work_id']+'.json')
        assert sha(seed)==row['seed_sha256']
        plan.update(authorization_status='authorized',approval_reference=str(CARD/'approval.json'))
        target=root/'plans'/(code+'.authorized.json');save(target,plan)
        plans[code]={'path':str(target),'sha256':sha(target),'original_planned_sha256':sha(original)}
    reference=CARD.parent/'workpaper-review-effect-and-stage-decision-20261206/reference-contract.json'
    value={'root':str(root),'app':str(app),'order':manifest['order'],'plans':plans,'source_files':sources,
        'operator_sha256':sha(__file__),'helper_sha256':sha(HERE/'prepare_operator.py'),
        'approval_sha256':sha(CARD/'approval.json'),'input_manifest_sha256':sha(HERE/'input-manifest.json'),
        'reference_path':str(reference),'reference_sha256':sha(reference),
        'state':'privately_frozen_requires_network_preflight','new_model_requests':0}
    save(authority,value)
    print(json.dumps({'root':str(root),'code_config_files':len(sources),'plans':len(plans),'model_requests':0}))


def verify(runtime):
    for name,digest in runtime['source_files'].items():
        if sha(Path(runtime['app'])/name)!=digest:raise ValueError('frozen source drift:'+name)
    for row in runtime['plans'].values():
        if sha(row['path'])!=row['sha256']:raise ValueError('authorized plan drift')
    for path,digest in ((HERE/'live_operator.py',runtime['operator_sha256']),
        (HERE/'prepare_operator.py',runtime['helper_sha256']),(CARD/'approval.json',runtime['approval_sha256']),
        (HERE/'input-manifest.json',runtime['input_manifest_sha256']),
        (Path(runtime['reference_path']),runtime['reference_sha256'])):
        if sha(path)!=digest:raise ValueError('execution binding drift:'+str(path))


def preflight(runtime):
    verify(runtime);bootstrap(Path(runtime['app']))
    from utils.llm.config import load_project_environment
    from utils.config_manager import UnifiedConfigManager
    from research.company_profile.task_entry import CompanyProfileTaskPlan, _validate_route_snapshot
    load_project_environment(Path(runtime['app']))
    config=UnifiedConfigManager(str(Path(runtime['app'])/'config')).get_llm_config()
    hosts=set();members={}
    for row in runtime['plans'].values():
        plan=CompanyProfileTaskPlan.model_validate_json(Path(row['path']).read_text())
        for spec in (plan.extract,plan.review):
            _validate_route_snapshot(config,spec)
            for profile in config.concrete_profiles_for(spec.name):
                if not profile.enabled:continue
                assert bool(os.environ.get(profile.api_key_env)),'missing permitted member credential'
                assert profile.reasoning_effort in {'high','xhigh'} and not profile.disable_thinking
                assert profile.max_output_tokens_cap>0
                hosts.add(urlsplit(profile.base_url).hostname)
                members[profile.name]={'model':profile.model,'reasoning_effort':profile.reasoning_effort,
                    'credential_present':True,'attempt_seconds':profile.attempt_timeout_seconds,
                    'min_output_tokens':profile.min_output_tokens,'max_output_tokens_cap':profile.max_output_tokens_cap}
    network={}
    for host in sorted(hosts):
        socket.getaddrinfo(host,443,type=socket.SOCK_STREAM)
        with socket.create_connection((host,443),timeout=20) as raw:
            with ssl.create_default_context().wrap_socket(raw,server_hostname=host) as stream:
                network[host]={'DNS':True,'TLS':stream.version()}
    import research.company_profile.task_entry as task_entry
    assert Path(task_entry.__file__).is_relative_to(Path(runtime['app']))
    proof={'state':'passed','network_environment':'require_escalated','hosts':network,'permitted_members':members,
        'loaded_task_entry':str(task_entry.__file__),'new_model_requests':0,'checked_wall':time.time()}
    save(Path(runtime['root'])/'network-preflight.json',proof)
    save(CARD/'execution/network-preflight.json',proof)
    return config


def terminal_summary(code,path,result,error=None):
    plan=read(path);items=result.get('items',[]);item=items[0] if len(items)==1 else {}
    quality={}
    if item.get('work_id'):
        file=Path(plan['output_root'])/'company_profile_common_core.v1'/(item['work_id']+'.json')
        if file.is_file():quality=read(file)['workpaper'].get('quality_review') or {}
    detail=quality.get('error') or error or item.get('reason')
    kind=None
    if detail:
        kind=json.dumps(detail,sort_keys=True,ensure_ascii=False)
    elif item.get('review_status') in {'incomplete','failed'}:
        kind='review_contract_'+item['review_status']
    run=Path(plan['checkpoint_root'])/'executions'/plan['run_id']
    ledger=read(run/'budget.json') if (run/'budget.json').exists() else {}
    return {'instrument_id':code,'state':result.get('state','failed'),'item':item,
        'success':result.get('state')=='completed' and item.get('review_status') in COMPLETE,
        'failure_detail':detail,'failure_key':kind,'plan_path':str(path),'run_root':str(run),
        'physical_requests':ledger.get('physical_requests',0),'conservative_tokens':ledger.get('charged_tokens',0),
        'terminal_wall':time.time()}


def run(runtime):
    preflight(runtime)  # Same authorized-network process that sends the actual requests.
    from prepare_operator import dependencies_for_one,execute_one
    root=Path(runtime['root']);start=time.time();deadline=start+36600
    with (root/'started.json').open('x') as stream:json.dump({'started_wall':start,'seconds':36600},stream)
    active={};pending=list(runtime['order']);rows=[];stop=None

    def one(code):
        verify(runtime);path=Path(runtime['plans'][code]['path'])
        with (root/(code+'.entry')).open('x') as stream:stream.write(str(time.time()))
        try:
            deps=dependencies_for_one(code,config_dir=Path(runtime['app'])/'config')
            if time.time()+12000>deadline:
                result={'state':'deferred','reason':'insufficient_original_group_time_after_local_preparation'}
            else:
                result=asyncio.run(execute_one(path,**deps))
            save(root/'terminals'/(code+'.json'),result)
            return terminal_summary(code,path,result)
        except Exception as exc:
            error={'error_type':type(exc).__name__,'message':str(exc)[:600]}
            save(root/'terminals'/(code+'.exception.json'),error)
            return terminal_summary(code,path,{'state':'failed','error_type':type(exc).__name__},error=error)

    def status():
        value={'state':'running' if active else 'terminal','started_wall':start,'elapsed_seconds':time.time()-start,
            'results':rows,'in_flight':list(active.values()),'undispatched':pending,'stop_reason':stop,
            'physical_requests':sum(r['physical_requests'] for r in rows),
            'conservative_tokens':sum(r['conservative_tokens'] for r in rows),'max_in_flight':2}
        save(root/'status.json',value);save(CARD/'execution/status.json',value)

    with ThreadPoolExecutor(max_workers=2) as executor:
        while pending or active:
            while pending and len(active)<2 and stop is None:
                if time.time()+12000>deadline:
                    stop='insufficient_original_group_time_for_another_company';break
                code=pending.pop(0);active[executor.submit(one,code)]=code;status()
            if not active:break
            done,_=wait(active,timeout=30,return_when=FIRST_COMPLETED)
            for future in done:
                active.pop(future);row=future.result();rows.append(row)
                print(json.dumps(row,ensure_ascii=False),flush=True)
                if not row['success']:
                    message=json.dumps(row['failure_detail'],ensure_ascii=False).lower()
                    if any(x in message for x in ('authentication','api key','unauthorized','401','403')):
                        stop='authentication_or_permission_failure'
                    if len(rows)>=2 and not rows[-2]['success'] and row['failure_key'] and row['failure_key']==rows[-2]['failure_key']:
                        stop='two_consecutive_same_core_technical_failures'
                    if row['failure_key'] is None:stop='unclassified_failure_requires_independent_inspection'
                if sum(r['physical_requests'] for r in rows)>81 or sum(r['conservative_tokens'] for r in rows)>18500000:
                    stop='group_resource_contract_exceeded'
            status()
    status();save(CARD/'execution/final-status.json',read(root/'status.json'))
    print(json.dumps({'state':'group_finished','entries':len(rows),'undispatched':pending,'stop':stop}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('action',choices=('prepare','preflight','run'))
    args=parser.parse_args()
    for name in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'):
        if os.environ.get(name)!=str(BAK):raise ValueError('source quote_dev_env.sh first')
    if args.action=='prepare':prepare()
    else:
        runtime=read(CARD/'execution/runtime.json')
        if args.action=='preflight':
            preflight(runtime);print('network/config preflight passed; zero model requests')
        else:run(runtime)
