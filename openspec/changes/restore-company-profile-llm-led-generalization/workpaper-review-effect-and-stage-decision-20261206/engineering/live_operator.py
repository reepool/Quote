"""One approved GX execution, through the original per-company task owner."""
from pathlib import Path
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import hashlib
import json
import logging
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

REPO = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
CARD = HERE.parent
BAK = REPO / 'data/QuoteBak'


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def save(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    temporary.replace(path)


def bootstrap(app):
    sys.path.insert(0, str(app))
    sys.path.insert(0, str(HERE))
    for name in ('research', 'research.company_profile', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(app.joinpath(*name.split('.')))]
        sys.modules[name] = module
    sys.modules['utils'].date_utils_logger = logging.getLogger('6gx.live')
    from utils.logging_manager import LoggingManager, LogConfig
    LoggingManager().configure(LogConfig(enable_console=False, enable_file=False))
    import utils.logging_manager as logs
    for name in dir(logs):
        if name.endswith('_logger'):
            setattr(sys.modules['utils'], name, getattr(logs, name))


def prepare():
    existing = CARD / 'execution/runtime.json'
    if existing.exists():
        raise ValueError('GX already has a prepared runtime; inspect, never replace')
    manifest = read(HERE / 'input-manifest.json')
    approval = read(CARD / 'approval.json')
    if approval['authorization'] != 'approved' or set(approval['instrument_ids']) != set(manifest['order']):
        raise ValueError('explicit six-company approval missing')
    root = Path(tempfile.mkdtemp(prefix='company-profile-6gx-live-'))
    app = root / 'app'
    app.mkdir()
    tracked = subprocess.check_output(['git','ls-files','-z'], cwd=REPO).decode().split('\0')
    copied = {}
    for name in tracked:
        path = Path(name)
        if not name or path.parts[0] in {'tests','scripts','openspec','docs','data','.codex'}:
            continue
        if path.suffix not in {'.py','.json','.toml','.yaml','.yml'} or not (REPO/path).is_file():
            continue
        destination = app / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO / path, destination)
        copied[name] = sha(destination)
    # Secrets stay in this private root and never enter the evidence archive.
    if not (REPO / '.env').is_file():
        raise FileNotFoundError('existing project .env is required')
    shutil.copyfile(REPO / '.env', app / '.env')
    os.chmod(app / '.env', 0o600)
    plans = {}
    for code in manifest['order']:
        row = manifest['records'][code]
        original = REPO / row['plan_path']
        plan = read(original)
        if plan['authorization_status'] != 'planned':
            raise ValueError('original planned file changed')
        run = Path(plan['checkpoint_root']) / 'executions' / plan['run_id']
        if (run / 'started.json').exists():
            raise ValueError('original company entry already used: ' + code)
        plan.update(authorization_status='authorized', approval_reference=str(CARD / 'approval.json'))
        target = root / 'plans' / (code + '.authorized.json')
        save(target, plan)
        plans[code] = {'path':str(target), 'sha256':sha(target), 'original_planned_sha256':sha(original)}
    value = {'root':str(root),'app':str(app),'order':manifest['order'],'plans':plans,
             'source_files':copied,'operator_sha256':sha(__file__),
             'helper_sha256':sha(HERE/'review_operator.py'),
             'approval_sha256':sha(CARD/'approval.json'),
             'reference_sha256':sha(CARD/'reference-contract.json'),
             'input_manifest_sha256':sha(HERE/'input-manifest.json'),
             'new_model_requests':0,'state':'prepared_requires_network_preflight'}
    save(existing, value)
    print(json.dumps({'root':str(root),'frozen_code_and_config_files':len(copied),'plans':len(plans),'new_model_requests':0}))


def verify(runtime):
    app = Path(runtime['app'])
    for name, digest in runtime['source_files'].items():
        if sha(app/name) != digest:
            raise ValueError('frozen code/config changed: ' + name)
    for row in runtime['plans'].values():
        if sha(row['path']) != row['sha256']:
            raise ValueError('authorized plan changed')
    for path, digest in ((HERE/'live_operator.py',runtime['operator_sha256']),
                         (HERE/'review_operator.py',runtime['helper_sha256']),
                         (CARD/'approval.json',runtime['approval_sha256']),
                         (CARD/'reference-contract.json',runtime['reference_sha256']),
                         (HERE/'input-manifest.json',runtime['input_manifest_sha256'])):
        if sha(path) != digest:
            raise ValueError('frozen execution input changed: ' + str(path))


def preflight(runtime):
    verify(runtime)
    bootstrap(Path(runtime['app']))
    from utils.llm.config import load_project_environment
    from utils.config_manager import UnifiedConfigManager
    from research.company_profile.task_entry import CompanyProfileTaskPlan, _validate_route_snapshot
    load_project_environment(Path(runtime['app']))
    config = UnifiedConfigManager(str(Path(runtime['app'])/'config')).get_llm_config()
    hosts, keys, profiles = set(), {}, {}
    for row in runtime['plans'].values():
        plan = CompanyProfileTaskPlan.model_validate_json(Path(row['path']).read_text())
        for spec in (plan.extract, plan.review):
            _validate_route_snapshot(config, spec)
            for profile in config.concrete_profiles_for(spec.name):
                if not profile.enabled:
                    continue
                hosts.add(urlsplit(profile.base_url).hostname)
                keys[profile.name] = bool(os.environ.get(profile.api_key_env))
                profiles[profile.name] = {'model':profile.model,'reasoning_effort':profile.reasoning_effort,
                    'attempt_timeout_seconds':profile.attempt_timeout_seconds,'max_output_tokens_cap':profile.max_output_tokens_cap}
    if not all(keys.values()):
        raise ValueError('some existing member credentials are missing')
    checks = {}
    for host in sorted(hosts):
        socket.getaddrinfo(host,443,type=socket.SOCK_STREAM)
        with socket.create_connection((host,443),timeout=20) as raw:
            with ssl.create_default_context().wrap_socket(raw,server_hostname=host) as stream:
                checks[host] = {'DNS':True,'TLS':stream.version()}
    import research.company_profile.task_entry as entry
    if not Path(entry.__file__).is_relative_to(Path(runtime['app'])):
        raise ValueError('task entry is not the frozen implementation')
    value = {'state':'passed','network_environment':'require_escalated','hosts':checks,
             'credential_present_only':keys,'actual_permitted_profiles':profiles,
             'loaded_task_entry':str(entry.__file__),'new_model_requests':0,'checked_at':time.time()}
    save(Path(runtime['root'])/'network-preflight.json',value)
    save(CARD/'execution/network-preflight.json',value)
    return config


def terminal_summary(code, plan_path, result, error=None):
    plan = read(plan_path)
    items = result.get('items',[])
    item = items[0] if len(items)==1 else {}
    quality = None
    if item.get('work_id'):
        path = Path(plan['output_root'])/'company_profile_common_core.v1'/(item['work_id']+'.json')
        if path.is_file():
            quality = read(path)['workpaper'].get('quality_review')
    success = result.get('state')=='completed' and item.get('review_status')=='completed'
    detail = (quality or {}).get('error') or error or item.get('reason')
    key = json.dumps(detail,sort_keys=True,ensure_ascii=False) if detail else None
    run = Path(plan['checkpoint_root'])/'executions'/plan['run_id']
    budget = read(run/'budget.json') if (run/'budget.json').is_file() else {}
    return {'instrument_id':code,'success':success,'state':result.get('state','failed'),
            'item':item,'failure_detail':detail,'failure_key':key,
            'physical_requests':budget.get('physical_requests',0),'conservative_tokens':budget.get('charged_tokens',0),
            'run_root':str(run),'plan_path':str(plan_path),'terminal_time':time.time()}


def run(runtime):
    config = preflight(runtime)  # Same authorized-network process as real sends.
    from review_operator import dependencies_for_one, execute_one
    root = Path(runtime['root'])
    marker = root / 'started.json'
    with marker.open('x') as stream:
        json.dump({'started_wall':time.time(),'group_seconds':18600},stream)
    start = read(marker)['started_wall']
    deadline = start + 18600
    rows, pending, active = [], list(runtime['order']), {}
    stop = None

    def one(code):
        verify(runtime)
        plan_path = Path(runtime['plans'][code]['path'])
        with (root/(code+'.entry')).open('x') as stream:
            stream.write(str(time.time()))
        try:
            deps = dependencies_for_one(code,config_dir=Path(runtime['app'])/'config')
            result = asyncio.run(execute_one(plan_path,**deps))
            save(root/'terminals'/(code+'.json'),result)
            return terminal_summary(code,plan_path,result)
        except Exception as exc:
            # Error type/message only; no credentials, headers or environment.
            detail = {'error_type':type(exc).__name__,'message':str(exc)[:600]}
            result = {'state':'failed','error_type':type(exc).__name__}
            save(root/'terminals'/(code+'.exception.json'),detail)
            return terminal_summary(code,plan_path,result,error=detail)

    def status():
        value = {'state':'running' if active else 'terminal','started_wall':start,
            'elapsed_seconds':time.time()-start,'results':rows,'in_flight':list(active.values()),
            'undispatched':pending,'stop_reason':stop,'max_in_flight':2,
            'physical_requests':sum(r['physical_requests'] for r in rows),
            'conservative_tokens':sum(r['conservative_tokens'] for r in rows)}
        save(root/'status.json',value)
        save(CARD/'execution/status.json',value)

    with ThreadPoolExecutor(max_workers=2) as executor:
        while pending or active:
            while pending and len(active)<2 and stop is None:
                if time.time()+6000>deadline:
                    stop='insufficient_original_group_time_for_another_company'
                    break
                code=pending.pop(0)
                active[executor.submit(one,code)]=code
                status()
            if not active:
                break
            done,_=wait(active,timeout=30,return_when=FIRST_COMPLETED)
            for future in done:
                code=active.pop(future)
                row=future.result()
                rows.append(row)
                print(json.dumps(row,ensure_ascii=False),flush=True)
                if not row['success']:
                    text=json.dumps(row['failure_detail'],ensure_ascii=False).lower()
                    if any(s in text for s in ('authentication','api key','unauthorized','permissiondenied','401','403')):
                        stop='authentication_or_permission_failure'
                    if len(rows)>=2 and not rows[-2]['success'] and row['failure_key'] and row['failure_key']==rows[-2]['failure_key']:
                        stop='two_consecutive_same_root_failures'
                    if row['failure_key'] is None:
                        stop='unclassified_terminal_failure_requires_source_inspection'
                if sum(r['physical_requests'] for r in rows)>72 or sum(r['conservative_tokens'] for r in rows)>6000000:
                    stop='group_resource_contract_exceeded'
            status()
    status()
    save(CARD/'execution/final-status.json',read(root/'status.json'))
    print(json.dumps({'state':'group_finished','completed_entries':len(rows),'undispatched':pending,'stop':stop}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=('prepare','preflight','run'))
    args=parser.parse_args()
    for name in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'):
        if os.environ.get(name)!=str(BAK):
            raise ValueError('source quote_dev_env.sh first')
    if args.action=='prepare':
        prepare()
    else:
        runtime=read(CARD/'execution/runtime.json')
        if args.action=='preflight':
            preflight(runtime)
            print('network/config preflight passed; zero model calls')
        else:
            run(runtime)
