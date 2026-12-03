"""One public report through the original configured owner, no saved answers."""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import sys
import time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent
REPO = Path('/home/python/Quote')
SNAPSHOT = ROOT / 'snapshot'
CHANGE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization'
GO = CHANGE / 'workpaper-core-reading-and-review-20261203/b-evidence/operator'
STOCK = '000750.SZ'
MAIN = REPO / 'data/research/company_profile_research_v1_20261123'
MAIN_SHA = 'b1ccbbb42859ced6b3e216427249c1fea41eeece396e1f97acd17caa059d7542'


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def save(path, data):
    path = Path(path)
    assert path.resolve().is_relative_to(ROOT)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str) + '\n')


def main_protection():
    pairs = sorted((str(p.relative_to(MAIN)), sha(p)) for p in MAIN.rglob('*') if p.is_file())
    digest = hashlib.sha256(json.dumps(pairs, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
    assert len(pairs) == 555 and digest == MAIN_SHA, 'main data changed'
    return {'files': len(pairs), 'path_content_sha256': digest}


def capture():
    assert not SNAPSHOT.exists(), 'never replace a captured snapshot'
    for name in ('research', 'utils', 'api', 'database', 'data_sources', 'scheduler'):
        for path in (REPO / name).rglob('*.py'):
            if '__pycache__' in path.parts:
                continue
            target = SNAPSHOT / path.relative_to(REPO)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
            assert sha(path) == sha(target)
    for name in ('data_manager.py', 'proxy_patch_bootstrap.py', 'instrument_master_delisting.py',
                 'instrument_master_governance.py', '.env'):
        shutil.copyfile(REPO / name, SNAPSHOT / name)
    shutil.copytree(REPO / 'config', SNAPSHOT / 'config')
    shutil.copyfile(GO / 'asset_port.py', ROOT / 'asset_port.py')
    row = next(r for r in read(GO / 'b-sources.json') if r['instrument_id'] == STOCK)
    assert sha(row['pdf']) == row['document_version'] and sha(row['cache_path']) == row['cache_sha256']
    save(ROOT / 'source.json', row)
    asset = read(GO / 'b-assets.json')[STOCK]
    asset['archive_path'] = row['pdf']
    save(ROOT / 'b-assets.json', {STOCK: asset})
    files = {str(p.relative_to(ROOT)): sha(p) for p in SNAPSHOT.rglob('*') if p.is_file()}
    files.update({n: sha(ROOT / n) for n in ('gp_observe.py', 'source.json', 'b-assets.json', 'asset_port.py')})
    save(ROOT / 'seal.json', {'task': '6.GP', 'files': files, 'main': main_protection()})


def bootstrap():
    for name, digest in read(ROOT / 'seal.json')['files'].items():
        assert sha(ROOT / name) == digest, 'frozen input changed: ' + name
    sys.path.insert(0, str(SNAPSHOT))
    os.chdir(SNAPSHOT)
    from dotenv import dotenv_values
    for key, value in dotenv_values(SNAPSHOT / '.env').items():
        if value is not None:
            os.environ[key] = value
    os.environ['QUOTE_DEV_LOG_DIR'] = str(ROOT / 'logs')
    for key in ('XDG_CACHE_HOME', 'MPLCONFIGDIR', 'NUMBA_CACHE_DIR'):
        os.environ[key] = str(ROOT / 'cache' / key.lower())
    import tempfile
    (ROOT / 'tmp').mkdir(exist_ok=True)
    tempfile.tempdir = str(ROOT / 'tmp')


def private_writes(event, args):
    def owned(path):
        if isinstance(path, (str, bytes, os.PathLike)) and os.fsdecode(path) != '/dev/null':
            assert Path(os.fsdecode(path)).resolve().is_relative_to(ROOT), 'write outside private observation'
    if event in {'socket.connect', 'socket.getaddrinfo', 'socket.bind'}:
        assert command != 'prepare', 'offline preparation cannot use network'
    if event == 'open' and isinstance(args[2], int) and args[2] & (
        os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
    ):
        owned(args[0])
    if event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.truncate'}:
        owned(args[0])
    if event in {'os.rename', 'os.link', 'os.symlink'}:
        owned(args[0])
        owned(args[1])
    if event == 'import':
        assert str(args[0]).split('.')[0] != 'tests', 'real runtime cannot import tests'


def dependencies():
    from research.storage import ResearchStorageManager
    from utils.config_manager import UnifiedConfigManager
    spec = importlib.util.spec_from_file_location('gp_asset_port', ROOT / 'asset_port.py')
    module = importlib.util.module_from_spec(spec)
    module.ROOT, module.read, module.sha = ROOT, read, sha
    spec.loader.exec_module(module)
    manager = UnifiedConfigManager(str(SNAPSHOT / 'config'))
    research = manager.get_research_config()
    for field in ('db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path', 'quotes_db_path'):
        setattr(research.storage, field, str(ROOT / 'storage/research.sqlite3'))
    research.storage.attach_quotes_db = False
    research.storage.filings_archive_root = str(ROOT / 'filings')
    storage = ResearchStorageManager(research)
    storage.initialize()
    return {'storage': storage, 'shared_asset_access': module.FrozenAssets()}, manager.get_llm_config()


async def prepare():
    from research.company_profile.task_entry import CompanyProfileTaskPlan, execute_configured_task, logical_route_snapshot
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    dep, llm = dependencies()
    asset = dep['shared_asset_access'].get_effective_asset(STOCK)
    register_business_profile_shared_annual_report_asset(storage=dep['storage'], asset=asset)
    plan = CompanyProfileTaskPlan.model_validate_json(json.dumps({
        'schema_version': 'company_profile_task_plan.v2', 'run_id': '6gp-20261203-G-once',
        'authorization_status': 'authorized',
        'approval_reference': 'User continue authorization; bounded 6.GP card, same public report and licensed pools',
        'action': 'run', 'instrument_ids': [STOCK], 'document_versions': {STOCK: asset['content_hash']},
        'knowledge_cutoff': '2026-11-25', 'output_root': str(ROOT / 'output'),
        'checkpoint_root': str(ROOT / 'checkpoint'), 'source_gap_follow_up': True,
        'section_guide_version': 'company_profile_section_guide.2026-12-03.core-source-pairing.v9',
        'extract': logical_route_snapshot(llm, 'semantic_extraction', member_timeout_envelope=True),
        'review': logical_route_snapshot(llm, 'workpaper_review', member_timeout_envelope=True),
        'budget': {'seconds': 18000, 'tokens': 2000000, 'physical_requests': 16,
            'recoveries': 6, 'max_per_logical_request': 3, 'logical_seconds': 2700,
            'priced_cost_cny': '20', 'billing_mode': 'development_unpriced'},
    }))
    save(ROOT / 'execution-plan.json', plan.model_dump(mode='json'))
    preview = await execute_configured_task(action='preview', execution_plan_file=ROOT / 'execution-plan.json', **dep)
    assert STOCK in preview.get('instrument_ids', []) and preview.get('eligible', 0) > 0, 'source not eligible'
    assert asset['content_hash'] == read(ROOT / 'source.json')['document_version']
    assert not list((ROOT / 'checkpoint').rglob('started.json'))
    save(ROOT / 'zero-call-preview.json', preview)
    save(ROOT / 'execution-freeze.json', {'task': '6.GP', 'seal_sha256': sha(ROOT / 'seal.json'),
        'plan_sha256': sha(ROOT / 'execution-plan.json'), 'main': main_protection(), 'calls': 0})
    print('ready: eligible source; zero model calls', flush=True)


def preflight(llm):
    hosts = sorted({urlsplit(p.base_url).hostname for role in ('semantic_extraction', 'workpaper_review')
                    for p in llm.concrete_profiles_for(role)})
    checks = []
    for host in hosts:
        addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        with socket.create_connection((host, 443), timeout=20) as stream:
            with ssl.create_default_context().wrap_socket(stream, server_hostname=host) as tls:
                checks.append({'host': host, 'dns_addresses': len(addresses), 'tls': tls.version()})
    save(ROOT / 'network-preflight.json', {'checks': checks, 'model_requests': 0,
        'hostname': socket.gethostname(), 'network_namespace': os.readlink('/proc/self/ns/net')})


async def collect():
    import httpx
    from fastapi import FastAPI
    from api.company_profile_routes import annual_profile_reader, router
    from research.company_profile.reads import CompanyProfileReadService
    reader = CompanyProfileReadService(ROOT / 'output')
    profile = reader.research_profile(STOCK)
    fresh = CompanyProfileReadService(ROOT / 'output').research_profile(STOCK)
    assert profile == fresh
    save(ROOT / 'delivery/profile.json', profile)
    save(ROOT / 'delivery/query.json', reader.query([STOCK]))
    reader.export([STOCK], export_directory=ROOT / 'delivery/export')
    assert read(ROOT / 'delivery/export/annual_profiles.json')['profiles'] == [profile]
    app = FastAPI()
    app.include_router(router, prefix='/api/v1')
    app.dependency_overrides[annual_profile_reader] = lambda: reader
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://offline.invalid') as client:
        response = await client.get('/api/v1/research/company/' + STOCK + '/annual-profile')
    assert response.status_code == 200 and response.json() == profile
    save(ROOT / 'delivery/reader-comparison.json', {'query_export_fresh_api_equal': True,
        'http_status': response.status_code, 'main': main_protection()})


async def run():
    from research.company_profile.task_entry import execute_configured_task
    frozen = read(ROOT / 'execution-freeze.json')
    assert frozen['seal_sha256'] == sha(ROOT / 'seal.json') and frozen['plan_sha256'] == sha(ROOT / 'execution-plan.json')
    assert not (ROOT / 'started.json').exists(), 'one observation only'
    dep, llm = dependencies()
    preflight(llm)
    save(ROOT / 'started.json', {'task': '6.GP', 'started_unix': time.time(), 'main': main_protection()})
    before = time.monotonic()
    try:
        result = await execute_configured_task(action='run', execution_plan_file=ROOT / 'execution-plan.json', **dep)
    except Exception as exc:
        result = {'state': 'failed', 'error_type': type(exc).__name__}
    save(ROOT / 'result.json', result)
    save(ROOT / 'closed.json', {'elapsed_seconds': time.monotonic() - before, 'state': result.get('state'),
        'main': main_protection(), 'additional_window_allowed': False})
    print(json.dumps(read(ROOT / 'closed.json')), flush=True)
    await collect()


async def responsive(awaitable):
    loop = asyncio.get_running_loop()
    def pulse():
        if not loop.is_closed():
            loop.call_later(0.05, pulse)
    loop.call_later(0.05, pulse)
    return await awaitable


if __name__ == '__main__':
    os.umask(0o077)
    sys.dont_write_bytecode = True
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['prepare', 'run', 'collect'])
    command = parser.parse_args().command
    if command == 'prepare':
        if not SNAPSHOT.exists():
            capture()
        else:
            assert not (ROOT / 'execution-freeze.json').exists() and not list((ROOT / 'checkpoint').rglob('started.json'))
            sealed = read(ROOT / 'seal.json')
            save(ROOT / 'zero-call-preparation-rejection.json', {
                'reason': 'Operator used strict Python validation instead of JSON plan validation',
                'model_calls': 0, 'previous_seal_sha256': sha(ROOT / 'seal.json'),
                'previous_script_sha256': sealed['files']['gp_observe.py']})
            sealed['files']['gp_observe.py'] = sha(Path(__file__))
            save(ROOT / 'seal.json', sealed)
    bootstrap()
    sys.addaudithook(private_writes)
    asyncio.run(responsive({'prepare': prepare, 'run': run, 'collect': collect}[command]()))
