"""Consume the unused source-review slot after GQ's zero-send policy rejection."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import shutil
import sys
import time

import gq_observe as op

ROOT = op.ROOT
READY = ROOT / 'ready-snapshot'


def zero_send():
    plan = op.read(ROOT / 'review-plan.json')
    ledger = op.read(ROOT / 'checkpoint/executions' / plan['run_id'] / 'budget.json')
    assert ledger['physical_requests'] == 0 and ledger['charged_tokens'] == 0
    assert op.read(ROOT / 'closed.json')['state'] == 'incomplete'
    return op.read(ROOT / 'run-started.json')['started_unix'] + 18000


def bootstrap():
    for path, digest in op.read(ROOT / 'zero-send-freeze.json')['files'].items():
        assert op.sha(path) == digest, 'zero-send corrective inputs changed'
    op.SNAPSHOT = READY
    sys.path.insert(0, str(READY)); os.chdir(READY)
    from dotenv import dotenv_values
    os.environ.update({k: v for k, v in dotenv_values(READY / '.env').items() if v is not None})
    for key in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'):
        os.environ[key] = '/home/python/Quote/data/QuoteBak'
    for key in ('XDG_CACHE_HOME', 'MPLCONFIGDIR', 'NUMBA_CACHE_DIR', 'QUOTE_DEV_LOG_DIR'):
        os.environ[key] = str(ROOT / 'cache' / key.lower())
    import tempfile
    tempfile.tempdir = str(ROOT / 'tmp')


def prepare():
    deadline = zero_send()
    assert not READY.exists() and time.time() < deadline
    for path, digest in op.read(ROOT / 'seal.json')['files'].items():
        assert op.sha(path) == digest, 'original frozen attempt changed'
    shutil.copytree(op.SNAPSHOT, READY)
    target = READY / 'research/company_profile/operations.py'
    shutil.copyfile(op.REPO / 'research/company_profile/operations.py', target)
    files = {str(p): op.sha(p) for p in READY.rglob('*') if p.is_file()}
    for name in ('gq_zero_send_follow_up.py', 'gq_observe.py', 'asset_port.py', 'review-plan.json', 'source-freeze.json'):
        files[str(ROOT / name)] = op.sha(ROOT / name)
    op.save('zero-send-freeze.json', {'task': '6.GQ', 'deadline_unix': deadline, 'files': files,
        'original_physical_requests': 0, 'original_tokens': 0, 'original_seal_sha256': op.sha(ROOT / 'seal.json'),
        'reason': 'Original local-only policy was absent; explicit review now retains its compatible requested v18 policy.'})


async def collect():
    import httpx
    from fastapi import FastAPI
    from api.company_profile_routes import annual_profile_reader, router
    from research.company_profile.reads import CompanyProfileReadService
    reader = CompanyProfileReadService(ROOT / 'output')
    paper = reader.research_profile(op.STOCK)
    assert paper == CompanyProfileReadService(ROOT / 'output').research_profile(op.STOCK)
    reader.export([op.STOCK], export_directory=ROOT / 'ready-delivery/export')
    assert op.read(ROOT / 'ready-delivery/export/annual_profiles.json')['profiles'] == [paper]
    app = FastAPI(); app.include_router(router, prefix='/api/v1')
    app.dependency_overrides[annual_profile_reader] = lambda: reader
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://offline.invalid') as client:
        response = await client.get('/api/v1/research/company/' + op.STOCK + '/annual-profile')
    assert response.status_code == 200 and response.json() == paper
    op.save('ready-delivery/profile.json', paper)
    op.save('ready-delivery/query.json', reader.query([op.STOCK]))
    op.save('ready-delivery/read-check.json', {'query_export_fresh_api_equal': True, 'http_status': 200})


async def run():
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.task_entry import CompanyProfileTaskPlan, execute_configured_task
    deadline = zero_send()
    assert deadline == op.read(ROOT / 'zero-send-freeze.json')['deadline_unix']
    assert not (ROOT / 'ready-started.json').exists()
    dep, llm = op.dependencies()
    op.NETWORK = True
    checks = []
    for host in sorted({op.urlsplit(p.base_url).hostname for role in ('semantic_extraction', 'workpaper_review')
                        for p in llm.concrete_profiles_for(role)}):
        addresses = op.socket.getaddrinfo(host, 443, type=op.socket.SOCK_STREAM)
        with op.socket.create_connection((host, 443), timeout=20) as stream:
            with op.ssl.create_default_context().wrap_socket(stream, server_hostname=host) as tls:
                checks.append({'host': host, 'dns_addresses': len(addresses), 'tls': tls.version()})
    op.NETWORK = False
    op.save('ready-network-preflight.json', {'checks': checks, 'model_requests': 0,
        'hostname': op.socket.gethostname(), 'network_namespace': os.readlink('/proc/self/ns/net')})
    reader = CompanyProfileReadService(ROOT / 'output')
    data = op.read(ROOT / 'review-plan.json')
    data['run_id'] += '-ready'
    data['review_plans'] = [reader.plan_review_recovery(op.STOCK, request_id=data['run_id'])]
    assert data['review_plans'][0]['state'] == 'planned'
    data['budget']['seconds'] = deadline - time.time() - 2
    assert data['budget']['seconds'] > 0
    plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(data))
    op.save('ready-plan.json', plan.model_dump(mode='json'))
    op.save('ready-started.json', {'started_unix': time.time(), 'deadline_unix': deadline,
        'zero_send_freeze_sha256': op.sha(ROOT / 'zero-send-freeze.json')})
    op.NETWORK = True
    started = time.monotonic()
    try:
        result = await execute_configured_task(action='review_batch', execution_plan_file=ROOT / 'ready-plan.json', **dep)
    except Exception as exc:
        result = {'state': 'failed', 'error_type': type(exc).__name__}
    op.NETWORK = False
    op.save('ready-result.json', result)
    op.save('ready-closed.json', {'state': result['state'], 'elapsed_seconds': time.monotonic() - started,
        'deadline_unix': deadline, 'additional_entry_allowed': False})
    await collect()


async def main():
    loop = asyncio.get_running_loop()
    def pulse():
        if not loop.is_closed(): loop.call_later(.05, pulse)
    loop.call_later(.05, pulse)
    bootstrap()
    await run()


if __name__ == '__main__':
    os.umask(0o077); sys.dont_write_bytecode = True
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['prepare', 'run'])
    args = parser.parse_args()
    op.command = args.command
    sys.addaudithook(op.guard)
    if args.command == 'prepare':
        prepare()
    else:
        asyncio.run(main())
