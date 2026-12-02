"""Private GM ordinary HTTP app and original-reader postprocessing; no business phases."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import socket
import ssl
import sys
import time
from urllib.parse import urlsplit

SNAPSHOT = Path(__file__).resolve().parent
ROOT = SNAPSHOT.parent
BAK = Path('/home/python/Quote/data/QuoteBak')
HERE = Path('/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-unified-research-entry-20261202')
assert SNAPSHOT.name == 'snapshot' and ROOT.parent == BAK and not ROOT.is_symlink()
assert ROOT.stat().st_mode & 0o077 == 0
sys.dont_write_bytecode = True
sys.path.insert(0, str(SNAPSHOT))
os.chdir(SNAPSHOT)
os.environ['QUOTE_DEV_LOG_DIR'] = str(ROOT / 'logs')

STOCKS = ('601688.SH', '000750.SZ', '600977.SH')
LIMITS = {'seconds': 3000.0, 'tokens': 1000000, 'physical_requests': 6,
          'recoveries': 3, 'max_per_logical_request': 3, 'logical_seconds': 2450.0,
          'priced_cost_cny': '5', 'billing_mode': 'development_unpriced'}


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, value):
    path = Path(path)
    assert path.resolve().is_relative_to(ROOT) or (path.parent == HERE and path.name.startswith('b-'))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n')


def configuration():
    from dotenv import dotenv_values
    from utils.config_manager import UnifiedConfigManager
    assert (SNAPSHOT / '.env').stat().st_mode & 0o077 == 0
    for key, value in dotenv_values(SNAPSHOT / '.env').items():
        os.environ[key] = value
    manager = UnifiedConfigManager(str(SNAPSHOT / 'config'))
    return manager.get_research_config(), manager.get_llm_config()


class FrozenAssets:
    """Three public immutable observations; shared catalog was queried offline once."""

    def get_effective_asset(self, instrument_id, **kwargs):
        assert kwargs.get('fiscal_year', 2025) == 2025
        assert kwargs.get('knowledge_cutoff', '2026-11-25') == '2026-11-25'
        return deepcopy(read(ROOT / 'b-assets.json').get(instrument_id))

    def exact_observation_handle(self, request, *, authorized):
        assert authorized and not request.allow_network
        asset = read(ROOT / 'b-assets.json')[request.instrument_id]
        assert all(str(getattr(request, key)) == str(asset[key]) for key in (
            'source', 'source_announcement_id', 'attachment_id', 'observation_version'))
        assert request.expected_content_hash == asset['content_hash']
        path = Path(asset['archive_path'])
        assert sha(path) == asset['content_hash']
        return {'path': path, 'file_handle': path.open('rb'),
                'content_length': path.stat().st_size, 'content_hash': asset['content_hash']}


def dependencies():
    from research.storage import ResearchStorageManager
    research, _ = configuration()
    for field in ('db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path', 'quotes_db_path'):
        setattr(research.storage, field, str(ROOT / 'storage' / (field + '.sqlite3')))
    research.storage.attach_quotes_db = False
    storage = ResearchStorageManager(research)
    if not (ROOT / 'b-input-check.json').exists():
        storage.initialize()
    return {'storage': storage, 'shared_asset_access': FrozenAssets()}


def prepare_inputs():
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    from research.business_profile_pdf_artifacts import (
        BusinessProfilePdfArtifactExtractor, BusinessProfilePdfArtifactStore,
        ensure_archived_pdf_page_artifact,
    )
    dep = dependencies()
    seeded = []
    for row in read(ROOT / 'b-sources.json'):
        asset = dep['shared_asset_access'].get_effective_asset(row['instrument_id'], fiscal_year=2025, knowledge_cutoff='2026-11-25')
        seeded.append({'instrument_id': row['instrument_id'], 'document_version': asset['content_hash'],
            'status': register_business_profile_shared_annual_report_asset(storage=dep['storage'], asset=asset)})
        # Fail before calling the original owner if its default cache is absent.
        extractor = BusinessProfilePdfArtifactExtractor()
        expected_cache = BusinessProfilePdfArtifactStore().artifact_path(asset['archive_path'],
            source_content_hash=asset['content_hash'], extractor_version=extractor.extractor_version,
            parameter_hash=extractor._parameter_hash((), ocr_mode='none', recovery_policy='native_first'))
        assert str(expected_cache) == row['cache_path'] and expected_cache.is_file()
        result = ensure_archived_pdf_page_artifact({**asset, 'source_file_id': 'shared-asset:' + asset['asset_id']})
        assert result['cache_status'] == 'hit' and result['artifact_path'] == row['cache_path']
        assert sha(row['cache_path']) == row['cache_sha256']
    save(ROOT / 'b-input-check.json', {'frontier': seeded, 'cache_hits': 3, 'source_copies': 0,
         'supplier_sends': 0, 'storage_paths': {k: str(v) for k, v in vars(dep['storage'].research_config.storage).items() if k.endswith('_path')}})


def prepare_policy(plan_fields):
    from research.company_profile.task_entry import CompanyProfileTaskPlan, logical_route_snapshot
    _, llm = configuration()
    data = {'schema_version': 'company_profile_task_plan.v2', 'run_id': '6gm-http-template',
        'authorization_status': 'authorized', 'approval_reference': '6.GM user authorization; A execution freeze required before serving',
        'action': 'first_read', 'instrument_ids': list(STOCKS),
        'document_versions': {r['instrument_id']: r['document_version'] for r in read(ROOT / 'b-sources.json')},
        'knowledge_cutoff': '2026-11-25', 'output_root': str(ROOT / 'output'),
        'checkpoint_root': str(ROOT / 'checkpoint'), 'budget': LIMITS,
        'extract': logical_route_snapshot(llm, 'semantic_extraction'),
        'review': logical_route_snapshot(llm, 'workpaper_review'), **plan_fields}
    assert set(plan_fields) <= {'section_guide_version', 'source_review_policy_version', 'processing_policy'}, 'only owner-supported selectors may vary'
    plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(data))
    save(ROOT / 'b-policy.json', {'schema_version': 'company_profile_http_task_policy.v1',
        'policy_id': '6gm-ordinary-http-once', 'allowed_actions': ['first_read', 'review_batch'],
        'max_submissions': 6, 'template': plan.model_dump(mode='json')})


def policy_environment():
    os.environ['QUOTE_COMPANY_PROFILE_TASK_POLICY'] = str(ROOT / 'b-policy.json')
    os.environ['QUOTE_COMPANY_PROFILE_RESEARCH_ROOT'] = str(ROOT / 'output')
    configuration()


def integrity():
    for relative, digest in read(ROOT / 'b-integrity.json').items():
        assert sha(ROOT / relative) == digest, 'frozen file changed: ' + relative
    for name, module in tuple(sys.modules.items()):
        filename = getattr(module, '__file__', None)
        if name in {'__main__', '__mp_main__'} and filename and Path(filename).resolve() == HERE / 'b-prepare.py':
            continue  # Offline packager only; application imports must still belong to the snapshot.
        if filename and Path(filename).resolve().is_relative_to('/home/python/Quote'):
            assert Path(filename).resolve().is_relative_to(SNAPSHOT), 'shared module imported: ' + name
    for row in read(ROOT / 'b-sources.json'):
        assert sha(row['pdf']) == row['document_version']
        assert sha(row['cache_path']) == row['cache_sha256']


def check():
    from research.company_profile.http_tasks import CompanyProfileHttpTasks, load_http_task_policy
    from research.company_profile.task_entry import task_section_guide_version
    from research.company_profile import http_tasks, task_entry
    from api.company_profile_routes import router
    policy_environment()
    assert all(os.environ.get(key) == str(BAK) for key in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    policy = load_http_task_policy()
    assert policy.template.budget.model_dump(mode='json') == LIMITS
    assert policy.allowed_actions == ('first_read', 'review_batch') and policy.max_submissions == 6
    assert policy.output_root == ROOT / 'output' and policy.checkpoint_root == ROOT / 'checkpoint'
    dep = dependencies()
    assert dep['storage'].research_config.storage.attach_quotes_db is False
    assert all(Path(getattr(dep['storage'].research_config.storage, field)).is_relative_to(ROOT) for field in (
        'db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path', 'quotes_db_path'))
    service = CompanyProfileHttpTasks(policy, dependencies=dependencies)
    assert http_tasks.execute_configured_task is task_entry.execute_configured_task
    assert service._dependencies is dependencies and not service._workers
    with service._db() as database:
        assert database.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] == 0
    _, llm = configuration()
    assert llm.enabled
    members = []
    for role in ('semantic_extraction', 'workpaper_review'):
        for profile in llm.concrete_profiles_for(role):
            safe = {k: v for k, v in asdict(profile).items() if k not in ('base_url', 'api_key_env')}
            safe.update(role=role, host=urlsplit(profile.base_url).hostname,
                credential_present=bool(os.environ.get(profile.api_key_env)),
                resource=llm.resource_for_profile(profile).name)
            members.append(safe)
    assert all(member['credential_present'] for member in members)
    frozen = {str(p.relative_to(ROOT)): sha(p) for p in SNAPSHOT.rglob('*') if p.is_file() and '__pycache__' not in p.parts}
    frozen.update({p: sha(ROOT / p) for p in ('b-policy.json', 'b-sources.json', 'b-assets.json', 'b-owner-freeze.json')})
    save(ROOT / 'b-integrity.json', frozen)
    integrity()
    ready = {'task': '6.GM', 'state': 'offline_ready_for_A_execution_freeze', 'authorized': False,
        'root': str(ROOT), 'policy_file_sha256': sha(ROOT / 'b-policy.json'), 'policy_sha256': policy.sha256,
        'integrity_sha256': sha(ROOT / 'b-integrity.json'), 'source_freeze_sha256': sha(HERE / 'a-source-freeze.json'),
        'members': members, 'routes': [r.path for r in router.routes], 'token_present': bool(os.environ.get('QUOTE_COMPANY_PROFILE_TASK_TOKEN')),
        'python_executable': sys.executable, 'python_version': sys.version,
        'tmp_env': {key: os.environ[key] for key in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR')},
        'section_guide_version': task_section_guide_version(policy.template, policy.output_root),
        'plan_fields': read(ROOT / 'b-owner-freeze.json')['plan_fields'], 'per_task_budget': LIMITS,
        'group_caps': {'absolute_seconds_from_first_POST': 18000, 'tokens': 6000000, 'physical_requests': 36, 'priced_cny': '30', 'unknown_cost': 'unknown'},
        'accepted_submissions': 0, 'supplier_sends': 0, 'network_probes': 0, 'services_started': 0,
        'ordinary_configured_task_symbol_unchanged': True,
        'real_owner_path': ['api.company_profile_routes.router', 'CompanyProfileHttpTasks', 'execute_configured_task', 'CompanyProfileTaskService', 'public pools', 'original writer/read/export'],
        'business_execution_overrides': [], 'quotes_attachment_enabled': False,
        'runtime_inputs': 'public frozen three assets and newly derived drafts only'}
    save(HERE / 'b-ready.json', ready)
    save(HERE / 'b-execution-freeze-draft.json', {k: ready[k] for k in ('task', 'authorized', 'root', 'policy_file_sha256', 'policy_sha256', 'integrity_sha256', 'source_freeze_sha256')}
        | {'approval_reference': '', 'network_preflight_sha256': '', 'group_absolute_seconds': 18000})
    print(json.dumps({'state': ready['state'], 'root': str(ROOT), 'members': len(members), 'supplier_sends': 0}))


def approval():
    integrity()
    grant = read(HERE / 'a-execution-freeze.json')
    draft = read(HERE / 'b-execution-freeze-draft.json')
    assert grant['authorized'] is True and grant['approval_reference'].strip()
    for key in ('task', 'root', 'policy_file_sha256', 'policy_sha256', 'integrity_sha256', 'source_freeze_sha256', 'group_absolute_seconds'):
        assert grant[key] == draft[key]
    assert sha(HERE / 'a-source-freeze.json') == grant['source_freeze_sha256']
    assert grant['network_preflight_sha256'] == sha(ROOT / 'b-network-preflight.json')
    return grant


def preflight():
    """A only, in the approved network environment; DNS/TLS, never model POST."""
    integrity()
    _, llm = configuration()
    endpoints = {(urlsplit(p.base_url).hostname, urlsplit(p.base_url).port or 443)
        for role in ('semantic_extraction', 'workpaper_review') for p in llm.concrete_profiles_for(role)}
    observations = []
    for host, port in sorted(endpoints):
        addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        with socket.create_connection((host, port), timeout=20) as raw:
            with ssl.create_default_context().wrap_socket(raw, server_hostname=host) as tls:
                observations.append({'host': host, 'port': port, 'dns_addresses': len(addresses), 'tls': tls.version()})
    save(ROOT / 'b-network-preflight.json', {'checks': observations, 'supplier_sends': 0,
        'integrity_sha256': sha(ROOT / 'b-integrity.json'), 'checked_at': time.time()})


async def serve():
    from fastapi import FastAPI
    import uvicorn
    from api.company_profile_routes import router, close_annual_profile_tasks
    from research.company_profile.http_tasks import CompanyProfileHttpTasks, load_http_task_policy
    approval()
    policy_environment()
    dep = dependencies()
    @asynccontextmanager
    async def lifespan(app):
        app.state.company_profile_http_tasks = CompanyProfileHttpTasks(load_http_task_policy(), dependencies=lambda: dep)
        save(ROOT / 'b-endpoint.json', {'base_url': f'http://127.0.0.1:{port}', 'pid': os.getpid(),
            'token_in_url': False, 'ordinary_service_initialized': True})
        try:
            yield
        finally:
            await close_annual_profile_tasks(app)
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None)
    app.include_router(router, prefix='/api/v1')
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(('127.0.0.1', 0))
    sock.listen(128)
    port = sock.getsockname()[1]
    assert port != 8000
    server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=port, access_log=False, log_level='warning'))
    async def deadline():
        while not server.should_exit:
            marker = ROOT / 'b-group-started.json'
            if marker.exists() and time.time() >= read(marker)['absolute_deadline_unix']:
                server.should_exit = True
                return
            await asyncio.sleep(0.2)
    watcher = asyncio.create_task(deadline())
    try:
        await server.serve(sockets=[sock])
    finally:
        watcher.cancel()
        sock.close()
        integrity()
        save(ROOT / 'b-server-closed.json', {'closed_at': time.time(), 'workers_joined': True})


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=('check', 'preflight', 'serve'))
    command = parser.parse_args().command
    if command == 'serve':
        asyncio.run(serve())
    elif command == 'preflight':
        preflight()
    else:
        check()
