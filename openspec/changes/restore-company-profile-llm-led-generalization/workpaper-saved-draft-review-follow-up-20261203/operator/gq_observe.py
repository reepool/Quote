"""6.GQ: offline saved-wire preparation, then A's one original review task.

prepare builds public inputs/local JSON only; --capture requires A's confirmation
that B1 is complete. Only that explicit preparation captures final code and
consumes locally. A may also supply a strict --local-plan inside this root.
Only run may connect; no GP grant, started marker or execution ID is reused.
"""
from __future__ import annotations
import argparse
import asyncio
import hashlib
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
CHANGE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization'
GP = CHANGE / 'workpaper-source-gap-follow-up-20261203'
GO = CHANGE / 'workpaper-core-reading-and-review-20261203/b-evidence/operator'
SNAPSHOT, STOCK = ROOT / 'snapshot', '000750.SZ'
PDF_SHA = '357db48e50e72615ab204cb4f0c8b1d22bb263fd17667ba60d222c036e343f6a'
PUBLIC = {GP / n for n in ('original/receipts/001.json', 'original/receipts/002.json',
                          'original/budget.json', 'original/execution-plan.json', 'recovered-draft.json')}
PUBLIC.update(GO / n for n in ('b-assets.json', 'b-sources.json'))
NETWORK = False


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def save(name, value):
    path = ROOT / name
    assert path.resolve().is_relative_to(ROOT)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n')


def guard(event, args):
    def owned(path):
        if isinstance(path, (str, bytes, os.PathLike)) and os.fsdecode(path) != '/dev/null':
            assert Path(os.fsdecode(path)).resolve().is_relative_to(ROOT), 'write outside owned root'
    if event in {'socket.connect', 'socket.getaddrinfo', 'socket.bind'}:
        assert command == 'run' and NETWORK, 'offline phase cannot connect'
    if event == 'open' and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(os.fsdecode(args[0])).resolve()
        if path.is_relative_to(REPO / 'openspec'):
            assert path in PUBLIC, 'non-public/reference input excluded'
        if path.is_relative_to(REPO / 'data/QuoteBak'):
            assert path.is_relative_to(ROOT), 'other task roots excluded'
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            owned(path)
    if event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.truncate'}:
        owned(args[0])
    if event in {'os.rename', 'os.link', 'os.symlink'}:
        owned(args[0]); owned(args[1])
    if event == 'import':
        assert str(args[0]).split('.')[0] != 'tests', 'no test fixtures in observation'


def source_inputs():
    source = next(r for r in read(GO / 'b-sources.json') if r['instrument_id'] == STOCK)
    asset = read(GO / 'b-assets.json')[STOCK]
    assert asset['content_hash'] == source['document_version'] == sha(source['pdf']) == PDF_SHA
    assert sha(source['cache_path']) == source['cache_sha256']
    ledger, paper = read(GP / 'original/budget.json'), read(GP / 'recovered-draft.json')
    payloads, proofs = [], []
    for n in (1, 2):
        wire = read(GP / f'original/receipts/{n:03}.json')
        attempt, = [a for a in ledger['attempts'] if a['sequence'] == n]
        choice, = wire['response']['choices']
        content = choice['message']['content']
        assert wire['status_code'] == 200 and choice['finish_reason'] == 'stop'
        assert hashlib.sha256(content.encode()).hexdigest() == attempt['stream_summary']['content_sha256']
        assert wire['request']['model'] == attempt['model'] and attempt['status'] == 'success'
        assert wire['response']['usage']['total_tokens'] == attempt['usage']['total_tokens']
        payloads.append(json.loads(next(m['content'] for m in wire['request']['messages'] if m['role'] == 'user')))
        proofs.append({'sequence': n, 'requested_model': attempt['model'], 'reported_model': wire['response']['model'],
                       'content_sha256': attempt['stream_summary']['content_sha256']})
    assert payloads[0]['report'] == payloads[1]['report'] == paper['report']
    assert paper['report']['document_version'] == PDF_SHA and paper['quality_review'] is None
    asset['archive_path'] = source['pdf']
    save('asset.json', asset); save('source.json', source)
    save('source-freeze.json', {'task': '6.GQ', 'report': paper['report'], 'wires': proofs,
        'inputs': {str(p): sha(p) for p in sorted(PUBLIC)}, 'pdf_sha256': PDF_SHA,
        'cache_sha256': source['cache_sha256'], 'original_charged_tokens': ledger['charged_tokens'],
        'derived_descriptor_required': True, 'pdf_cache_copied': False, 'new_model_calls': 0})


def capture(local):
    assert not SNAPSHOT.exists(), 'final snapshot is immutable; do not capture before B1 completes'
    assert local['consumption_mode'] not in {'local_format_only', 'local_enrichment_schema_only'}
    assert local['consumption_mode'] in (REPO / 'research/company_profile/task_entry.py').read_text()
    for directory in ('research', 'utils', 'api', 'database', 'data_sources', 'scheduler'):
        for path in (REPO / directory).rglob('*.py'):
            if '__pycache__' not in path.parts:
                target = SNAPSHOT / path.relative_to(REPO)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, target)
    for name in ('data_manager.py', 'proxy_patch_bootstrap.py', 'instrument_master_delisting.py',
                 'instrument_master_governance.py', '.env'):
        shutil.copyfile(REPO / name, SNAPSHOT / name)
    shutil.copytree(REPO / 'config', SNAPSHOT / 'config')
    SNAPSHOT.chmod(0o700); (SNAPSHOT / '.env').chmod(0o600)


def bootstrap():
    if (ROOT / 'seal.json').exists():
        for path, digest in read(ROOT / 'seal.json')['files'].items():
            assert sha(path) == digest, 'frozen input changed: ' + path
    for path, digest in read(ROOT / 'source-freeze.json')['inputs'].items():
        assert sha(path) == digest
    source = read(ROOT / 'source.json')
    assert sha(source['pdf']) == PDF_SHA and sha(source['cache_path']) == source['cache_sha256']
    sys.path.insert(0, str(SNAPSHOT)); os.chdir(SNAPSHOT)
    from dotenv import dotenv_values
    os.environ.update({k: v for k, v in dotenv_values(SNAPSHOT / '.env').items() if v is not None})
    for key in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'):
        os.environ[key] = '/home/python/Quote/data/QuoteBak'
    for key in ('XDG_CACHE_HOME', 'MPLCONFIGDIR', 'NUMBA_CACHE_DIR', 'QUOTE_DEV_LOG_DIR'):
        os.environ[key] = str(ROOT / 'cache' / key.lower())
    import tempfile
    (ROOT / 'tmp').mkdir(exist_ok=True); tempfile.tempdir = str(ROOT / 'tmp')


def dependencies():
    from asset_port import FrozenAssets
    from research.storage import ResearchStorageManager
    from utils.config_manager import UnifiedConfigManager
    manager = UnifiedConfigManager(str(SNAPSHOT / 'config'))
    research = manager.get_research_config()
    for field in ('db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path', 'quotes_db_path'):
        setattr(research.storage, field, str(ROOT / 'storage/research.sqlite3'))
    research.storage.attach_quotes_db = False
    research.storage.filings_archive_root = str(ROOT / 'filings')
    storage = ResearchStorageManager(research); storage.initialize()
    return {'storage': storage, 'shared_asset_access': FrozenAssets()}, manager.get_llm_config()


def make_local_plan():
    """Bind original public bytes through B1's new complete-response contract."""
    def ref(path):
        return {'path': str(Path(path).resolve()), 'sha256': sha(path)}
    source, paper = read(ROOT / 'source.json'), read(GP / 'recovered-draft.json')
    descriptor = dict(schema_version='company_profile_saved_complete_source.v1', report=paper['report'],
        source_pdf_path=source['pdf'], native_cache=ref(source['cache_path']),
        author_workpaper=ref(GP / 'recovered-draft.json'), frozen_plan=ref(GP / 'original/execution-plan.json'))
    save('derived-source.json', descriptor)  # A new descriptor, never an old checkpoint.
    return dict(schema_version='company_profile_local_task_plan.v1',
        run_id='6gq-G-local-' + ROOT.name.rsplit('-', 1)[-1], action='run', authorization_status='authorized',
        approval_reference='User 6.GQ: consume the saved G response locally, zero supplier calls',
        instrument_ids=[STOCK], document_versions={STOCK: PDF_SHA}, knowledge_cutoff='2026-11-25',
        output_root=str(ROOT / 'output'), checkpoint_root=str(ROOT / 'checkpoint'), max_elapsed_seconds=1800,
        consumption_mode='local_complete_response', saved_draft=dict(
            source_descriptor=ref(ROOT / 'derived-source.json'), selection_receipt=ref(GP / 'original/receipts/001.json'),
            failed_receipt=ref(GP / 'original/receipts/002.json'), ledger=ref(GP / 'original/budget.json'),
            selection_sequence=1, failed_sequence=2))


async def collect(phase=None):
    import httpx
    from fastapi import FastAPI
    from api.company_profile_routes import annual_profile_reader, router
    from research.company_profile.reads import CompanyProfileReadService
    phase = phase or ('delivery' if (ROOT / 'run-started.json').exists() else 'local-delivery')
    assert phase in {'local-delivery', 'delivery'}
    reader = CompanyProfileReadService(ROOT / 'output'); profile = reader.research_profile(STOCK)
    assert CompanyProfileReadService(ROOT / 'output').research_profile(STOCK) == profile
    export = ROOT / phase / 'export'
    if export.exists():
        assert read(export / 'annual_profiles.json')['profiles'] == [profile], 'existing export differs; retained intact'
    else:
        reader.export([STOCK], export_directory=export)
    assert read(export / 'annual_profiles.json')['profiles'] == [profile]
    save(f'{phase}/query.json', reader.query([STOCK])); save(f'{phase}/profile.json', profile)
    app = FastAPI(); app.include_router(router, prefix='/api/v1')
    app.dependency_overrides[annual_profile_reader] = lambda: reader
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://offline.invalid') as client:
        response = await client.get('/api/v1/research/company/' + STOCK + '/annual-profile')
    assert response.status_code == 200 and response.json() == profile
    save(f'{phase}/read-check.json', {'query_export_fresh_api_equal': True, 'http_status': 200})


async def prepare():
    source_inputs()
    local = read(args.local_plan) if args.local_plan else make_local_plan()
    if local is None:
        save('ready.json', {'state': 'waiting_for_B1_local_contract', 'snapshot_captured': False,
            'new_model_calls': 0, 'pending': ['new consumption_mode', 'derived descriptor/local plan fields'],
            'next': 'prepare --local-plan <owned final local plan>; then A-only run'})
        return
    local_path = Path(args.local_plan).resolve() if args.local_plan else ROOT / 'local-plan.json'
    assert local_path.is_relative_to(ROOT) and not (ROOT / 'run-started.json').exists()
    save(local_path, local)
    assert local['run_id'].startswith('6gq-') and local['instrument_ids'] == [STOCK]
    assert local['output_root'] == str(ROOT / 'output') and local['checkpoint_root'] == str(ROOT / 'checkpoint')
    if not args.capture:
        save('ready.json', {'state': 'local_JSON_prepared_awaiting_A_capture_confirmation',
            'snapshot_captured': False, 'new_model_calls': 0, 'local_plan': str(local_path),
            'pending': ['B1 tests and A confirmation before --capture']})
        return
    capture(local); bootstrap()
    from research.company_profile.task_entry import CompanyProfileLocalTaskPlan, CompanyProfileTaskPlan, execute_configured_task, logical_route_snapshot
    from research.company_profile.reads import CompanyProfileReadService
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    CompanyProfileLocalTaskPlan.model_validate_json(json.dumps(local))
    dep, llm = dependencies()
    asset = dep['shared_asset_access'].get_effective_asset(STOCK)
    register_business_profile_shared_annual_report_asset(storage=dep['storage'], asset=asset)
    save('local-result.json', await execute_configured_task(action='run', execution_plan_file=local_path, **dep))
    await collect('local-delivery')
    reader = CompanyProfileReadService(ROOT / 'output')
    review = reader.plan_review_recovery(STOCK, request_id='6gq-review-G-' + ROOT.name.rsplit('-', 1)[-1])
    assert review['state'] == 'planned' and review['report']['document_version'] == asset['content_hash'] == PDF_SHA
    plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(dict(schema_version='company_profile_task_plan.v2',
        run_id=review['request_id'], action='review_batch', authorization_status='authorized',
        approval_reference='User 6.GQ card: one saved-draft source review and at most one merged enrichment',
        instrument_ids=[STOCK], document_versions={STOCK: PDF_SHA}, knowledge_cutoff='2026-11-25',
        output_root=str(ROOT / 'output'), checkpoint_root=str(ROOT / 'checkpoint'), source_gap_follow_up=True,
        section_guide_version=read(GP / 'recovered-draft.json')['generation']['section_guide_version'], review_plans=[review],
        extract=logical_route_snapshot(llm, 'semantic_extraction', member_timeout_envelope=True),
        review=logical_route_snapshot(llm, 'workpaper_review', member_timeout_envelope=True),
        budget=dict(seconds=18000, tokens=2000000, physical_requests=16, recoveries=6,
            max_per_logical_request=3, logical_seconds=2700, priced_cost_cny='20', billing_mode='development_unpriced'))))
    save('review-plan.json', plan.model_dump(mode='json'))
    preview = await execute_configured_task(action='preview', execution_plan_file=ROOT / 'review-plan.json', **dep)
    assert set(preview.get('instrument_ids', ())) <= {STOCK}
    assert STOCK in preview.get('instrument_ids', ()) or reader.research_profile(STOCK)['report'] == review['report']
    assert asset['content_hash'] == read(ROOT / 'source.json')['document_version'] == sha(asset['archive_path']) == PDF_SHA
    save('preview.json', preview)
    files = [p for p in SNAPSHOT.rglob('*') if p.is_file()] + [ROOT / n for n in
        ('gq_observe.py', 'asset_port.py', 'source.json', 'asset.json', 'source-freeze.json', 'review-plan.json')] + [local_path]
    files += [Path(ref['path']) for ref in local['saved_draft'].values() if isinstance(ref, dict) and 'path' in ref]
    save('seal.json', {'files': {str(p): sha(p) for p in files}})
    save('ready.json', {'state': 'ready_for_A_network_preflight_and_unique_run', 'new_model_calls': 0,
        'snapshot_captured': True, 'seal_sha256': sha(ROOT / 'seal.json'),
        'preview_eligible': preview.get('eligible'), 'preview_instrument_ids': preview.get('instrument_ids'),
        'local_result': read(ROOT / 'local-result.json')['state']})


async def run():
    global NETWORK
    assert read(ROOT / 'ready.json')['state'] == 'ready_for_A_network_preflight_and_unique_run'
    assert not (ROOT / 'run-started.json').exists()
    dep, llm = dependencies(); NETWORK = True
    checks = []
    for host in sorted({urlsplit(p.base_url).hostname for role in ('semantic_extraction', 'workpaper_review') for p in llm.concrete_profiles_for(role)}):
        addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        with socket.create_connection((host, 443), timeout=20) as stream:
            with ssl.create_default_context().wrap_socket(stream, server_hostname=host) as tls:
                checks.append({'host': host, 'dns_addresses': len(addresses), 'tls': tls.version()})
    save('network-preflight.json', checks)
    with (ROOT / 'run-started.json').open('x') as stream:
        json.dump({'task': '6.GQ', 'started_unix': time.time(), 'seal_sha256': sha(ROOT / 'seal.json')}, stream)
    from research.company_profile.task_entry import execute_configured_task
    started = time.monotonic()
    try:
        result = await execute_configured_task(action='review_batch', execution_plan_file=ROOT / 'review-plan.json', **dep)
    except Exception as exc:
        result = {'state': 'failed', 'error_type': type(exc).__name__}
    save('result.json', result); save('closed.json', {'elapsed_seconds': time.monotonic() - started,
        'state': result['state'], 'additional_entry_allowed': False})
    NETWORK = False
    await collect('delivery')


async def main():
    loop = asyncio.get_running_loop()
    def pulse():
        if not loop.is_closed():
            loop.call_later(0.05, pulse)
    loop.call_later(0.05, pulse)  # Keep scheduled through asyncio.run shutdown.
    if command != 'prepare':
        bootstrap()
    await {'prepare': prepare, 'run': run, 'collect': collect}[command]()


if __name__ == '__main__':
    os.umask(0o077); sys.dont_write_bytecode = True
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['prepare', 'run', 'collect'])
    parser.add_argument('--local-plan', help='optional owned local-only JSON; default is make_local_plan()')
    parser.add_argument('--capture', action='store_true', help='A confirms B1 tests complete; capture final code and consume locally')
    args = parser.parse_args(); command = args.command
    ROOT.chmod(0o700); sys.addaudithook(guard)
    asyncio.run(main())
