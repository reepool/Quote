#!/usr/bin/env python3
"""Private 6.GS operator adapter. Only `run --grant A.json` may use the network."""
import argparse
import asyncio
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import secrets
import shutil
import socket
import sqlite3
import ssl
import sys
import tempfile
import time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent
REPO = Path('/home/python/Quote')
BAK = REPO / 'data/QuoteBak'
WORK = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-http-run-and-fixed-acceptance-20261203'
URL = '/api/v1/research/company/annual-profile-tasks'
BUDGET = dict(seconds=12600, tokens=2000000, physical_requests=16, recoveries=6,
              max_per_logical_request=3, logical_seconds=2700,
              priced_cost_cny='20', billing_mode='development_unpriced')
SEALED = set()


def read(path):
    return json.loads(Path(path).read_text())


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(name, value):
    path = ROOT / name
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, default=str)


def guard(event, args):
    paths = []
    if event == 'open' and isinstance(args[0], (str, bytes, os.PathLike)):
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            paths = [args[0]]
    elif event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.truncate'}:
        paths = [args[0]]
    elif event in {'os.rename', 'os.link', 'os.symlink'}:
        paths = list(args[:2])
    elif event == 'sqlite3.connect' and 'mode=ro' not in str(args[0]):
        paths = [args[0]]
    for value in paths:
        path = Path(os.fsdecode(value)).resolve()
        if not path.is_relative_to(ROOT) or path in SEALED:
            raise PermissionError('private write boundary: ' + str(path))
    if event in {'socket.getaddrinfo', 'socket.connect', 'socket.connect_ex'} and not NETWORK:
        raise PermissionError('offline command forbids network/DNS')


class PulsePolicy(asyncio.DefaultEventLoopPolicy):
    def new_event_loop(self):
        loop = super().new_event_loop()
        def pulse():
            loop.call_later(.05, pulse)
        loop.call_later(.05, pulse)  # A handle survives asyncio.run task/executor shutdown.
        return loop


class FrozenAssets:
    """Exact official catalog observations; local handles only, no invented universe."""
    def __init__(self, assets):
        self.assets = assets

    def get_effective_asset(self, instrument_id, **kwargs):
        asset = self.assets.get(instrument_id)
        if asset and kwargs.get('fiscal_year', 2025) in (None, 2025):
            cutoff = kwargs.get('knowledge_cutoff')
            assert not cutoff or max(asset['published_at'][:10], asset['version_available_at'][:10]) <= cutoff[:10]
            return dict(asset)

    def exact_observation_handle(self, request, *, authorized=False, **kwargs):
        asset = self.assets[request.instrument_id]
        assert authorized and not request.allow_network
        assert not request.knowledge_cutoff or max(asset['published_at'][:10],
            asset['version_available_at'][:10]) <= request.knowledge_cutoff[:10]
        for key, field in [('source', 'source'), ('source_announcement_id', 'source_announcement_id'),
                           ('attachment_id', 'attachment_id'), ('observation_version', 'observation_version'),
                           ('expected_content_hash', 'content_hash')]:
            assert getattr(request, key) == asset[field], 'exact asset pin mismatch'
        assert digest(asset['path']) == asset['content_hash'], 'official PDF drift'
        return dict(path=asset['path'], content_length=Path(asset['path']).stat().st_size,
                    file_handle=Path(asset['path']).open('rb'))


def prepare_sources():
    plan, manifest = read(WORK / 'fixed20-plan.json'), read(WORK / 'b-candidate-manifest.json')
    assert digest(WORK / 'b-candidate-manifest.json') == plan['candidate_manifest_sha256']
    order = plan['ordered_instrument_ids']
    assert len(order) == len(set(order)) == 20
    assert order[:4] == ['300014.SZ', '002555.SZ', '601169.SH', '600755.SH']
    candidates = {c['instrument_id']: c for c in manifest['companies']}
    assets = {}
    with sqlite3.connect((REPO / 'data/research.db').as_uri() + '?mode=ro', uri=True) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        for code in order:
            c = candidates[code]
            row = db.execute('''SELECT e.*, b.canonical_path, b.content_length,
                b.integrity_status, v.version_available_at FROM effective_annual_reports e
                JOIN official_document_blobs b USING(content_hash)
                JOIN official_attachment_versions v USING(version_id)
                WHERE e.instrument_id=? AND e.fiscal_year=2025 AND e.visibility_state='production'
                AND e.document_family='annual_report' ''', (code,)).fetchall()
            assert len(row) == 1, 'ambiguous/missing official asset: ' + code
            a = dict(row[0])
            for key, value in c['formal_source'].items():
                if key in a:
                    assert a[key] == value, 'GR catalog drift: ' + code + ':' + key
            assert a['availability'] == 'local_valid' and a['integrity_status'] == 'valid'
            assert a['is_full_report'] and a['decision_state'] == 'current'
            assert a['published_at'][:10] <= plan['knowledge_cutoff']
            assert a['version_available_at'][:10] <= plan['knowledge_cutoff']
            assert digest(a['canonical_path']) == a['content_hash'] == c['pdf']['sha256']
            a.update(path=a.pop('canonical_path'), observation_version=a['version_id'],
                     is_correction=a['variant'] == 'correction')
            assets[code] = a
    save('source/assets.json', assets)
    save('source/cohort.json', dict(order=order, knowledge_cutoff=plan['knowledge_cutoff'],
         plan_sha256=digest(WORK / 'fixed20-plan.json'), manifest_sha256=digest(WORK / 'b-candidate-manifest.json')))
    save('receipts/prepared.json', dict(assets_verified=20, model_calls=0, network_calls=0,
         final_snapshot=False, pending='A freeze --cache-index; then final A grant for run'))


def snapshot():
    app = ROOT / 'app'
    app.mkdir()
    ignored = shutil.ignore_patterns('__pycache__', '*.pyc', '.git', 'node_modules')
    for path in REPO.iterdir():
        if path.is_file() and path.suffix == '.py':
            shutil.copy2(path, app / path.name)
        elif path.is_dir() and (path / '__init__.py').is_file():
            if path.name != 'tests':
                shutil.copytree(path, app / path.name, ignore=ignored)
    shutil.copytree(REPO / 'config', app / 'config', ignore=shutil.ignore_patterns('runtime_evidence'))
    shutil.copy2(REPO / '.env', app / '.env')
    os.chmod(app / '.env', 0o600)
    # Only the private copy changes. Every configured DB path stays under this root.
    def private(value):
        if isinstance(value, dict):
            for key, item in value.items():
                if key.endswith('db_path'):
                    value[key] = str(ROOT / 'db' / (key + '.sqlite3'))
                elif key == 'attach_quotes_db':
                    value[key] = False
                else:
                    private(item)
        elif isinstance(value, list):
            for item in value:
                private(item)
    for path in (app / 'config').glob('*.json'):
        value = read(path)
        private(value)
        path.write_text(json.dumps(value, ensure_ascii=False, indent=2))


def bind_cache(path):
    index, cohort, assets = read(path), read(ROOT / 'source/cohort.json'), read(ROOT / 'source/assets.json')
    assert index['schema_version'] == 'fixed20_native_cache_index.v1'
    assert index['ordered_instrument_ids'] == cohort['order']
    assert index['plan_sha256'] == cohort['plan_sha256'] and index['manifest_sha256'] == cohort['manifest_sha256']
    assert len(index['reports']) == index['counts']['ready'] == 20
    entries = {}
    for row in index['reports']:
        code = row['instrument_id']
        assert row['status'] == 'ready' and row['source_sha256'] == assets[code]['content_hash']
        assert row['source_asset_id'] == assets[code]['asset_id'] and row['source_attachment_id'] == assets[code]['attachment_id']
        assert row['source_pdf'] == assets[code]['path']
        assert digest(row['cache_path']) == row['cache_file_sha256']
        entries[code] = dict(content_hash=row['source_sha256'], artifact_path=row['cache_path'],
            artifact_sha256=row['cache_file_sha256'], owner_version=row['owner_version'], parameter_hash=row['parameter_hash'])
    assert set(entries) == set(assets)
    binding = dict(assets=entries, source_index=str(path.resolve()), source_index_sha256=digest(path),
                   native_empty_pages=index['counts']['native_empty_pages'])
    if (ROOT / 'source/cache-index.json').exists():
        assert read(ROOT / 'source/cache-index.json') == binding, 'cache binding changed'
    else:
        save('source/cache-index.json', binding)
    return binding


def dependencies(frozen):
    app = ROOT / 'app' if frozen else REPO
    if frozen:
        sys.path[:] = [p for p in sys.path if not Path(p or '.').resolve().is_relative_to(REPO)
                       or Path(p or '.').resolve().is_relative_to(ROOT)]
    sys.path.insert(0, str(app))
    os.chdir(app)
    from utils.config_manager import UnifiedConfigManager, ResearchConfig, ResearchStorageConfig
    from research.storage import ResearchStorageManager
    from research.company_profile.operations import OfficialAnnualReportPageSource
    from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactStore, BusinessProfilePdfArtifactExtractor
    from research.business_profile_async_production import BusinessProfileWorkRepository
    configuration = UnifiedConfigManager(str(app / 'config')).get_llm_config()
    storage_config = ResearchStorageConfig(**{k: str(ROOT / 'db' / (k + '.sqlite3'))
        for k in ('db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path', 'quotes_db_path')},
        attach_quotes_db=False)
    storage = ResearchStorageManager(ResearchConfig(storage=storage_config))
    storage.initialize()
    assets = FrozenAssets(read(ROOT / 'source/assets.json'))
    page_source = None
    if (ROOT / 'source/cache-index.json').exists():
        index = read(ROOT / 'source/cache-index.json')['assets']
        extractor = BusinessProfilePdfArtifactExtractor()
        for entry in index.values():
            assert entry['owner_version'] == extractor.extractor_version
            assert entry['parameter_hash'] == extractor._parameter_hash((), ocr_mode='none', recovery_policy='native_first')
        class ReadOnlyStore(BusinessProfilePdfArtifactStore):
            def artifact_path(self, source_pdf_path, *, source_content_hash, **kwargs):
                return Path(next(v['artifact_path'] for v in index.values()
                                 if v['content_hash'] == source_content_hash))
            def write(self, *args, **kwargs):
                raise PermissionError('native cache is read-only; no implicit reparsing')
        page_source = OfficialAnnualReportPageSource(BusinessProfileWorkRepository(storage,
            checkpoint_root=ROOT / 'checkpoints', shared_asset_access=assets), artifact_store=ReadOnlyStore())
    return dict(storage=storage, shared_asset_access=assets, llm_config=configuration, page_source=page_source)


def make_policy(config):
    from research.company_profile.task_entry import logical_route_snapshot
    from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy
    from research.company_profile.workpaper_llm import CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION
    cohort, assets = read(ROOT / 'source/cohort.json'), read(ROOT / 'source/assets.json')
    template = dict(schema_version='company_profile_task_plan.v2', run_id='6gs-fixed20-template',
        authorization_status='authorized', approval_reference='6.GS user progression; A grant required by runner',
        action='first_read', instrument_ids=cohort['order'], knowledge_cutoff=cohort['knowledge_cutoff'],
        document_versions={c: a['content_hash'] for c, a in assets.items()}, output_root=str(ROOT / 'output'),
        checkpoint_root=str(ROOT / 'checkpoints'), budget=BUDGET, subject_scope_limits=True,
        section_guide_version=CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION,
        extract=logical_route_snapshot(config, 'semantic_extraction', member_timeout_envelope=True),
        review=logical_route_snapshot(config, 'workpaper_review', member_timeout_envelope=True))
    return CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps(dict(
        schema_version='company_profile_http_task_policy.v1', policy_id='6gs-fixed20-20261203',
        allowed_actions=['run'], max_submissions=20, template=template)))


def resume_empty_freeze(policy):
    """Retain an unused dry installation; let the original owner pin the snapshot."""
    from contextlib import ExitStack
    from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy, _file_lock, _pin
    assert not any((ROOT / p).exists() for p in ('seal.json', 'receipts/run-started.json',
        'receipts/a-grant.json', 'receipts/network-preflight.json')), 'only an unsent, unsealed freeze may resume'
    assert not list((ROOT / 'checkpoints/executions').glob('*/started.json'))
    diagnostic = ROOT / 'receipts/freeze-rejection-diagnosis.json'
    if diagnostic.exists():
        assert {str(p.relative_to(ROOT / 'app')): digest(p) for p in (ROOT / 'app').rglob('*')
                if p.is_file()} == read(diagnostic)['app_files'], 'existing app snapshot changed'
    pins = [ROOT / 'output/.http-profile-policy.json', ROOT / 'checkpoints/.http-profile-policy.json']
    ledger = ROOT / 'checkpoints/http_tasks'
    with ExitStack() as locks:
        for base in sorted({policy.output_root, policy.checkpoint_root}):
            locks.enter_context(_file_lock(base / '.http-profile-install.lock'))
        with sqlite3.connect((ledger / 'tasks.sqlite3').as_uri() + '?mode=ro', uri=True) as db:
            assert db.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] == 0, 'HTTP submissions already exist'
        with sqlite3.connect((ROOT / 'db/db_path.sqlite3').as_uri() + '?mode=ro', uri=True) as db:
            assert db.execute('SELECT COUNT(*) FROM business_profile_work_items').fetchone()[0] == 0
        assert not [p for p in (ROOT / 'output').rglob('*.json') if p != pins[0]], 'saved business output exists'
        saved = [read(p) for p in pins]
        if saved == [_pin(policy)] * 2:
            return  # A may finish sealing after the offline check-only continuation.
        candidate = CompanyProfileHttpTaskPolicy.model_validate_json((ROOT / 'candidate-policy.json').read_text())
        assert saved == [_pin(candidate)] * 2, 'only this root\'s unused candidate installation can be retained'
        retained = ROOT / 'receipts/unused-dry-install'
        retained.mkdir(exist_ok=False)
        save('receipts/empty-install-continuation.json', dict(prior_pins=saved,
             old_policy_sha256=candidate.sha256, frozen_policy_sha256=policy.sha256,
             prior_ledger_sha256=digest(ledger / 'tasks.sqlite3'), submissions=0, business_work_items=0,
             retained_at=str(retained), app_reused=True, network_calls=0, model_calls=0))
        for label, path in zip(('output-pin.json', 'checkpoint-pin.json'), pins):
            path.rename(retained / label)
        ledger.rename(retained / 'http_tasks')


async def http_session(dep, policy, live=False, receipt='freeze-readiness'):
    import httpx
    from fastapi import FastAPI, Header, Request
    from api import company_profile_routes as routes
    from research.company_profile.http_tasks import CompanyProfileHttpTasks, CompanyProfileHttpTaskRequest
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    from research.company_profile.operations import execute_published_task
    for asset in dep['shared_asset_access'].assets.values():
        register_business_profile_shared_annual_report_asset(storage=dep['storage'], asset=asset)
    preview = await execute_published_task(action='preview', storage=dep['storage'],
        shared_asset_access=dep['shared_asset_access'], output_root=policy.output_root,
        checkpoint_root=policy.checkpoint_root, knowledge_cutoff=str(policy.template.knowledge_cutoff),
        instrument_ids=policy.template.instrument_ids)
    assert preview['eligible'] == 20 and set(preview['instrument_ids']) == set(policy.template.instrument_ids)
    service = CompanyProfileHttpTasks(policy, dependencies=lambda: dep)
    app, token = FastAPI(), secrets.token_urlsafe(32)
    os.environ['QUOTE_COMPANY_PROFILE_TASK_TOKEN'] = token
    async def tasks(request: Request, authorization: str | None = Header(default=None)):
        routes._require_task_credential(authorization)
        return service
    app.state.company_profile_http_tasks = service
    app.dependency_overrides[routes.annual_profile_tasks] = tasks
    app.dependency_overrides[routes.annual_profile_reader] = lambda: service.reader
    app.include_router(routes.router, prefix='/api/v1')
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://private',
                                 headers={'Authorization': 'Bearer ' + token}) as client:
        async def get(url):
            response = await client.get(url)
            assert response.status_code == 200, 'HTTP read rejected: ' + str(response.status_code)
            return response.json()
        try:
            window = await get(URL)
            assert window['policy_sha256'] == policy.sha256 and window['allowed_actions'] == ['run']
            assert window['instrument_ids'] == list(policy.template.instrument_ids)
            assert window['allowance']['per_task'] == {k: BUDGET[k] for k in ('seconds', 'tokens', 'physical_requests')}
            catalog = await get('/api/v1/research/company/annual-profiles')
            assert window['allowance']['accepted_submissions'] == 0
            for code in policy.template.instrument_ids:
                body = CompanyProfileHttpTaskRequest(request_id='6gs-fixed20-20261203-' + code,
                                                    action='run', instrument_ids=[code])
                bound = service._plan(body, 'profile-http-' + hashlib.sha256(body.request_id.encode()).hexdigest()[:32])
                assert bound.budget == policy.template.budget and bound.source_gap_follow_up
                assert bound.document_versions == {code: policy.template.document_versions[code]}
            if not live:
                receipt_path = 'receipts/' + receipt + '.json'
                if (ROOT / receipt_path).exists():
                    receipt_path = 'receipts/' + receipt + '-' + str(time.time_ns()) + '.json'
                save(receipt_path, dict(window=window, preview=preview, catalog=catalog,
                     plan_scope_budget_checked=20, model_calls=0, native_semantic_preflight=False,
                     cache_port_bound=dep['page_source'] is not None))
                return
            preflight(dep['llm_config'], policy)
            save('receipts/run-started.json', dict(policy_sha256=policy.sha256, wall_time=time.time()))
            started, previous_cause, submitted = time.monotonic(), None, []
            for code in policy.template.instrument_ids:
                if time.monotonic() - started >= 86400 or (ROOT / 'STOP').exists():
                    save('receipts/stopped.json', dict(reason='operator_stop' if (ROOT / 'STOP').exists() else 'dispatch_window_elapsed'))
                    break
                check_seal()
                response = await client.post(URL, json=dict(request_id='6gs-fixed20-20261203-' + code,
                                                           action='run', instrument_ids=[code]))
                assert response.status_code == 202, 'HTTP submit rejected: ' + str(response.status_code)
                task = response.json()
                submitted.append(code)
                save('receipts/http/' + code + '-submitted.json', task)
                phases = set()
                while True:
                    status = await get(task['status_url'])
                    phase = json.dumps(status['produced_readings'], sort_keys=True)
                    terminal = status['state'] not in {'queued', 'running'}
                    identity = 'terminal' if terminal else hashlib.sha256(phase.encode()).hexdigest()[:16]
                    if identity not in phases and (terminal or status['produced_readings']):
                        phases.add(identity)
                        save('receipts/http/' + code + '-' + identity + '.json',
                             dict(status=status, result=await get(task['result_url'])))
                    if terminal:
                        detail = await client.get('/api/v1/research/company/' + code + '/annual-profile')
                        save('receipts/http/' + code + '-detail.json', dict(status_code=detail.status_code, body=detail.json()))
                        break
                    await asyncio.sleep(1)
                cause = execution_cause(task['task_id']) if status['state'] == 'failed' else None
                if cause and cause == previous_cause:
                    save('receipts/stopped.json', dict(reason='two_consecutive_explicit_execution_causes', cause=cause))
                    break
                previous_cause = cause
            save('receipts/dispatched.json', dict(submitted=submitted,
                 unsubmitted=[c for c in policy.template.instrument_ids if c not in submitted]))
        finally:
            await service.close()


def preflight(config, policy):
    hosts, names = set(), set()
    for spec in (policy.template.extract, policy.template.review):
        for member in spec.members:
            profile = config.profiles[member.name]
            endpoint = urlsplit(profile.base_url)
            assert endpoint.scheme == 'https' and endpoint.port in (None, 443)
            assert os.environ.get(profile.api_key_env, '').strip(), 'missing member credential'
            hosts.add(endpoint.hostname)
            names.add(member.name)
    assert len(hosts) == 3, 'expected exactly three frozen permitted supplier hosts'
    for host in sorted(hosts):
        socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        with socket.create_connection((host, 443), timeout=15) as connection:
            with ssl.create_default_context().wrap_socket(connection, server_hostname=host):
                pass
    save('receipts/network-preflight.json', dict(hosts=sorted(hosts), credential_members_nonempty=sorted(names),
         dns_tls='passed_in_run_process', model_calls=0))


def execution_cause(task_id):
    codes = set()
    def visit(node):
        if isinstance(node, dict):
            for key, value in node.items():
                if key in {'error_type', 'error_code', 'failure_code'} and isinstance(value, str):
                    if value and value not in {'task_execution_failed', 'task_execution_incomplete'}:
                        codes.add(value)
                elif key in {'first_read', 'review_batch', 'source_gap_follow_up', 'items'}:
                    visit(value)
        elif isinstance(node, list):
            for item in node:
                visit(item)
    run = ROOT / 'checkpoints/executions' / task_id
    if (run / 'result.json').exists():
        visit(read(run / 'result.json'))  # Never classify recovered wire errors as the terminal cause.
    return sorted(codes) or None


def check_seal():
    seal = read(ROOT / 'seal.json')
    for name, expected in seal['files'].items():
        assert digest(ROOT / name) == expected, 'sealed input drift: ' + name
    for value in seal['external_files']:
        assert digest(value['path']) == value['sha256'], 'external input drift'
    return seal


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['prepare', 'dry-run', 'freeze', 'run', 'collect'])
    parser.add_argument('--cache-index', type=Path)
    parser.add_argument('--grant', type=Path)
    parser.add_argument('--resume', action='store_true', help='reuse the existing unsent, unsealed app snapshot')
    parser.add_argument('--check-only', action='store_true', help='verify freeze continuation without sealing')
    args = parser.parse_args()
    global NETWORK
    NETWORK = False
    assert not args.resume or args.command == 'freeze'
    assert not args.check_only or (args.command == 'freeze' and args.resume)
    assert ROOT.parent == BAK and os.path.ismount(BAK) and os.access(ROOT, os.W_OK)
    os.umask(0o077)
    for name in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'):
        assert os.environ.get(name) == str(BAK), 'source scripts/quote_dev_env.sh first'
    for name in ('tmp', 'db', 'output', 'checkpoints', 'logs', 'cache'):
        (ROOT / name).mkdir(exist_ok=True)
    tempfile.tempdir = str(ROOT / 'tmp')
    for name in ('XDG_CACHE_HOME', 'PIP_CACHE_DIR', 'RUFF_CACHE_DIR', 'MPLCONFIGDIR'):
        os.environ[name] = str(ROOT / 'cache')
    os.environ['QUOTE_DEV_LOG_DIR'] = str(ROOT / 'logs')
    sys.dont_write_bytecode = True
    sys.addaudithook(guard)
    command_lock = (ROOT / 'operator.lock').open('a')
    fcntl.flock(command_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    asyncio.set_event_loop_policy(PulsePolicy())
    if args.command == 'prepare':
        prepare_sources()
        return
    if args.command == 'dry-run':
        if args.cache_index:
            bind_cache(args.cache_index)
        dep = dependencies(False)
        policy = make_policy(dep['llm_config'])
        if not (ROOT / 'candidate-policy.json').exists():
            save('candidate-policy.json', policy.model_dump(mode='json'))
        asyncio.run(http_session(dep, policy, receipt='dry-readiness'))
        print(json.dumps(dict(command=args.command, root=str(ROOT), status='completed', model_calls=0)))
        return
    if args.command == 'collect':
        save('receipts/collection.json', {str(p.relative_to(ROOT)): digest(p)
            for folder in ('output', 'checkpoints', 'receipts/http')
            for p in (ROOT / folder).rglob('*') if p.is_file() and not p.name.endswith('.lock')})
        return
    if args.command == 'freeze':
        assert (ROOT / 'receipts/dry-readiness.json').exists(), 'offline readiness required before final snapshot'
        assert args.cache_index and not (ROOT / 'seal.json').exists(), 'freeze requires an unsealed root'
        index, assets = bind_cache(args.cache_index), read(ROOT / 'source/assets.json')
        if args.resume:
            assert (ROOT / 'app').is_dir() and (ROOT / 'policy.json').is_file()
        else:
            assert not (ROOT / 'app').exists(), 'existing app requires an explicit --resume'
            snapshot()
    else:
        seal = check_seal()
        assert args.grant and not (ROOT / 'receipts/run-started.json').exists(), 'run is never reopened'
        grant = read(args.grant)  # Attestation metadata ONLY. No reference file is opened.
        assert set(grant) == {'owner', 'authorized', 'approved_tool_environment', 'seal_sha256',
                              'cohort_id', 'all20_reference_freeze'}, 'grant must contain metadata only'
        assert grant['owner'] == 'A' and grant['authorized'] is True and grant['approved_tool_environment'] is True
        assert grant['seal_sha256'] == digest(ROOT / 'seal.json')
        assert grant['cohort_id'] == 'source-follow-up-fixed20-20261203'
        assets = read(ROOT / 'source/assets.json')
        assert set(grant['all20_reference_freeze']) == set(assets)
        for code, entry in grant['all20_reference_freeze'].items():
            assert set(entry) == {'document_version', 'reference_sha256'}
            assert entry['document_version'] == assets[code]['content_hash']
            assert len(entry['reference_sha256']) == 64 and set(entry['reference_sha256']) <= set('0123456789abcdef')
            assert entry['reference_sha256'] != '0' * 64, 'reference placeholder is not a freeze'
        SEALED.update((ROOT / name).resolve() for name in seal['files'])
        SEALED.add(ROOT / 'seal.json')
        save('receipts/a-grant.json', grant)
    dep = dependencies(True)
    policy = make_policy(dep['llm_config'])
    if args.command == 'freeze':
        if (ROOT / 'policy.json').exists():
            assert read(ROOT / 'policy.json') == policy.model_dump(mode='json'), 'frozen policy changed'
        else:
            save('policy.json', policy.model_dump(mode='json'))
        if args.resume:
            resume_empty_freeze(policy)
    else:
        from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy
        assert policy.sha256 == CompanyProfileHttpTaskPolicy.model_validate_json((ROOT / 'policy.json').read_text()).sha256
        from utils.llm import load_project_environment
        load_project_environment(ROOT / 'app')
        NETWORK = True
    asyncio.run(http_session(dep, policy, live=args.command == 'run'))
    if args.check_only:
        print(json.dumps(dict(command='freeze', status='offline_checks_passed_unsealed', app_reused=True)))
        return
    if args.command == 'freeze':
        files = [p for folder in ('app', 'source') for p in (ROOT / folder).rglob('*') if p.is_file()]
        files += [ROOT / 'runner.py', ROOT / 'policy.json']
        external = [{'path': e['artifact_path'], 'sha256': e['artifact_sha256']} for e in index['assets'].values()]
        external += [{'path': index['source_index'], 'sha256': index['source_index_sha256']}]
        external += [{'path': a['path'], 'sha256': a['content_hash']} for a in assets.values()]
        save('seal.json', dict(files={str(p.relative_to(ROOT)): digest(p) for p in files}, external_files=external))
    print(json.dumps(dict(command=args.command, root=str(ROOT), status='completed')))


if __name__ == '__main__':
    try:
        if not __debug__:
            raise RuntimeError('optimized Python is not supported; validation assertions are required')
        main()
    except Exception as exc:
        logging.error('private runner stopped: %s', type(exc).__name__)
        if ROOT.is_dir():
            save('receipts/error-' + str(time.time_ns()) + '.json', dict(error_type=type(exc).__name__,
                 phase='business' if (ROOT / 'receipts/run-started.json').exists() else 'pre_send',
                 command=sys.argv[1:2], code=getattr(exc, 'code', None), status=getattr(exc, 'status', None)))
        raise SystemExit(1)  # Never print credential-bearing provider/config exceptions.
