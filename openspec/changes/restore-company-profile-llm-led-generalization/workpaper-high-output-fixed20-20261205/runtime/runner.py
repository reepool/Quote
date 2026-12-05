#!/usr/bin/env python3
"""6.GU B2: GT ordinary HTTP adapter, private snapshot and metadata-only source/grant binding."""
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
B1 = BAK / 'company-profile-6gu-b-20261205'
GT_ARCHIVE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-two-report-20261204/original-evidence.tar.gz'
DISPATCH_SECONDS, TOTAL_SECONDS = 86400, 104400
CODES = ()
COHORT = 'high-output-fixed20-20261205'
REQUESTS = {c: COHORT + '-' + c for c in CODES}
CARD = ROOT / 'contract.json'
NETWORK = False
URL = '/api/v1/research/company/annual-profile-tasks'
BUDGET = dict(seconds=18000, tokens=5000000, physical_requests=32, recoveries=12,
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


def prepare_sources(manifest_path):
    """Import B1 metadata only; never inspect references or old semantic answers."""
    import re
    manifest_path = Path(manifest_path).resolve()
    assert (manifest_path.is_relative_to(B1) or manifest_path.is_relative_to(ROOT)) and manifest_path.suffix == '.json'
    manifest = read(manifest_path)
    assert set(manifest) == {'schema_version', 'cohort_id', 'assets', 'cohort', 'cache_index'}
    assert manifest['schema_version'] == 'company_profile_6gu_source_manifest.v1'
    assert manifest['cohort_id'] == COHORT
    imported = {}
    for key in ('assets', 'cohort', 'cache_index'):
        descriptor = manifest[key]
        assert set(descriptor) == {'path', 'sha256'}
        path = Path(descriptor['path']).resolve()
        assert path.is_relative_to(B1) and path.suffix == '.json'
        assert digest(path) == descriptor['sha256']
        imported[key] = read(path)
    cohort, assets, index = imported['cohort'], imported['assets'], imported['cache_index']
    # Accept B1's existing source-only metadata vocabulary; never retain reference pointers.
    if 'groups' in cohort:
        from collections import Counter
        rows = cohort['companies']
        assert dict(Counter(row['group'] for row in rows)) == cohort['groups']
        cohort = dict(order=cohort['order'], knowledge_cutoff=cohort['knowledge_cutoff'],
            strata_counts=cohort['groups'], reused_unsubmitted=cohort['reused_instrument_ids'],
            new_replacements=cohort['new_instrument_ids'],
            companies=[{key: row[key] for key in ('instrument_id', 'name', 'group', 'exchange')}
                       for row in rows])
    assert set(cohort) <= {'order', 'knowledge_cutoff', 'strata_counts', 'reused_unsubmitted',
                           'new_replacements', 'companies'}
    order = cohort['order']
    assert len(order) == len(set(order)) == 20
    assert all(re.fullmatch(r'\d{6}\.(SH|SZ|BJ)', code) for code in order)
    assert set(assets) == set(index['assets']) == set(order)
    assert sorted(cohort['strata_counts'].values()) == [4, 4, 6, 6]
    assert len(cohort['strata_counts']) == 4
    assert len(set(cohort['reused_unsubmitted'])) == 15
    assert len(set(cohort['new_replacements'])) == 5
    assert not set(cohort['reused_unsubmitted']).intersection(cohort['new_replacements'])
    assert set(cohort['reused_unsubmitted'] + cohort['new_replacements']) == set(order)
    cutoff = cohort['knowledge_cutoff']
    assert re.fullmatch(r'\d{4}-\d{2}-\d{2}', cutoff)
    for code in order:
        a, entry = assets[code], index['assets'][code]
        assert a['instrument_id'] == code and a['fiscal_year'] == 2025
        assert a['availability'] == 'local_valid' and a['integrity_status'] == 'valid'
        assert a['is_full_report'] and a['decision_state'] == 'current'
        assert a['document_family'] == 'annual_report'
        assert max(a['published_at'][:10], a['version_available_at'][:10]) <= cutoff
        assert a['observation_version'] == a['version_id']
        assert Path(a['path']).suffix.lower() == '.pdf'
        assert digest(a['path']) == a['content_hash'] == entry['content_hash']
        assert digest(entry['artifact_path']) == entry['artifact_sha256']
    # Only the source-only metadata copies enter the immutable snapshot.
    for name, value in [('assets.json', assets), ('cohort.json', cohort),
                        ('cache-index.json', dict(assets=index['assets'],
                         source_index=str(manifest_path), source_index_sha256=digest(manifest_path))),
                        ('source-manifest.json', manifest)]:
        save('source/' + name, value)
    save('source/inputs.json', dict(manifest_path=str(manifest_path),
         manifest_sha256=digest(manifest_path), card_sha256=digest(CARD),
         source_only=True, references_opened=False, old_answers_opened=False))


def load_cohort():
    global CODES, REQUESTS
    CODES = tuple(read(ROOT / 'source/cohort.json')['order'])
    assert len(CODES) == len(set(CODES)) == 20
    REQUESTS = {code: COHORT + '-' + code for code in CODES}

def source_files():
    """The existing snapshot's Python modules and config only; no tests, data or old workpapers."""
    ignored = {'__pycache__', '.git', 'node_modules', 'runtime_evidence'}
    files = [p for p in REPO.iterdir() if p.is_file() and p.suffix == '.py']
    for folder in REPO.iterdir():
        if folder.is_dir() and (folder / '__init__.py').is_file() and folder.name != 'tests':
            files.extend(p for p in folder.rglob('*') if p.is_file() and
                         not ignored.intersection(p.parts) and p.suffix != '.pyc')
    files.extend(p for p in (REPO / 'config').rglob('*') if p.is_file() and
                 not ignored.intersection(p.parts) and p.suffix != '.pyc')
    return {str(p.relative_to(REPO)): digest(p) for p in sorted(files)
            if p.name != '.env' and p.suffix not in {'.db', '.sqlite3', '.sqlite', '.log'}
            and 'tests' not in p.relative_to(REPO).parts}


def check_prepared_source():
    assert source_files() == read(ROOT / 'source/code-inputs.json'), 'source/config changed since B verification'


def environment_snapshot(config, *, freezing=False):
    """No sandbox environment freeze. Attest hashes only immediately before approved run."""
    assert not freezing, 'offline environment must not be presented as final runtime environment'
    names = {'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'NO_PROXY',
             'http_proxy', 'https_proxy', 'all_proxy', 'no_proxy',
             'SSL_CERT_FILE', 'SSL_CERT_DIR', 'REQUESTS_CA_BUNDLE', 'CURL_CA_BUNDLE'}
    for logical in ('semantic_extraction', 'workpaper_review'):
        names.update(p.api_key_env for p in config.concrete_profiles_for(logical) if p.enabled)
    # Values stay in the process; only salted digests attest the actual sending environment.
    salt = secrets.token_bytes(32)
    save('receipts/runtime-environment.json', dict(
        phase='approved_sending_process', network_environment_id=NETWORK_ENVIRONMENT,
        variables={name: dict(present=bool(os.environ.get(name)),
            salted_sha256=hashlib.sha256(salt + os.environ.get(name, '').encode()).hexdigest())
            for name in sorted(names)}, values_persisted=False, model_calls=0))

def snapshot():
    """Freeze current executable source bytes, including the two preexisting dirty files; no env/data."""
    app = ROOT / 'app'
    assert not app.exists(), 'snapshot already exists; do not overwrite'
    files = source_files()
    app.mkdir()
    for name in files:
        source = REPO / name
        target = app / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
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
    rewritten = []
    for path in (app / 'config').glob('*.json'):
        value = read(path)
        original = json.dumps(value, sort_keys=True)
        private(value)
        if json.dumps(value, sort_keys=True) != original:
            path.write_text(json.dumps(value, ensure_ascii=False, indent=2))
            rewritten.append(str(path.relative_to(app)))
    assert not (app / '.env').exists()
    save('source/code-inputs.json', files)
    hashes = {str(p.relative_to(app)): digest(p) for p in app.rglob('*') if p.is_file()}
    save('source/snapshot-files.json', hashes)
    save('receipts/snapshot.json', dict(source_files=len(files), private_config_rewrites=rewritten,
         env_copied=False, source_reference_copied=False, old_model_answers_copied=False,
         model_calls=0, network_calls=0, final_runtime_environment_checked=False,
         dirty_frozen={name: hashes[name] for name in (
             'research/company_profile/core_evidence_selection.py',
             'research/company_profile/core_skeleton.py')}))

def bind_cache(path=None):
    binding = read(ROOT / 'source/cache-index.json')
    assert set(binding['assets']) == set(CODES)
    assets = read(ROOT / 'source/assets.json')
    assert tuple(read(ROOT / 'source/cohort.json')['order']) == CODES
    for code, entry in binding['assets'].items():
        assert entry['content_hash'] == assets[code]['content_hash']
        assert digest(entry['artifact_path']) == entry['artifact_sha256']
        assert digest(assets[code]['path']) == assets[code]['content_hash']
    assert digest(binding['source_index']) == binding['source_index_sha256']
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
    for logical in ('semantic_extraction', 'workpaper_review'):
        for profile in config.concrete_profiles_for(logical):
            if profile.enabled:
                assert profile.max_output_tokens_cap == 65536
                assert profile.reasoning_effort in {'high', 'xhigh'} and profile.disable_thinking is not True
    cohort, assets = read(ROOT / 'source/cohort.json'), read(ROOT / 'source/assets.json')
    template = dict(schema_version='company_profile_task_plan.v2', run_id='6gu-high-output-fixed20-template',
        authorization_status='authorized', approval_reference='6.GU fixed20 offline installation only; final authorized A metadata grant required for any live send',
        action='first_read', instrument_ids=cohort['order'], knowledge_cutoff=cohort['knowledge_cutoff'],
        document_versions={c: a['content_hash'] for c, a in assets.items()}, output_root=str(ROOT / 'output'),
        checkpoint_root=str(ROOT / 'checkpoints'), budget=BUDGET, subject_scope_limits=True, high_output_compact_mode=True,
        section_guide_version=CORE_SOURCE_PAIRING_SECTION_GUIDE_VERSION,
        extract=logical_route_snapshot(config, 'semantic_extraction', member_timeout_envelope=True),
        review=logical_route_snapshot(config, 'workpaper_review', member_timeout_envelope=True))
    return CompanyProfileHttpTaskPolicy.model_validate_json(json.dumps(dict(
        schema_version='company_profile_http_task_policy.v1', policy_id=COHORT,
        allowed_actions=['run'], max_submissions=20, template=template)))


def plans_checked(policy):
    """Call the actual HTTP _plan without installing an HTTP window or invoking semantics."""
    from research.company_profile.http_tasks import CompanyProfileHttpTasks, CompanyProfileHttpTaskRequest
    assert policy.template.high_output_compact_mode and not policy.template.source_gap_follow_up
    adapter = object.__new__(CompanyProfileHttpTasks)
    adapter.policy = policy
    plans = {}
    for code in CODES:
        request = CompanyProfileHttpTaskRequest(request_id=REQUESTS[code], action='run', instrument_ids=[code])
        task_id = 'profile-http-' + hashlib.sha256(request.request_id.encode()).hexdigest()[:32]
        plan = adapter._plan(request, task_id)
        assert plan.high_output_compact_mode is True and plan.source_gap_follow_up is True
        assert plan.budget == policy.template.budget
        assert plan.instrument_ids == (code,) and plan.document_versions == {code: policy.template.document_versions[code]}
        plans[code] = plan.model_dump(mode='json')
    return plans


def assert_empty():
    assert not list((ROOT / 'checkpoints').rglob('started.json')), 'business already started'
    assert not list((ROOT / 'output').rglob('*.json')), 'business output or an HTTP window already installed'
    with sqlite3.connect((ROOT / 'db/db_path.sqlite3').as_uri() + '?mode=ro', uri=True) as db:
        assert db.execute('SELECT COUNT(*) FROM business_profile_work_items').fetchone()[0] == 0


def assert_unsent_installation():
    assert not (ROOT / 'receipts/run-started.json').exists()
    assert not list((ROOT / 'checkpoints').rglob('started.json'))
    ledger = ROOT / 'checkpoints/http_tasks/tasks.sqlite3'
    if ledger.exists():
        with sqlite3.connect(ledger.as_uri() + '?mode=ro', uri=True) as db:
            assert db.execute('SELECT COUNT(*) FROM tasks').fetchone()[0] == 0
    assert not [p for p in (ROOT / 'output').rglob('*.json') if p.name != '.http-profile-policy.json']
    with sqlite3.connect((ROOT / 'db/db_path.sqlite3').as_uri() + '?mode=ro', uri=True) as db:
        assert db.execute('SELECT COUNT(*) FROM business_profile_work_items').fetchone()[0] == 0


def validate_grant(grant, environment_id):
    """Metadata hashes only. This does not open A's independent source reference."""
    assert set(grant) == {'owner', 'authorized', 'seal_sha256', 'cohort_id', 'approved_tool_environment',
                          'reference_freeze', 'attestation'}, 'grant schema forbids source answers or extra keys'
    assert grant['owner'] == 'A' and grant['authorized'] is True and grant['cohort_id'] == COHORT
    assert grant['seal_sha256'] == digest(ROOT / 'seal.json')
    env = grant['approved_tool_environment']
    assert set(env) == {'tool', 'environment_id', 'permission_mode'}
    assert env['tool'] == 'functions.exec_command' and env['permission_mode'] == 'require_escalated'
    assert environment_id and env['environment_id'] == environment_id
    assert set(grant['reference_freeze']) == set(CODES)
    attestation = grant['attestation']
    assert set(attestation) == {'snapshot_sha256', 'config_sha256', 'source_manifest_sha256', 'runner_sha256'}
    assert attestation == attestation_hashes(), 'code/config/source attestation mismatch'
    assets = read(ROOT / 'source/assets.json')
    for code, row in grant['reference_freeze'].items():
        assert set(row) == {'document_version', 'reference_sha256'}
        assert row['document_version'] == assets[code]['content_hash']
        value = row['reference_sha256']
        assert isinstance(value, str) and len(value) == 64 and set(value) <= set('0123456789abcdef')
        assert value != '0' * 64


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
    assert preview['eligible'] == len(CODES) and set(preview['instrument_ids']) == set(policy.template.instrument_ids)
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
                body = CompanyProfileHttpTaskRequest(request_id=REQUESTS[code],
                                                    action='run', instrument_ids=[code])
                bound = service._plan(body, 'profile-http-' + hashlib.sha256(body.request_id.encode()).hexdigest()[:32])
                assert bound.budget == policy.template.budget and bound.source_gap_follow_up and bound.high_output_compact_mode
                assert bound.document_versions == {code: policy.template.document_versions[code]}
            if not live:
                receipt_path = 'receipts/' + receipt + '.json'
                if (ROOT / receipt_path).exists():
                    receipt_path = 'receipts/' + receipt + '-' + str(time.time_ns()) + '.json'
                save(receipt_path, dict(window=window, preview=preview, catalog=catalog,
                     plans=plans_checked(policy), source_gap_follow_up=True,
                     dual_pools=dict(extract=policy.template.extract.model_dump(mode='json'),
                                     review=policy.template.review.model_dump(mode='json')),
                     plan_scope_budget_checked=len(CODES), high_output_compact_mode=True, model_calls=0, native_semantic_preflight=False,
                     cache_port_bound=dep['page_source'] is not None))
                return
            preflight(dep['llm_config'], policy)
            assert time.monotonic() - RUN_STARTED <= 600, 'preparation exceeded 600 seconds'
            save('receipts/run-started.json', dict(policy_sha256=policy.sha256, wall_time=time.time()))
            started, previous_cause, submitted = time.monotonic(), None, []
            unrecoverable_companies = 0
            for code in policy.template.instrument_ids:
                if time.monotonic() - RUN_STARTED >= DISPATCH_SECONDS or (ROOT / 'STOP').exists():
                    save('receipts/stopped.json', dict(reason='operator_stop' if (ROOT / 'STOP').exists() else 'dispatch_window_elapsed'))
                    break
                check_seal()
                response = await client.post(URL, json=dict(request_id=REQUESTS[code],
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
                fatal = critical_execution_stop(task['task_id'], cause)
                if fatal:
                    save('receipts/stopped.json', dict(reason='authorization_or_source_scope_failure', cause=fatal))
                    break
                if cause and cause == previous_cause:
                    save('receipts/stopped.json', dict(reason='two_consecutive_explicit_execution_causes', cause=cause))
                    break
                previous_cause = cause
                # At two failed companies, even a perfect remaining 18 cannot reach 95% core.
                # This is only the impossibility upper bound, not a new semantic scoring system.
                if status['state'] in {'failed', 'cancelled', 'interrupted', 'paused'}:
                    unrecoverable_companies += 1
                if unrecoverable_companies >= 2:
                    save('receipts/stopped.json', dict(reason='core_quality_upper_bound_below_95_percent',
                         failed_companies=unrecoverable_companies, upper_bound=(20-unrecoverable_companies)/20))
                    break
            await verify_views(client, service)
            save('receipts/dispatched.json', dict(submitted=submitted,
                 unsubmitted=[c for c in policy.template.instrument_ids if c not in submitted]))
        finally:
            await service.close()


async def verify_views(client, service):
    from research.company_profile.reads import CompanyProfileReadService
    fresh = CompanyProfileReadService(output_root=service.policy.output_root)
    batch = await client.post('/api/v1/research/company/annual-profiles/query', json={'instrument_ids': list(CODES)})
    assert batch.status_code == 200
    assert batch.json() == fresh.research_profiles(CODES) == service.reader.research_profiles(CODES)
    queried = service.reader.query(CODES)
    assert queried == fresh.query(CODES)
    exported = fresh.export(CODES, export_directory=ROOT / 'delivery/export')
    save('receipts/view-consistency.json', dict(http_batch_equals_fresh_equals_reader=True,
         query_equals_fresh=True, export=exported, semantic_accuracy='not_assessed_by_B'))
    save('delivery/http-batch.json', batch.json())
    save('delivery/query.json', queried)


def preflight(config, policy):
    hosts, names = set(), set()
    assert NETWORK
    for spec in (policy.template.extract, policy.template.review):
        for member in spec.members:
            profile = config.profiles[member.name]
            assert profile.max_output_tokens_cap == 65536 and profile.reasoning_effort in {'high', 'xhigh'}
            assert profile.disable_thinking is not True
            endpoint = urlsplit(profile.base_url)
            assert endpoint.scheme == 'https' and endpoint.port in (None, 443)
            assert os.environ.get(profile.api_key_env, '').strip(), 'missing member credential'
            hosts.add(endpoint.hostname)
            names.add(member.name)
    assert hosts, 'no frozen permitted supplier hosts'
    for host in sorted(hosts):
        phase = 'dns'
        try:
            socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
            phase = 'tls'
            with socket.create_connection((host, 443), timeout=15) as connection:
                with ssl.create_default_context().wrap_socket(connection, server_hostname=host):
                    pass
        except Exception as exc:
            save('receipts/network-failed-' + str(time.time_ns()) + '.json', dict(
                 host=host, phase=phase, error_type=type(exc).__name__, business_marker=False,
                 network_environment_id=NETWORK_ENVIRONMENT, model_calls=0))
            raise
    save('receipts/network-preflight.json', dict(hosts=sorted(hosts), credential_members_nonempty=sorted(names),
         dns_tls='passed_in_run_process', network_environment_id=NETWORK_ENVIRONMENT, model_calls=0))


def execution_cause(task_id):
    codes = set()
    def visit(node):
        if isinstance(node, dict):
            for key, value in node.items():
                if key in {'error_type', 'error_code', 'failure_code'} and isinstance(value, str):
                    if value and value not in {'task_execution_failed', 'task_execution_incomplete'}:
                        codes.add(value)
                elif isinstance(value, (dict, list)):
                    visit(value)
        elif isinstance(node, list):
            for item in node:
                visit(item)
    run = ROOT / 'checkpoints/executions' / task_id
    if (run / 'result.json').exists():
        visit(read(run / 'result.json'))  # Never classify recovered wire errors as the terminal cause.
    return sorted(codes) or None


def critical_execution_stop(task_id, cause):
    critical = {'authentication_error', 'LlmAuthenticationError', 'PermissionError',
                'request_identity_mismatch', 'document_version_mismatch', 'source_scope_mismatch'}
    if critical.intersection(cause or ()):
        return sorted(critical.intersection(cause))
    for path in (ROOT / 'checkpoints/executions' / task_id / 'receipts').glob('*.json'):
        wire = read(path)
        if wire.get('status_code') in (401, 403):
            return ['provider_authentication_rejected']
    return None


def check_seal():
    seal = read(ROOT / 'seal.json')
    for name, expected in seal['files'].items():
        assert digest(ROOT / name) == expected, 'sealed input drift: ' + name
    for value in seal['external_files']:
        assert digest(value['path']) == value['sha256'], 'external input drift'
    return seal


def collect():
    """Inventory every original provider/writer/HTTP workpiece, excluding secrets and databases."""
    files, ledgers, generations, wires = {}, [], [], []
    def inspect(node, path):
        if isinstance(node, dict):
            for key, value in node.items():
                if key in {'reasoning_content', 'reasoning'} and isinstance(value, str) and value:
                    raise ValueError('protocol reasoning body persisted: ' + path)
                if key == 'type' and value in ('thinking', 'reasoning', 'thought') and node.get('text'):
                    raise ValueError('protocol thinking block persisted: ' + path)
                inspect(value, path)
        elif isinstance(node, list):
            for value in node:
                inspect(value, path)
    for folder in ('output', 'checkpoints', 'receipts/http', 'delivery'):
        for path in sorted((ROOT / folder).rglob('*')):
            if (not path.is_file() or path.name.endswith(('.lock', '.sqlite3', '.db', '-wal', '-shm', '-journal'))
                    or '.sqlite3-' in path.name or '.db-' in path.name or path.name == '.env'):
                continue
            name = str(path.relative_to(ROOT))
            files[name] = digest(path)
            if path.suffix == '.json':
                data = read(path)
                inspect(data, name)
                if path.name == 'budget.json':
                    ledgers.append(dict(path=name, summary={k: v for k, v in data.items() if k != 'attempts'}))
                if isinstance(data, dict) and 'workpaper' in data and isinstance(data['workpaper'], dict):
                    gen = data['workpaper'].get('generation') or {}
                    generations.append(dict(path=name, work_id=data.get('work_id'),
                        generation=gen, split=bool(gen.get('extraction_phases'))))
                if isinstance(data, dict) and 'request' in data and 'physical_timeout_seconds' in data:
                    request, response = data['request'], data.get('response') or {}
                    choices = response.get('choices') or []
                    visible = [c.get('message', {}).get('content') for c in choices]
                    usage = response.get('usage')
                    messages = request.get('messages') or []
                    try:
                        body = json.loads(messages[-1]['content'])
                    except (IndexError, KeyError, TypeError, ValueError):
                        body = {}
                    answers = []
                    for value in visible:
                        if not isinstance(value, str):
                            continue
                        stats = dict(bytes=len(value.encode()), characters=len(value),
                                     newlines=value.count('\n'), whitespace_characters=sum(c.isspace() for c in value))
                        try:
                            decoded = json.loads(value)
                        except ValueError:
                            stats['complete_json'] = False
                        else:
                            stats.update(complete_json=True, minified_bytes=len(json.dumps(
                                decoded, ensure_ascii=False, separators=(',', ':')).encode()))
                        answers.append(stats)
                    wires.append(dict(path=name, model=request.get('model'), reasoning_effort=request.get('reasoning_effort'),
                        requested_output=request.get('max_completion_tokens', request.get('max_tokens')),
                        physical_timeout_seconds=data['physical_timeout_seconds'], usage=usage,
                        finish_reasons=[c.get('finish_reason') for c in choices],
                        selected_source_characters=len(body.get('source_text', '')) if isinstance(body, dict) else None,
                        split_phase=body.get('split_extraction_phase') if isinstance(body, dict) else None,
                        visible_format=answers,
                        visible_answer_bytes=sum(len(v.encode()) for v in visible if isinstance(v, str)),
                        reasoning_diagnostics=response.get('reasoning_diagnostics'),
                        stream_summary=response.get('stream_summary')))
    save('receipts/collection-' + str(time.time_ns()) + '.json', dict(files=files,
         excluded=['app', 'environment', 'databases', 'caches', 'logs'],
         metadata_summary=dict(generations=generations, ledgers=ledgers, wire=wires,
             compression_measurement='wire bytes only; no single-variable causal claim',
             semantic_accuracy='not_assessed_by_B'), reasoning_protocol_scan='passed'))



def attestation_hashes():
    return dict(snapshot_sha256=digest(ROOT / 'source/snapshot-files.json'),
         config_sha256=hashlib.sha256(json.dumps(
             {str(p.relative_to(ROOT / 'app/config')): digest(p)
              for p in sorted((ROOT / 'app/config').rglob('*')) if p.is_file()},
             sort_keys=True).encode()).hexdigest(),
         source_manifest_sha256=digest(ROOT / 'source/source-manifest.json'),
         runner_sha256=digest(ROOT / 'runner.py'))


def check_snapshot():
    prior = read(ROOT / 'source/snapshot-files.json')
    assert prior == {str(p.relative_to(ROOT / 'app')): digest(p)
                     for p in (ROOT / 'app').rglob('*') if p.is_file()}, 'private snapshot drift'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['snapshot', 'prepare', 'verify', 'freeze', 'grant-check', 'run', 'collect'])
    parser.add_argument('--manifest', type=Path)
    parser.add_argument('--grant', type=Path)
    parser.add_argument('--network-environment', help='A-supplied approved sending exec environment identifier')
    args = parser.parse_args()
    global NETWORK, RUN_STARTED, NETWORK_ENVIRONMENT
    NETWORK, RUN_STARTED, NETWORK_ENVIRONMENT = False, time.monotonic(), args.network_environment
    assert ROOT == BAK / 'company-profile-6gu-b2-runtime-20261205'
    assert os.path.ismount(BAK) and os.access(ROOT, os.W_OK)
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
    if args.command == 'snapshot':
        snapshot()
        print(json.dumps(dict(command='snapshot', status='frozen_source_without_env', model_calls=0)))
        return
    if args.command == 'collect':
        collect()
        return
    if args.command == 'prepare':
        assert args.manifest, 'prepare requires B1 source-only --manifest'
        check_snapshot()
        prepare_sources(args.manifest)
        load_cohort()
        bind_cache()
        dep = dependencies(True)
        plans = plans_checked(make_policy(dep['llm_config']))
        assert_empty()
        save('receipts/prepared.json', dict(assets_verified=len(CODES), plans=plans,
             empty_private_db=True, model_calls=0, network_calls=0, references_opened=False,
             final_runtime_environment_checked=False))
        print(json.dumps(dict(command='prepare', status='offline_ready', model_calls=0)))
        return
    load_cohort()
    if args.command == 'grant-check':
        check_seal()
        assert args.grant and args.network_environment
        validate_grant(read(args.grant), args.network_environment)
        print(json.dumps(dict(command='grant-check', status='metadata_valid_only', model_calls=0, network_calls=0)))
        return
    if args.command in {'verify', 'freeze'}:
        check_snapshot()
        bind_cache()
        dep = dependencies(True)
        policy = make_policy(dep['llm_config'])
        plans_checked(policy)
        if args.command == 'verify':
            assert_unsent_installation()
            asyncio.run(http_session(dep, policy, receipt='verified-http-readiness'))
            print(json.dumps(dict(command='verify', status='offline_ready', model_calls=0, network_calls=0)))
            return
        assert (ROOT / 'receipts/prepared.json').exists()
        assert not (ROOT / 'seal.json').exists(), 'immutable seal already exists'
        assert_unsent_installation()
        save('policy.json', policy.model_dump(mode='json'))
        asyncio.run(http_session(dep, policy, receipt='frozen-http-readiness'))
        files = [p for folder in ('app', 'source', 'upstream') for p in (ROOT / folder).rglob('*') if p.is_file()]
        files += [ROOT / 'runner.py', ROOT / 'policy.json', CARD]
        index, assets = bind_cache(), read(ROOT / 'source/assets.json')
        external = [{'path': e['artifact_path'], 'sha256': e['artifact_sha256']} for e in index['assets'].values()]
        external += [{'path': a['path'], 'sha256': a['content_hash']} for a in assets.values()]
        external += [{'path': index['source_index'], 'sha256': index['source_index_sha256']}]
        external += [dict(path=row['path'], sha256=row['sha256'])
                     for row in read(ROOT / 'source/source-manifest.json').values()
                     if isinstance(row, dict) and set(row) == {'path', 'sha256'}]
        save('seal.json', dict(files={str(p.relative_to(ROOT)): digest(p) for p in files},
             external_files=external, policy_sha256=policy.sha256, request_ids=REQUESTS,
             attestation=attestation_hashes(),
             budgets=dict(per_company=BUDGET, dispatch_seconds=DISPATCH_SECONDS, tail_seconds=18000,
                  group_seconds=TOTAL_SECONDS, group_tokens=100000000, group_physical_requests=640,
                  group_recoveries=240, group_priced_cost_cny='400'),
             final_runtime_environment_checked=False, live_authorized=False))
        print(json.dumps(dict(command='freeze', status='offline_sealed_requires_A_grant',
                             seal_sha256=digest(ROOT / 'seal.json'), model_calls=0)))
        return
    seal = check_seal()
    assert args.grant and args.network_environment, 'run requires final A grant and approved exec environment ID'
    assert not (ROOT / 'receipts/run-started.json').exists(), 'run is never reopened'
    grant = read(args.grant)
    validate_grant(grant, args.network_environment)
    SEALED.update((ROOT / name).resolve() for name in seal['files'])
    SEALED.add(ROOT / 'seal.json')
    save('receipts/a-grant-' + str(time.time_ns()) + '.json', grant)
    dep = dependencies(True)
    policy = make_policy(dep['llm_config'])
    from research.company_profile.http_tasks import CompanyProfileHttpTaskPolicy
    assert policy.sha256 == CompanyProfileHttpTaskPolicy.model_validate_json((ROOT / 'policy.json').read_text()).sha256
    environment_snapshot(dep['llm_config'])
    NETWORK = True
    asyncio.run(http_session(dep, policy, live=True))
    print(json.dumps(dict(command='run', status='completed', root=str(ROOT))))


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

