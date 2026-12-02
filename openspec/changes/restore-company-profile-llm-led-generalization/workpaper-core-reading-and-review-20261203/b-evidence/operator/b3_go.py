"""Private 6.GO operator. Business work belongs to the unchanged task owner.

capture/check/seal/collect are offline. preflight/run are for A only, after
reviewing this preparation. Nothing in this file runs a task on import.
"""
from __future__ import annotations

import argparse
import ast
import asyncio
from copy import deepcopy
import hashlib
import inspect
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
BAK = REPO / 'data/QuoteBak'
SNAPSHOT = ROOT / 'snapshot'
CHANGE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization'
GM = CHANGE / 'workpaper-unified-research-entry-20261202'
SOURCE_FREEZE = CHANGE / 'workpaper-core-reading-and-review-20261203/a-source-freeze.json'
STOCKS = {'H601688': '601688.SH', 'G000750': '000750.SZ', 'M600977': '600977.SH'}
V9 = 'company_profile_section_guide.2026-12-03.core-source-pairing.v9'
V8 = 'company_profile_section_guide.2026-12-02.evidence-review.v8'
LIMITS = dict(seconds=6000.0, tokens=1000000, physical_requests=6, recoveries=3,
              max_per_logical_request=3, logical_seconds=2700.0,
              priced_cost_cny='5', billing_mode='development_unpriced')
MAIN_HASH = 'b1ccbbb42859ced6b3e216427249c1fea41eeece396e1f97acd17caa059d7542'
COMMAND = None


async def responsive(awaitable):
    loop = asyncio.get_running_loop()
    def pulse():
        if not loop.is_closed():
            loop.call_later(0.05, pulse)
    loop.call_later(0.05, pulse)
    return await awaitable


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def owned(path):
    path = Path(path).resolve()
    require(path.is_relative_to(ROOT), 'write escapes the private preparation root: ' + str(path))
    return path


def save(path, payload, *, exclusive=False):
    path = owned(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x' if exclusive else 'w', encoding='utf-8') as stream:
        json.dump(payload, stream, ensure_ascii=False, indent=2, default=str)
        stream.write('\n')


def guard(event, args):
    # These are operator isolation checks, not replacements for business checks.
    if event in {'socket.connect', 'socket.getaddrinfo', 'socket.bind'}:
        require(COMMAND in {'preflight', 'run', 'execute'}, 'network is disabled for this offline command')
    if event == 'open' and isinstance(args[0], (str, bytes, os.PathLike)):
        flags = args[2]
        if isinstance(flags, int) and flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            if os.fsdecode(args[0]) != '/dev/null':
                owned(os.fsdecode(args[0]))
    if event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.truncate'}:
        if isinstance(args[0], (str, bytes, os.PathLike)):
            owned(os.fsdecode(args[0]))
    if event in {'os.rename', 'os.link', 'os.symlink'}:
        owned(args[0])
        owned(args[1])
    if event == 'import' and str(args[0]).split('.')[0] == 'tests':
        raise RuntimeError('operator execution cannot import tests')


def initialize(command):
    global COMMAND
    COMMAND = command
    require(ROOT.parent == BAK and not ROOT.is_symlink(), 'unexpected private root')
    require(ROOT.stat().st_uid == os.getuid() and ROOT.stat().st_mode & 0o077 == 0,
            'private root must belong to this operator and be mode 0700')
    require(os.path.ismount(BAK) and os.access(BAK, os.W_OK), 'QuoteBak is unavailable')
    require(all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR')),
            'start with scripts/quote_dev_env.sh')
    os.umask(0o077)
    sys.dont_write_bytecode = True
    os.environ['QUOTE_DEV_LOG_DIR'] = str(ROOT / 'logs')
    for name in ('XDG_CACHE_HOME', 'MPLCONFIGDIR', 'NUMBA_CACHE_DIR'):
        os.environ[name] = str(ROOT / 'cache' / name.lower())
    import tempfile
    (ROOT / 'tmp').mkdir(exist_ok=True)
    tempfile.tempdir = str(ROOT / 'tmp')
    sys.addaudithook(guard)


def copy_checked(source, target):
    source, target = Path(source), owned(target)
    require(source.is_file() and not source.is_symlink(), 'snapshot input missing or symlinked')
    before = sha(source)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    require(sha(source) == sha(target) == before, 'source changed during snapshot capture')


def capture():
    require(not (ROOT / 'sealed.json').exists() and not (ROOT / 'group-started.json').exists(),
            'sealed or started preparation cannot be changed')
    require(not SNAPSHOT.exists(), 'snapshot exists; do not overwrite a captured preparation')
    freeze = read(SOURCE_FREEZE)
    require(freeze['task'] == '6.GO' and freeze['knowledge_cutoff'] == '2026-11-25', 'source freeze differs')
    require(freeze['main_path_content_sha256'] == MAIN_HASH and freeze['main_file_count'] == 555,
            'main protection baseline differs')
    # Copy only application code/configuration, never data, DBs, tests or answers.
    for directory in ('research', 'utils', 'api', 'database', 'data_sources', 'scheduler'):
        for source in sorted((REPO / directory).rglob('*.py')):
            if '__pycache__' not in source.parts:
                copy_checked(source, SNAPSHOT / source.relative_to(REPO))
    for name in ('data_manager.py', 'proxy_patch_bootstrap.py', 'instrument_master_delisting.py',
                 'instrument_master_governance.py'):
        copy_checked(REPO / name, SNAPSHOT / name)
    for source in sorted((REPO / 'config').rglob('*')):
        if source.is_file() and not source.name.endswith('.example'):
            copy_checked(source, SNAPSHOT / source.relative_to(REPO))
    copy_checked(REPO / '.env', SNAPSHOT / '.env')
    os.chmod(SNAPSHOT / '.env', 0o600)
    rows = read(GM / 'b-run-evidence/b-sources.json')
    assets = read(GM / 'b-run-evidence/b-assets.json')
    frozen = {r['instrument_id']: r for r in freeze['sources']}
    require(set(frozen) == set(STOCKS.values()) == set(assets), 'three-source scope differs')
    public = []
    for row in rows:
        stock = row['instrument_id']
        require(row['document_version'] == frozen[stock]['document_version'] == assets[stock]['content_hash'],
                'GM and A source hashes differ')
        # Only an already public, exact-content path may replace an old path.
        if not Path(row['pdf']).is_file():
            row['pdf'] = frozen[stock]['pdf']
        require(sha(row['pdf']) == row['pdf_sha256'] == row['document_version'], 'public PDF hash differs')
        require(sha(row['cache_path']) == row['cache_sha256'], 'existing PDF cache hash differs')
        assets[stock]['archive_path'] = row['pdf']
        public.append(row)
    save(ROOT / 'b-sources.json', public, exclusive=True)
    save(ROOT / 'b-assets.json', assets, exclusive=True)
    # Reuse the exact existing GM read-only port without executing GM's script.
    gm_runtime = GM / 'b-runtime.py'
    tree = ast.parse(gm_runtime.read_text())
    node = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == 'FrozenAssets')
    port = ast.get_source_segment(gm_runtime.read_text(), node)
    port_path = ROOT / 'asset_port.py'
    port_path.write_text('from copy import deepcopy\nfrom pathlib import Path\n\n' + port + '\n')
    index = read(GM / 'a-current-reading-index.json')
    movie = next(row for row in index['profiles'] if row['instrument_id'] == '600977.SH')
    require((movie['objects'], movie['metrics'], movie['quality_status']) == (35, 100, 'failed'),
            'movie source is not the original failed 35/100 raw record')
    original = GM / movie['raw_path']
    require(sha(original) == movie['raw_sha256'], 'movie raw differs from A current-reading index')
    target = output('M600977') / 'company_profile_common_core.v1' / original.name
    copy_checked(original, target)
    save(ROOT / 'preparation.json', dict(task='6.GO', source_freeze_sha256=sha(SOURCE_FREEZE),
        movie=movie, movie_original=str(original), movie_copy=str(target),
        asset_port_source=str(gm_runtime), asset_port_source_sha256=sha(gm_runtime),
        cutoff='2026-11-25', main_path=freeze['main_root'], main_sha256=MAIN_HASH,
        main_file_count=555, calls=0, source_copies=0, database_copies=0,
        cleanup='Retain this private root for A; clean after A persists necessary evidence.'))
    print(json.dumps({'state': 'captured_not_started', 'root': str(ROOT), 'new_calls': 0}))


def bootstrap():
    require(SNAPSHOT.is_dir(), 'capture the private snapshot first')
    sys.path.insert(0, str(SNAPSHOT))
    os.chdir(SNAPSHOT)
    from dotenv import dotenv_values
    for key, value in dotenv_values(SNAPSHOT / '.env').items():
        if value is not None:
            os.environ[key] = value
    # Override only private operator output selectors, never model settings.
    os.environ['QUOTE_DEV_LOG_DIR'] = str(ROOT / 'logs')


def configuration():
    from utils.config_manager import UnifiedConfigManager
    manager = UnifiedConfigManager(str(SNAPSHOT / 'config'))
    return manager.get_research_config(), manager.get_llm_config()


def output(label):
    return ROOT / 'work' / label / 'output'


def checkpoint(label):
    return ROOT / 'work' / label / 'checkpoint'


def dependencies(label):
    from research.storage import ResearchStorageManager
    import importlib.util
    spec = importlib.util.spec_from_file_location('go_existing_asset_port', ROOT / 'asset_port.py')
    module = importlib.util.module_from_spec(spec)
    # The original GM class resolves these utility globals, never GM outputs.
    module.ROOT, module.read, module.sha = ROOT, read, sha
    spec.loader.exec_module(module)
    research, _ = configuration()
    storage_root = ROOT / 'work' / label / 'storage'
    for field in ('db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path', 'quotes_db_path'):
        setattr(research.storage, field, str(storage_root / 'research.sqlite3'))
    research.storage.attach_quotes_db = False
    research.storage.filings_archive_root = str(ROOT / 'work' / label / 'filings')
    storage = ResearchStorageManager(research)
    # The original manager initializes only these empty private databases.
    return dict(storage=storage, shared_asset_access=module.FrozenAssets())


def main_protection():
    prep = read(ROOT / 'preparation.json')
    main = Path(prep['main_path'])
    pairs = sorted((str(p.relative_to(main)), sha(p)) for p in main.rglob('*') if p.is_file())
    digest = hashlib.sha256(json.dumps(pairs, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
    require(len(pairs) == 555 and digest == MAIN_HASH, 'main 555 protection baseline changed')
    return dict(files=len(pairs), path_content_sha256=digest, writes=0)


def integrity():
    for relative, digest in read(ROOT / 'sealed.json')['files'].items():
        require(sha(ROOT / relative) == digest, 'sealed private input changed: ' + relative)
    require(sha(SOURCE_FREEZE) == read(ROOT / 'preparation.json')['source_freeze_sha256'], 'A source freeze changed')
    for row in read(ROOT / 'b-sources.json'):
        require(sha(row['pdf']) == row['document_version'], 'public PDF changed')
        require(sha(row['cache_path']) == row['cache_sha256'], 'public PDF cache changed')
    for name, module in tuple(sys.modules.items()):
        filename = getattr(module, '__file__', None)
        if filename and Path(filename).resolve().is_relative_to(REPO):
            require(Path(filename).resolve().is_relative_to(ROOT), 'shared application module imported: ' + name)
        require(name.split('.')[0] != 'tests', 'test module imported')


def reader_plan(label, request_id):
    from research.company_profile.reads import CompanyProfileReadService
    reader = CompanyProfileReadService(output(label))
    return reader.plan_review_recovery(STOCKS[label], request_id=request_id)


def task_data(label, action, run_id, *, authorized=False, approval=''):
    from research.company_profile.task_entry import logical_route_snapshot
    _, llm = configuration()
    source = next(r for r in read(ROOT / 'b-sources.json') if r['instrument_id'] == STOCKS[label])
    data = dict(schema_version='company_profile_task_plan.v2', run_id=run_id,
        authorization_status='authorized' if authorized else 'planned', approval_reference=approval,
        action=action, instrument_ids=[STOCKS[label]],
        document_versions={STOCKS[label]: source['document_version']}, knowledge_cutoff='2026-11-25',
        output_root=str(output(label)), checkpoint_root=str(checkpoint(label)), budget=dict(LIMITS),
        extract=logical_route_snapshot(llm, 'semantic_extraction', member_timeout_envelope=True),
        review=logical_route_snapshot(llm, 'workpaper_review', member_timeout_envelope=True),
        section_guide_version=V8 if label == 'M600977' else V9)
    if action == 'review_batch':
        data['review_plans'] = [reader_plan(label, run_id + '-reader')]
    return data


async def check():
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    from research.business_profile_pdf_artifacts import (
        BusinessProfilePdfArtifactExtractor, BusinessProfilePdfArtifactStore, ensure_archived_pdf_page_artifact)
    from research.company_profile.operations import CompanyProfileTaskService
    from research.company_profile.task_entry import (
        CompanyProfileTaskPlan, execute_configured_task, supported_task_section_guides, task_section_guide_version)
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_elements
    pending = []
    if V9 not in supported_task_section_guides():
        pending.append('B1/B2: ordinary task_entry does not yet accept guide v9 in this private snapshot')
    prep = read(ROOT / 'preparation.json')
    require(sha(prep['movie_copy']) == prep['movie']['raw_sha256'], 'movie copy hash differs')
    movie = CompanyProfileRuntimeRecordV3.model_validate_json(Path(prep['movie_copy']).read_text())
    facts = [f for element in workpaper_elements(movie.workpaper).values() for f in element.facts]
    require(len(facts) == 35 and sum(len(f.metrics) for f in facts) == 100, 'movie raw counts differ')
    require(movie.workpaper.generation.section_guide_version == V8, 'movie saved guide differs')
    # The original failed review is a successor, whose unchanged first-read
    # parent is required by the existing reader's report lineage.
    lineage = []
    for original in sorted((GM / 'b-run-evidence/output/company_profile_common_core.v1').glob('*.json')):
        if read(original).get('report', {}).get('instrument_id') != STOCKS['M600977']:
            continue
        target = output('M600977') / 'company_profile_common_core.v1' / original.name
        if not target.exists():
            copy_checked(original, target)
        require(sha(target) == sha(original), 'movie lineage source differs')
        lineage.append(dict(source=str(original), copy=str(target), sha256=sha(original)))
    save(ROOT / 'movie-lineage.json', lineage)
    previews, plans, cache_hits = {}, {}, 0
    for label, stock in STOCKS.items():
        dep = dependencies(label)
        service = CompanyProfileTaskService(output_root=output(label), checkpoint_root=checkpoint(label), **dep)
        row = next(r for r in read(ROOT / 'b-sources.json') if r['instrument_id'] == stock)
        asset = dep['shared_asset_access'].get_effective_asset(stock, fiscal_year=2025, knowledge_cutoff='2026-11-25')
        register_business_profile_shared_annual_report_asset(storage=dep['storage'], asset=asset)
        extractor = BusinessProfilePdfArtifactExtractor()
        cache = BusinessProfilePdfArtifactStore().artifact_path(row['pdf'], source_content_hash=row['document_version'],
            extractor_version=extractor.extractor_version,
            parameter_hash=extractor._parameter_hash((), ocr_mode='none', recovery_policy='native_first'))
        require(str(cache) == row['cache_path'] and sha(cache) == row['cache_sha256'], 'default owner cache unavailable')
        cached = ensure_archived_pdf_page_artifact({**asset, 'source_file_id': 'shared-asset:' + asset['asset_id']})
        require(cached['cache_status'] == 'hit', 'PDF cache was not reused')
        cache_hits += 1
        previews[label] = await service.execute('preview', instrument_ids=[stock], knowledge_cutoff='2026-11-25')
        action = 'review_batch' if label == 'M600977' else 'first_read'
        if label == 'M600977' or V9 in supported_task_section_guides():
            plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(task_data(label, action, 'preview-' + label)))
            require(task_section_guide_version(plan, output(label)) == (V8 if label == 'M600977' else V9), 'guide binding differs')
            plans[label] = plan.model_dump(mode='json')
            # The public configured preview path must not create a started marker.
            preview_path = ROOT / 'offline' / (label + '-planned-preview.json')
            save(preview_path, plans[label])
            previews[label]['configured_entry'] = await execute_configured_task(
                action='preview', execution_plan_file=preview_path, **dep)
    _, llm = configuration()
    members = []
    for role in ('semantic_extraction', 'workpaper_review'):
        for profile in llm.concrete_profiles_for(role):
            members.append(dict(role=role, name=profile.name, resource=llm.resource_for_profile(profile).name,
                model=profile.model, host=urlsplit(profile.base_url).hostname,
                logical_seconds=profile.timeout_seconds, physical_seconds=profile.attempt_timeout_seconds,
                credential_present=bool(os.environ.get(profile.api_key_env))))
    if not all(m['credential_present'] for m in members):
        pending.append('one or more frozen route member credentials are absent')
    require(not list((ROOT / 'work').rglob('started.json')) and not (ROOT / 'group-started.json').exists(),
            'offline check unexpectedly started an execution')
    require(not list((ROOT / 'work').rglob('budget.json')), 'offline check unexpectedly created a budget ledger')
    save(ROOT / 'offline/previews.json', previews)
    await collect_profiles(ROOT / 'offline/reader', labels=('M600977',))
    ready = dict(state='offline_ready_for_A_freeze' if not pending else 'offline_preparation_pending',
        root=str(ROOT), pending=pending, new_business_submissions=0, supplier_sends=0,
        network_probes=0, started_markers=0, cache_hits=cache_hits, main=main_protection(),
        movie_raw_sha256=sha(prep['movie_copy']), movie_objects=35, movie_metrics=100,
        movie_status='original_failed_pending_review', per_stage_budget=LIMITS,
        group=dict(stages=5, tokens=5000000, physical=30, recoveries=15, wall_seconds=18000, concurrency=3),
        route_members=members, owner=str(Path(inspect.getfile(execute_configured_task)).resolve()),
        business_execution_overrides=[], raw_answers_copied_for_H_G=0)
    save(ROOT / 'ready.json', ready)
    print(json.dumps({k: ready[k] for k in ('state', 'root', 'pending', 'supplier_sends', 'started_markers')}))


async def collect_profiles(destination, labels=tuple(STOCKS)):
    from research.company_profile.reads import CompanyProfileReadService
    from fastapi import FastAPI
    import httpx
    from api.company_profile_routes import annual_profile_reader, router
    results = {}
    for label in labels:
        stock = STOCKS[label]
        reader = CompanyProfileReadService(output(label))
        query = reader.query((stock,))
        try:
            profile = reader.research_profile(stock)
            fresh = CompanyProfileReadService(output(label)).research_profile(stock)
        except FileNotFoundError:
            profile = reader.research_profiles((stock,))
            fresh = CompanyProfileReadService(output(label)).research_profiles((stock,))
        require(profile == fresh, 'reader differs from fresh instance')
        target = owned(destination) / label
        save(target / 'profile.json', profile)
        save(target / 'query.json', query)
        save(target / 'fresh.json', fresh)
        exported = reader.export((stock,), export_directory=target / 'export')
        save(target / 'export-result.json', exported)
        annual = target / 'export/annual_profiles.json'
        if annual.exists():
            require(read(annual)['profiles'] == [profile], 'export differs from reader projection')
        # A fresh ASGI app, GET only; no command service/policy or sockets.
        app = FastAPI()
        app.include_router(router, prefix='/api/v1')
        app.dependency_overrides[annual_profile_reader] = lambda: reader
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://offline.invalid') as client:
            response = await client.get('/api/v1/research/company/' + stock + '/annual-profile')
        if query['state'] != 'not_found':
            require(response.status_code == 200 and response.json() == profile, 'fresh ASGI reader differs')
        else:
            require(response.status_code == 404, 'missing profile must remain missing in ASGI')
        save(target / 'asgi-get.json', dict(http_status=response.status_code, body=response.json()))
        results[label] = dict(reader_query_export_fresh_ASGI_equal=True, profile_present=query['state'] != 'not_found',
            readings=profile.get('readings', []), quality='not independently assessed by operator')
    save(owned(destination) / 'comparisons.json', results)
    return results


def seal():
    ready = read(ROOT / 'ready.json')
    require(not ready['pending'] and ready['state'] == 'offline_ready_for_A_freeze', 'offline preparation has unresolved dependencies')
    require(not (ROOT / 'group-started.json').exists(), 'group has already started')
    files = {str(p.relative_to(ROOT)): sha(p) for p in SNAPSHOT.rglob('*') if p.is_file()}
    for name in ('b3_go.py', 'asset_port.py', 'preparation.json', 'b-sources.json', 'b-assets.json', 'ready.json', 'movie-lineage.json'):
        files[name] = sha(ROOT / name)
    prep = read(ROOT / 'preparation.json')
    files[str(Path(prep['movie_copy']).relative_to(ROOT))] = sha(prep['movie_copy'])
    for row in read(ROOT / 'movie-lineage.json'):
        files[str(Path(row['copy']).relative_to(ROOT))] = row['sha256']
    save(ROOT / 'sealed.json', dict(task='6.GO', files=files), exclusive=True)
    save(ROOT / 'a-execution-freeze.template.json', dict(task='6.GO', authorized=False,
        approval_reference='', run_tag='', root=str(ROOT), seal_sha256=sha(ROOT / 'sealed.json'),
        source_freeze_sha256=prep['source_freeze_sha256'], network_preflight_sha256='',
        note='A fills a separate freeze file after independent review and approved-environment DNS/TLS preflight.'), exclusive=True)
    integrity()
    print(json.dumps({'state': 'sealed_not_started', 'seal_sha256': sha(ROOT / 'sealed.json'), 'calls': 0}))


def network_context():
    return dict(host=socket.gethostname(), network_namespace=os.readlink('/proc/self/ns/net'))


def preflight():
    """A invokes this only in the approved network execution environment."""
    integrity()
    _, llm = configuration()
    observations = []
    endpoints = {(urlsplit(p.base_url).hostname, urlsplit(p.base_url).port or 443)
                 for role in ('semantic_extraction', 'workpaper_review') for p in llm.concrete_profiles_for(role)}
    for host, port in sorted(endpoints):
        addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        with socket.create_connection((host, port), timeout=20) as connection:
            with ssl.create_default_context().wrap_socket(connection, server_hostname=host) as tls:
                observations.append(dict(host=host, port=port, dns_addresses=len(addresses), tls=tls.version()))
    save(ROOT / 'network-preflight.json', dict(context=network_context(), checks=observations,
        seal_sha256=sha(ROOT / 'sealed.json'), checked_at_unix=time.time(), model_requests=0), exclusive=True)
    print(json.dumps({'state': 'network_preflight_complete', 'sha256': sha(ROOT / 'network-preflight.json')}))


def approval(path):
    integrity()
    grant = read(path)
    require(grant.get('authorized') is True and grant.get('task') == '6.GO'
            and grant.get('root') == str(ROOT) and grant.get('approval_reference', '').strip(), 'A execution freeze required')
    require(grant.get('seal_sha256') == sha(ROOT / 'sealed.json')
            and grant.get('source_freeze_sha256') == sha(SOURCE_FREEZE), 'A execution freeze differs from private inputs')
    if not (ROOT / 'network-preflight.json').exists():
        require(not grant.get('network_preflight_sha256'), 'specified A preflight receipt is missing')
        preflight()
    if grant.get('network_preflight_sha256'):
        require(grant['network_preflight_sha256'] == sha(ROOT / 'network-preflight.json'), 'A network preflight receipt differs')
    require(read(ROOT / 'network-preflight.json')['context'] == network_context(), 'run must use the preflight network environment')
    import re
    require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,35}', grant.get('run_tag', '')), 'A must choose a new bounded run tag')
    return grant


async def run_group(freeze_path):
    from research.company_profile.task_entry import CompanyProfileTaskPlan, execute_configured_task
    grant = approval(freeze_path)
    require(not (ROOT / 'group-started.json').exists()
            and not list((ROOT / 'work').rglob('started.json')), 'never reopen an old group or stage marker')
    main_protection()
    stop = asyncio.Event()
    history, failures = [], []
    started = time.monotonic()
    save(ROOT / 'group-started.json', dict(task='6.GO', first_submission_unix=time.time(),
        deadline_unix=time.time() + 18000, run_tag=grant['run_tag'], freeze_sha256=sha(freeze_path)), exclusive=True)

    async def chain(label):
        phases = ('review_batch',) if label == 'M600977' else ('first_read', 'review_batch')
        dep = dependencies(label)
        for action in phases:
            stage = label + '-' + action
            target = ROOT / 'stages' / stage
            if stop.is_set() or time.monotonic() - started + 6000 > 18000:
                save(target / 'not-started.json', dict(state='not_started', reason='group_stop_or_remaining_time'))
                break
            integrity()
            run_id = grant['run_tag'] + '-' + stage
            plan_data = task_data(label, action, run_id, authorized=True, approval=grant['approval_reference'])
            plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(plan_data))
            if action == 'review_batch':
                require(plan_data['review_plans'][0]['state'] == 'planned', 'reader continuation is not executable')
                save(target / 'reader-plan.json', plan_data['review_plans'][0], exclusive=True)
            plan_path = target / 'execution-plan.json'
            save(plan_path, plan.model_dump(mode='json'), exclusive=True)
            require(not (checkpoint(label) / 'executions' / run_id).exists(), 'execution id already exists')
            before = time.monotonic()
            error = None
            result = dict(action=action, state='cancelled')
            try:
                result = await execute_configured_task(action=action, execution_plan_file=plan_path, **dep)
            except Exception as exc:
                error = type(exc).__name__
                result = dict(action=action, state='failed', error_type=error)
            finally:
                save(target / 'result.json', result)
                budget_path = checkpoint(label) / 'executions' / run_id / 'budget.json'
                save(target / 'budget.json', read(budget_path) if budget_path.exists() else
                     dict(state='no_owner_ledger_created', usage='unknown', physical_requests='unknown'))
            projections = await collect_profiles(target / 'reader', labels=(label,))
            # Stop is based only on actual typed execution failure, never gaps.
            from research.company_profile.reads import CompanyProfileReadService
            record = CompanyProfileReadService(output(label))._latest_by_instrument(include_enrichments=True).get(STOCKS[label])
            review = getattr(getattr(record, 'workpaper', None), 'quality_review', None)
            failure = getattr(review, 'execution_failure', None)
            signature = failure.model_dump(exclude_none=True, exclude={'purpose'}) if failure else ({'error_type': error} if error else None)
            row = dict(stage=stage, run_id=run_id, state=result.get('state'), elapsed_seconds=time.monotonic() - before,
                       failure=signature, reader_comparison=bool(projections))
            history.append(row)
            save(target / 'failure.json', dict(failure=signature, error_type=error,
                 semantic_quality='not independently assessed', reviewed_pass_not_claimed=True))
            save(ROOT / 'group-progress.json', dict(state='running', stages=history))
            if signature:
                failures.append((label, signature))
                if len(failures) >= 2 and failures[-1][0] != failures[-2][0] and failures[-1][1] == failures[-2][1]:
                    stop.set()
            else:
                failures.clear()
            if error or result.get('state') not in {'completed', 'already_processed'}:
                break
            if action == 'first_read':
                require(record is not None, 'first_read did not save a disk record')
                # Next loop's plan is made by a new reader from that saved raw.

    state = 'fixed_five_stage_schedule_finished'
    try:
        outcomes = await asyncio.wait_for(asyncio.gather(*(chain(label) for label in STOCKS),
            return_exceptions=True), timeout=18000)
        unexpected = [dict(instrument_id=STOCKS[label], error_type=type(outcome).__name__)
                      for label, outcome in zip(STOCKS, outcomes) if isinstance(outcome, BaseException)]
        if unexpected:
            state = 'completed_with_operator_failures'
            save(ROOT / 'operator-failures.json', unexpected)
        elif stop.is_set():
            state = 'stopped_two_same_core_failures'
    except BaseException as exc:
        state = 'stopped_' + type(exc).__name__
        raise
    finally:
        save(ROOT / 'group-result.json', dict(state=state, stages=history,
            elapsed_wall_seconds=time.monotonic() - started, main=main_protection(),
            costs='unknown unless the original ledger supplies a price', additional_stages_allowed=False))


async def collect():
    integrity()
    require((ROOT / 'group-result.json').exists(), 'collect after the A runner has joined all stages')
    await collect_profiles(ROOT / 'final-reader')
    save(ROOT / 'collection.json', dict(state='retained_for_A_independent_audit', main=main_protection(),
        submissions_added=0, quality='not assessed', root=str(ROOT),
        never_archive=['snapshot/config', 'snapshot/.env', 'work/*/storage', 'snapshot application copy']))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('prepare', 'capture', 'check', 'seal', 'preflight', 'run', 'execute', 'collect'))
    parser.add_argument('--freeze', type=Path)
    args = parser.parse_args()
    initialize(args.command)
    if args.command == 'prepare':
        if not SNAPSHOT.exists():
            capture()
        if (ROOT / 'sealed.json').exists():
            bootstrap()
            integrity()
            print(json.dumps({'state': 'already_sealed_not_reopened', 'root': str(ROOT)}))
            return
        bootstrap()
        asyncio.run(responsive(check()))
        if not read(ROOT / 'ready.json')['pending']:
            seal()
        return
    if args.command == 'capture':
        capture()
        return
    bootstrap()
    if args.command == 'check':
        asyncio.run(responsive(check()))
    elif args.command == 'seal':
        seal()
    elif args.command == 'preflight':
        preflight()
    elif args.command in {'run', 'execute'}:
        require(args.freeze is not None, '--freeze is required for A run')
        asyncio.run(responsive(run_group(args.freeze)))
    else:
        asyncio.run(responsive(collect()))


if __name__ == '__main__':
    main()
