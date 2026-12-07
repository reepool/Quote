"""One approved fixed20 via the original configured TaskService; no new business loop."""
from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import types
from urllib.parse import urlsplit

REPO = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
CARD = HERE.parent
BAK = REPO / 'data/QuoteBak'
HOSTS = {'api.deepseek.com', 'open.bigmodel.cn', 'scorpio.reepool.com'}
COMPLETE = {'completed', 'completed_with_open_findings'}
BLOCK = threading.Event()


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, value, *, once=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Durable operational JSON is the result itself, not an out-of-root temp file.
    with path.open('x' if once else 'w') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)


def bootstrap(app, runtime_root):
    sys.path.insert(0, str(app))
    os.chdir(app)
    os.environ['QUOTE_DEV_LOG_DIR'] = str(runtime_root / 'logs')
    for name in ('research', 'research.company_profile', 'research.providers', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(app.joinpath(*name.split('.')))]
        sys.modules[name] = module
    from utils import logging_manager
    logging_manager.LoggingManager().configure(
        logging_manager.LogConfig(enable_console=False, enable_file=False))
    for name in dir(logging_manager):
        if name.endswith('_logger') or name in ('logger', 'LogContext', 'log_execution', 'log_performance'):
            setattr(sys.modules['utils'], name, getattr(logging_manager, name))


def asset_for(company):
    original = company['source']
    return {**original, 'path': company['source_pdf'], 'archive_path': company['source_pdf'],
        'source_file_id': original['asset_id'], 'observation_version': original['version_id'],
        'version_available_at': original['first_available_at'],
        'is_correction': original['variant'] != 'original'}


class FrozenAssets:
    """Only exact existing public-source metadata; no reference or prior answer."""
    def __init__(self, company):
        self.asset = asset_for(company)

    def get_effective_asset(self, instrument_id, **kwargs):
        if instrument_id != self.asset['instrument_id']:
            return None
        if kwargs.get('fiscal_year', 2025) not in (None, 2025):
            return None
        cutoff = kwargs.get('knowledge_cutoff')
        if cutoff and max(self.asset['published_at'][:10], self.asset['first_available_at'][:10]) > str(cutoff)[:10]:
            raise ValueError('bound source unavailable at cutoff')
        return dict(self.asset)

    def exact_observation_handle(self, request, *, authorized=False, **kwargs):
        if not authorized or request.allow_network or request.instrument_id != self.asset['instrument_id']:
            raise ValueError('exact source handle is local and one-stock only')
        for key in ('source', 'source_announcement_id', 'attachment_id', 'observation_version'):
            if getattr(request, key) != self.asset[key]:
                raise ValueError('exact official observation pin differs')
        if request.expected_content_hash != self.asset['content_hash']:
            raise ValueError('exact official hash pin differs')
        path = Path(self.asset['path'])
        if sha(path) != self.asset['content_hash']:
            raise ValueError('official PDF bytes changed')
        return dict(path=path, content_length=path.stat().st_size,
                    content_hash=self.asset['content_hash'], file_handle=path.open('rb'))


def dependencies(runtime, company, *, initialize):
    """Original source/store/storage owner, with each company's private DB roots."""
    from research.business_profile_async_production import BusinessProfileWorkRepository
    from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactStore
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    from research.company_profile.operations import OfficialAnnualReportPageSource
    from research.storage import ResearchStorageManager
    from utils.config_manager import ResearchConfig, ResearchStorageConfig

    code = company['instrument_id']
    base = Path(runtime['root']) / 'companies' / code
    db = base / 'research.db'
    config = ResearchStorageConfig(db_path=str(db), financials_db_path=str(db),
        valuation_db_path=str(db), interests_db_path=str(db), quotes_db_path=str(base / 'quotes.db'),
        attach_quotes_db=False)
    storage = ResearchStorageManager(ResearchConfig(storage=config))
    if initialize:
        storage.initialize()
        register_business_profile_shared_annual_report_asset(storage=storage, asset=asset_for(company))
    access = FrozenAssets(company)
    cache = runtime['native'][code]

    class ReadOnlyStore(BusinessProfilePdfArtifactStore):
        def artifact_path(self, source_pdf_path, *, source_content_hash, **kwargs):
            if source_content_hash != company['document_version'] or str(source_pdf_path) != company['source_pdf']:
                raise ValueError('native request outside its exact PDF')
            path = Path(cache['artifact_path'])
            if sha(path) != cache['artifact_sha256']:
                raise ValueError('native cache drift')
            return path

        def write(self, *args, **kwargs):
            raise PermissionError('fixed20 native cache is read-only')

    source = OfficialAnnualReportPageSource(BusinessProfileWorkRepository(storage,
        checkpoint_root=base / 'checkpoints', shared_asset_access=access), artifact_store=ReadOnlyStore())
    return dict(storage=storage, shared_asset_access=access, page_source=source)


def prepare():
    if (CARD / 'execution/runtime.json').exists():
        raise ValueError('fixed20 runtime already prepared; do not replace or re-open it')
    approval = read(CARD / 'approval.json')
    cohort = read(CARD / 'source/cohort.json')
    if approval['authorization'] != 'approved' or approval['order'] != cohort['order']:
        raise ValueError('exact fixed20 human authorization required')
    assert len(cohort['order']) == len(set(cohort['order'])) == 20
    root = Path(tempfile.mkdtemp(prefix='company-profile-6gz-live-'))
    app = root / 'app'
    app.mkdir()
    files = {}
    names = subprocess.check_output(['git', 'ls-files', '-z'], cwd=REPO).decode().split('\0')
    for name in names:
        relative = Path(name)
        if not name or relative.parts[0] in {'tests', 'scripts', 'openspec', 'docs', 'data', '.codex'}:
            continue
        source = REPO / relative
        if relative.suffix not in {'.py', '.json', '.toml', '.yaml', '.yml'} or not source.is_file():
            continue
        target = app / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
        files[name] = sha(target)
    shutil.copyfile(REPO / '.env', app / '.env')
    os.chmod(app / '.env', 0o600)
    cache = read(CARD / 'source/cache-index.json')
    reference = read(CARD / 'reference-freeze.json')
    assert reference['cohort_sha256'] == sha(CARD / 'source/cohort.json') == cache['input_cohort_sha256']
    assert reference['company_count'] == 20 and reference['core_conditions'] == 60
    for row in reference['references'].values():
        assert sha(CARD / row['path']) == row['sha256']
    plans = {}
    for company in cohort['companies']:
        code = company['instrument_id']
        original = HERE / 'plans' / (code + '.planned.json')
        plan = read(original)
        assert plan['authorization_status'] == 'planned' and plan['approval_reference'] == ''
        assert plan['action'] == 'run' and plan['instrument_ids'] == [code]
        assert plan['document_versions'] == {code: company['document_version']}
        assert plan['budget'] == dict(seconds=18000.0, tokens=15000000, physical_requests=35,
            recoveries=8, logical_seconds=2700.0, priced_cost_cny='10',
            billing_mode='development_unpriced', max_per_logical_request=1)
        assert plan['section_guide_version'].endswith('.v11') and plan['workpaper_review_policy'].endswith('.v19.focused-source-review')
        assert plan['focused_review_shard_size'] == 10 and plan['source_gap_follow_up'] and plan['high_output_compact_mode']
        assert sha(Path(company['source_pdf'])) == company['document_version']
        assert sha(cache['assets'][code]['artifact_path']) == cache['assets'][code]['artifact_sha256']
        plan.update(authorization_status='authorized', approval_reference=str(CARD / 'approval.json'),
            output_root=str(root / 'companies' / code / 'output'),
            checkpoint_root=str(root / 'companies' / code / 'checkpoints'))
        target = root / 'plans' / (code + '.authorized.json')
        save(target, plan, once=True)
        plans[code] = dict(path=str(target), sha256=sha(target), original_planned_sha256=sha(original))
    bindings = [CARD / p for p in ('approval.json', 'acceptance-contract.json', 'source/cohort.json',
        'source/cache-index.json', 'reference-freeze.json')]
    runtime = dict(root=str(root), app=str(app), order=cohort['order'], companies=cohort['companies'],
        native=cache['assets'], source_files=files, plans=plans, operator_sha256=sha(__file__),
        bindings={str(p): sha(p) for p in bindings},
        reference_files={str(CARD / r['path']): r['sha256'] for r in reference['references'].values()},
        state='private_snapshot_needs_same_process_network_preflight', new_model_requests=0)
    bootstrap(app, root)
    from research.company_profile.task_entry import CompanyProfileTaskPlan
    for company in cohort['companies']:
        CompanyProfileTaskPlan.model_validate_json(Path(plans[company['instrument_id']]['path']).read_text())
        deps = dependencies(runtime, company, initialize=True)
        with deps['storage'].get_connection() as conn:
            assert conn.execute('SELECT COUNT(*) FROM business_profile_work_items').fetchone()[0] == 0
    save(CARD / 'execution/runtime.json', runtime, once=True)
    print(json.dumps(dict(state='privately_prepared', root=str(root), app_files=len(files), plans=20,
        private_databases_initialized=True, model_requests=0)), flush=True)


def verify(runtime, *, sources=False):
    for name, digest in runtime['source_files'].items():
        if sha(Path(runtime['app']) / name) != digest:
            raise ValueError('frozen app drift: ' + name)
    for path, digest in {**runtime['bindings'], **runtime['reference_files']}.items():
        if sha(path) != digest:
            raise ValueError('fixed input/authority drift: ' + path)
    if sha(__file__) != runtime['operator_sha256']:
        raise ValueError('frozen operator drift')
    for row in runtime['plans'].values():
        if sha(row['path']) != row['sha256']:
            raise ValueError('authorized plan drift')
    if sources:
        for company in runtime['companies']:
            code = company['instrument_id']
            if sha(company['source_pdf']) != company['document_version']:
                raise ValueError('official source drift: ' + code)
            if sha(runtime['native'][code]['artifact_path']) != runtime['native'][code]['artifact_sha256']:
                raise ValueError('native source drift: ' + code)


def preflight(runtime):
    verify(runtime, sources=True)
    root, app = Path(runtime['root']), Path(runtime['app'])
    bootstrap(app, root)
    from utils.llm.config import load_project_environment
    from utils.config_manager import UnifiedConfigManager
    from research.company_profile.task_entry import CompanyProfileTaskPlan, _validate_route_snapshot
    load_project_environment(app)
    config = UnifiedConfigManager(str(app / 'config')).get_llm_config()
    members, hosts = {}, set()
    for row in runtime['plans'].values():
        plan = CompanyProfileTaskPlan.model_validate_json(Path(row['path']).read_text())
        for route in (plan.extract, plan.review):
            _validate_route_snapshot(config, route)
            for p in config.concrete_profiles_for(route.name):
                if not p.enabled:
                    continue
                host = urlsplit(p.base_url).hostname
                assert host in HOSTS and os.environ.get(p.api_key_env)
                assert p.reasoning_effort in {'high', 'xhigh'} and not p.disable_thinking and p.max_output_tokens_cap > 0
                hosts.add(host)
                members[p.name] = dict(model=p.model, reasoning_effort=p.reasoning_effort,
                    credential_present=True, attempt_seconds=p.attempt_timeout_seconds,
                    min_output_tokens=p.min_output_tokens, cap=p.max_output_tokens_cap)
    network = {}
    for host in sorted(hosts):
        socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        with socket.create_connection((host, 443), timeout=20) as raw:
            with ssl.create_default_context().wrap_socket(raw, server_hostname=host) as tls:
                network[host] = dict(DNS=True, TLS=tls.version())
    import research.company_profile.task_entry as entry
    assert Path(entry.__file__).is_relative_to(app)
    save(CARD / 'execution/network-preflight.json', dict(state='passed',
        network_environment='require_escalated', hosts=network, permitted_members=members,
        task_entry=str(entry.__file__), checked_wall=time.time(), new_model_requests=0))
    return config


def install_send_boundary(runtime):
    """Retain original wire/ledger transport; stop all sends on auth/scope failure."""
    from research.company_profile.task_entry import _TaskReceiptTransport
    original = _TaskReceiptTransport.send
    root = Path(runtime['root'])

    async def bounded(self, url, headers, payload, timeout_seconds):
        if BLOCK.is_set() or (root / 'BLOCK_SENDS').exists():
            raise PermissionError('fixed20 sends blocked by scope/authentication decision')
        if urlsplit(url).hostname not in HOSTS:
            BLOCK.set()
            raise PermissionError('fixed20 send outside approved hosts')
        response = await original(self, url, headers, payload, timeout_seconds)
        if response.status_code in {401, 403}:
            BLOCK.set()
            save(root / 'blocked.json', dict(reason='authentication_or_permission_failure', status=response.status_code))
        return response

    _TaskReceiptTransport.send = bounded


def terminal_summary(runtime, code, result, error=None):
    plan = read(runtime['plans'][code]['path'])
    base = Path(plan['checkpoint_root']).parent
    batch = result.get('review_batch') or {}
    items = batch.get('items') or []
    item = items[0] if len(items) == 1 else {}
    first_ids = (result.get('first_read') or result).get('enqueue', {}).get('work_ids') or []
    run = Path(plan['checkpoint_root']) / 'executions' / plan['run_id']
    ledger = read(run / 'budget.json') if (run / 'budget.json').exists() else {}
    errors = []
    with sqlite3.connect((base / 'research.db').as_uri() + '?mode=ro', uri=True) as db:
        columns = [r[1] for r in db.execute('PRAGMA table_info(business_profile_work_items)')]
        if 'last_error' in columns:
            errors = [r[0] for r in db.execute('SELECT last_error FROM business_profile_work_items WHERE instrument_id=? AND last_error IS NOT NULL', (code,)) if r[0]]
    follow = item.get('source_gap_follow_up') or {}
    success = result.get('state') == 'completed' and item.get('review_status') in COMPLETE
    if follow.get('state') in {'failed', 'incomplete', 'paused'}:
        success = False
    detail = error or (errors[0] if errors else None) or result.get('stop_reason') or batch.get('stop_reason')
    if not success and detail is None:
        detail = dict(stage='review_or_followup', status=item.get('review_status'), follow=follow.get('state'))
    return dict(instrument_id=code, state=result.get('state', 'failed'), success=success,
        first_work_ids=first_ids, item=item, failure_detail=detail if not success else None,
        failure_key=json.dumps(detail, sort_keys=True, ensure_ascii=False) if not success else None,
        physical_requests=ledger.get('physical_requests', 0), conservative_tokens=ledger.get('charged_tokens', 0),
        plan_path=runtime['plans'][code]['path'], run_root=str(run), terminal_wall=time.time())


def run(runtime):
    root = Path(runtime['root'])
    if (root / 'started.json').exists():
        raise ValueError('fixed20 once-only group already started; inspect, never re-run')
    config = preflight(runtime)
    install_send_boundary(runtime)
    from research.company_profile.task_entry import execute_configured_task
    start = time.time()
    deadline = start + 180600
    save(root / 'started.json', dict(started_wall=start, seconds=180600), once=True)
    pending, active, rows, stop = list(runtime['order']), {}, [], None
    companies = {c['instrument_id']: c for c in runtime['companies']}

    def one(code):
        verify(runtime)
        save(root / 'entries' / (code + '.json'), dict(started_wall=time.time()), once=True)
        try:
            if time.time() + 18000 > deadline:
                raise TimeoutError('insufficient original group time for another full company window')
            deps = dependencies(runtime, companies[code], initialize=False)
            result = asyncio.run(execute_configured_task(action='run',
                execution_plan_file=runtime['plans'][code]['path'], llm_config=config, **deps))
            save(root / 'terminals' / (code + '.json'), result, once=True)
            return terminal_summary(runtime, code, result)
        except Exception as exc:
            error = dict(error_type=type(exc).__name__, message=str(exc)[:600])
            save(root / 'terminals' / (code + '.exception.json'), error, once=True)
            return terminal_summary(runtime, code, dict(state='failed'), error=error)

    def status():
        result = dict(state='running' if active else 'terminal', started_wall=start,
            elapsed_seconds=time.time()-start, results=rows, in_flight=list(active.values()),
            undispatched=pending, stop_reason=stop, max_in_flight=2,
            physical_requests=sum(r['physical_requests'] for r in rows),
            conservative_tokens=sum(r['conservative_tokens'] for r in rows))
        save(root / 'status.json', result)
        save(CARD / 'execution/status.json', result)

    with ThreadPoolExecutor(max_workers=2) as executor:
        while pending or active:
            if BLOCK.is_set() or (root / 'BLOCK_SENDS').exists():
                stop = stop or 'authentication_scope_or_unisolatable_contamination'
            if (root / 'STOP_DISPATCH').exists():
                stop = stop or 'independent_contract_stop_dispatch'
            while pending and len(active) < 2 and stop is None:
                if time.time() + 18000 > deadline:
                    stop = 'group_time_no_full_company_window'
                    break
                code = pending.pop(0)
                active[executor.submit(one, code)] = code
                status()
            if not active:
                break
            done, _ = wait(active, timeout=30, return_when=FIRST_COMPLETED)
            for future in done:
                active.pop(future)
                row = future.result()
                rows.append(row)
                print(json.dumps(row, ensure_ascii=False), flush=True)
                if len(rows) >= 2 and not row['success'] and not rows[-2]['success'] and row['failure_key'] == rows[-2]['failure_key']:
                    stop = 'two_consecutive_same_core_technical_failures'
                # Two incomplete required chains imply at most54/60; no whole-cohort95% is reachable.
                if sum(not r['success'] for r in rows) >= 2:
                    stop = stop or 'two_incomplete_chains_core_upper_bound_90_below_95'
                if sum(r['physical_requests'] for r in rows) > 700 or sum(r['conservative_tokens'] for r in rows) > 300000000:
                    stop = 'group_resource_contract_exceeded'
            status()
    status()
    save(CARD / 'execution/final-status.json', read(root / 'status.json'), once=True)
    print(json.dumps(dict(state='group_finished', entries=len(rows), undispatched=pending, stop=stop)), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'preflight', 'run'))
    action = parser.parse_args().action
    for name in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'):
        if os.environ.get(name) != str(BAK):
            raise ValueError('source scripts/quote_dev_env.sh first')
    if action == 'prepare':
        prepare()
    elif action == 'preflight':
        preflight(read(CARD / 'execution/runtime.json'))
        print('preflight passed; zero model requests')
    else:
        run(read(CARD / 'execution/runtime.json'))
