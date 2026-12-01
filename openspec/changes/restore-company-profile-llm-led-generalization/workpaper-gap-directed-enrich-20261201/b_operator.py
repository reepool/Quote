"""6.GI thin enrichment adapter. Preparation is offline; A alone starts run.

The original reader plans and TaskService executes one bounded enrichment per
stock. No selection, extraction, repair, review or publication loop lives here.
"""
from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict
from decimal import Decimal
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import threading
import time
from unittest.mock import patch
from urllib.parse import urlsplit

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
CHANGE = HERE.parent
GH = CHANGE / 'workpaper-compact-real-effect-20261130'
GC = CHANGE / 'workpaper-core-gap-effect-20261129'
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
CARD = CHANGE / 'company-profile-gap-directed-enrich-card.md'
PLAN = HERE / 'b-plan.json'
BASELINE = HERE / 'b-protection-baseline.json'
SOURCE_INDEX = HERE / 'a-source-freeze.json'
EXTRACT, REVIEW = 'semantic_extraction__deepseek', 'semantic_extraction__scorpio_grok'
CUTOFF = '2026-11-25'
PARENTS = {'601688.SH': 'bp-work-ce36c5691f1fa668ef4b304e',
           '000750.SZ': 'bp-work-ea210c518cc31f445e5faaf6',
           '000058.SZ': 'bp-work-8a09ce7a58df50b8215740f2'}
TARGETS = {
    '601688.SH': [{'element': 'revenue_model', 'question': '请按本报告目录查阅，说明其他业务/分部如何产生收入及其主体范围，保原文限定，不猜金额。'}],
    '000750.SZ': [{'element': 'revenue_model', 'question': '请说明信用融资业务如何产生收入。'},
                  {'element': 'revenue_model', 'question': '请说明研究业务如何产生收入。'}],
    '000058.SZ': [{'element': 'revenue_model', 'question': '请说明新能源业务中电站运营、合同能源管理如何产生收入，区分已有产品销售/建设说明，保原文限定。'}],
}
LIMITS = dict(company_seconds=6000, company_tokens=1000000, company_physical=10,
              company_recoveries=3, per_logical_recovery=1, group_seconds=7200,
              group_tokens=3000000, group_physical=30, concurrency=3,
              company_priced_cny='10', group_priced_cny='30')


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def jd(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def save(path, value):
    from research.company_profile.task_entry import _save_result
    path = Path(path).resolve()
    assert path.is_relative_to(HERE) and (path.name.startswith('b-') or
        path.is_relative_to(HERE / 'plans') or path.is_relative_to(HERE / 'execution'))
    path.parent.mkdir(parents=True, exist_ok=True)
    _save_result(path, value)


def helper():
    spec = importlib.util.spec_from_file_location('six_gi_existing_gc_source_config', GC / 'b-operator.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@contextmanager
def offline():
    from utils.llm import LlmClient
    def denied(*args, **kwargs):
        raise AssertionError('6.GI preparation forbids network and real model construction')
    with patch.object(socket, 'getaddrinfo', denied), patch.object(socket.socket, 'connect', denied), \
            patch.object(socket.socket, 'connect_ex', denied), patch.object(LlmClient, '__init__', denied):
        yield


def environment():
    helper().environment()


def identity():
    from research.company_profile.workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, GROUPED_DECIMAL_METRIC_FORMAT_POLICY
    value = workpaper_processing_identity(real=True, review=True, review_profile=REVIEW,
        subject_scope_limits=True, business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY)
    value.update(logical_request_timeout_seconds=2450, review_max_output_tokens=16384,
        repair_profile=EXTRACT, **{METRIC_FORMAT_FLAG: GROUPED_DECIMAL_METRIC_FORMAT_POLICY})
    assert value['prompt_version'].endswith('.v24')
    assert value['workpaper_review_policy'] == 'company_profile_workpaper_review.v18.stage-bound'
    return value


def protected():
    baseline = read(BASELINE)
    assert {str(p.relative_to(ROOT)) for p in MAIN.rglob('*') if p.is_file()} == set(baseline['research'])
    assert all(sha(ROOT / path) == digest for path, digest in baseline['research'].items())
    assert all(sha(ROOT / path) == digest for path, digest in baseline['original_artifacts'].items())
    return dict(old_research_files_unchanged=len(baseline['research']), companies=99,
        old_run_files_unchanged=len(baseline['original_artifacts']), main_writes=0)


def seed(row, output):
    """Copy only this report's existing lineage into the caller's private root."""
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    writer = CompanyProfileResearchWriter(output)
    for item in row['seed_files']:
        path = Path(item['path'])
        assert sha(path) == item['sha256']
        record = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())
        assert record.report.model_dump(mode='json') == row['report']
        copied = writer.persist(record)
        assert copied.read_bytes() == path.read_bytes(), 'lineage seed changed'


def prepare(private):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_enrichment import workpaper_gap_hash
    from research.company_profile.workpaper_review import workpaper_hash
    environment()
    assert private.parent == ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gi-b-')
    assert private.is_dir() and not any(private.iterdir())
    assert not PLAN.exists() and not BASELINE.exists() and not (HERE / 'execution/group-started.json').exists()
    reader = CompanyProfileReadService(MAIN)
    assert reader.research_profile_catalog()['total'] == 99
    records, _versions = reader._validated_snapshot()
    research = {str(p.relative_to(ROOT)): sha(p) for p in sorted(MAIN.rglob('*')) if p.is_file()}
    assert len(research) == 552
    original = {}
    for seal in (CHANGE / 'workpaper-independent-core-prospective20-plan-20261130/a-original-run-seal.json',
                 GH / 'b-original-run-seal.json'):
        original[str(seal.relative_to(ROOT))] = sha(seal)
        original.update(read(seal)['manifest'])
    save(BASELINE, dict(task='6.GI', head=subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
        git_status=subprocess.check_output(['git', 'status', '--short', '--branch'], text=True),
        research=research, original_artifacts=original))
    _, config, access = helper().configuration()
    assert jd({k: asdict(v) for k, v in config.profiles.items()}) == read(GH / 'b-plan.json')['runtime']['profiles_sha256']
    metadata = {r['instrument_id']: r for r in read(GH / 'b-plan.json')['sources']}
    api = {r['instrument_id']: r for r in read(HERE / 'a-api-baseline.json')['companies']}
    rows = []
    for stock, expected in PARENTS.items():
        before = reader.research_profile(stock)
        assert before['latest_reading_work_id'] == expected and jd(before) == api[stock]['current_profile_sha256']
        parent = next(r for r in records if r.work_id == expected)
        assert workpaper_hash(parent.workpaper) == api[stock]['base_workpaper_sha256']
        meta = metadata[stock]
        row = {k: meta[k] for k in ('instrument_id', 'document_version', 'pdf', 'cache_path', 'cache_sha256',
                'report_period', 'source', 'source_announcement_id', 'published_at', 'content_hash')}
        row.update(report=parent.report.model_dump(mode='json'), base_work_id=expected,
                   checkpoint=str(HERE / 'execution' / stock), before_profile_sha256=jd(before))
        asset = access.get_effective_asset(stock, fiscal_year=2025, knowledge_cutoff=CUTOFF)
        assert asset and all(asset.get(k) == row[k] for k in ('instrument_id', 'report_period',
            'source_announcement_id', 'published_at', 'content_hash'))
        same_report = [r for r in records if r.report == parent.report]
        row['seed_files'] = [dict(path=str(MAIN / r.storage_namespace / (r.work_id + '.json')),
            work_id=r.work_id, sha256=sha(MAIN / r.storage_namespace / (r.work_id + '.json'))) for r in same_report]
        output = private / stock / 'output'
        seed(row, output)
        isolated = CompanyProfileReadService(output)
        assert isolated.research_profile(stock) == before
        planned = isolated.plan_enrichment(stock, request_id='6gi-' + stock.replace('.', '-'),
            base_work_id=expected, targets=TARGETS[stock])
        path = HERE / 'plans' / (stock + '.json')
        save(path, planned['enrichment_plan'])
        row.update(plan_path=str(path), plan_sha256=sha(path),
            parent_workpaper_sha256=workpaper_hash(parent.workpaper),
            target_gap_sha256=workpaper_gap_hash(api[stock]['target_gap']))
        # Only metadata and the fresh public source pass to the normal selector.
        loaded = helper().source(row)
        from research.company_profile.models import ReportIdentity
        assert ReportIdentity.model_validate(loaded['report']).model_dump(mode='json') == row['report']
        rows.append(row)
    paths = [*sorted((ROOT / 'research/company_profile').glob('*.py')), *sorted((ROOT / 'utils/llm').glob('*.py')),
        ROOT / 'research/storage.py', ROOT / 'config/13_llm.json', ROOT / 'config/10_research.json', ROOT / '.env',
        Path(__file__), HERE / 'b-offline-check.py', GC / 'b-operator.py', CARD, BASELINE]
    runtime = {str(p): sha(p) for p in paths}
    save(PLAN, dict(task='6.GI', state='offline_ready_waiting_A_freeze', knowledge_cutoff=CUTOFF,
        fixed_denominator=3, target_question_denominator=4, sources=rows, limits=LIMITS,
        identity=identity(), runtime=runtime, runtime_sha256=jd(runtime),
        profiles_sha256=jd({k: asdict(v) for k, v in config.profiles.items()}),
        protection=protected(), model_calls=0, main_writes=0,
        cutoff_limitation='same existing report/2026-11-25 cutoff, not newly current on Dec1',
        source_reference_input='A pointer/hash index is freeze-only; no A verdict, old answer or gap reason enters payload'))
    print(json.dumps(dict(task='6.GI', state='offline_prepared', plan_sha256=sha(PLAN), runtime_sha256=jd(runtime))))


async def invoke(row, *, storage, access, provider, budget, output):
    """Reload the saved plan, then construct the original application service."""
    from research.company_profile.operations import execute_published_task
    from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan
    assert sha(row['plan_path']) == row['plan_sha256']
    plan = WorkpaperEnrichmentPlan.model_validate_json(Path(row['plan_path']).read_text())
    return await execute_published_task(action='enrich', storage=storage, output_root=output,
        checkpoint_root=row['checkpoint'], page_source=lambda item: helper().source(row, item),
        shared_asset_access=access, provider=provider, processing_identity=identity(), execution_budget=budget,
        token_budget=LIMITS['company_tokens'], instrument_ids=(row['instrument_id'],), knowledge_cutoff=CUTOFF,
        max_items=1, max_elapsed_seconds=budget.remaining_time(), reason='6.GI gap-directed earning-mechanism enrichment',
        enrichment_plan=plan.model_dump(mode='json'))


def guard(freeze):
    assert freeze.get('task') == '6.GI' and freeze.get('authorized') is True and freeze.get('approval_reference')
    assert freeze['plan_sha256'] == sha(PLAN) and freeze['card_sha256'] == sha(CARD)
    assert freeze['source_freeze_sha256'] == sha(SOURCE_INDEX)
    references = read(SOURCE_INDEX)['sources']
    assert set(references) == set(PARENTS)
    for binding in references.values():
        assert sha(binding['reference_path']) == binding['reference_sha256']  # Hash only; no source judgments.
    plan = read(PLAN)
    assert plan['limits'] == LIMITS and plan['identity'] == identity() and plan['fixed_denominator'] == 3
    assert all(sha(path) == digest for path, digest in plan['runtime'].items())
    assert read(HERE / 'b-readiness.json')['ready'] is True
    for row in plan['sources']:
        assert references[row['instrument_id']]['document_version'] == row['document_version']
        assert sha(row['pdf']) == row['document_version']
        assert sha(row['cache_path']) == row['cache_sha256'] and sha(row['plan_path']) == row['plan_sha256']
    protected()


def storage_for(row, directory, research, access):
    from research.storage import ResearchStorageManager
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    config = deepcopy(research)
    directory.mkdir(parents=True, exist_ok=True)
    for key in ('db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path'):
        setattr(config.storage, key, str(directory / 'research.db'))
    config.storage.attach_quotes_db = False
    storage = ResearchStorageManager(config)
    storage.initialize()
    asset = access.get_effective_asset(row['instrument_id'], fiscal_year=2025, knowledge_cutoff=CUTOFF)
    assert asset and asset['content_hash'] == row['document_version']
    register_business_profile_shared_annual_report_asset(storage=storage, asset=asset)
    return storage


def run(freeze_path, private):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.task_entry import _PlanProvider, _TaskReceiptTransport
    from utils.llm import LlmClient
    from utils.llm.budget import LlmRunBudget, LogicalRecoveryPolicy, DEVELOPMENT_UNPRICED_BILLING
    environment()
    freeze = read(freeze_path)
    guard(freeze)  # No model/client/marker before the full A freeze.
    assert private.parent == ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gi-b-')
    assert private.is_dir() and not any(private.iterdir())
    plan = read(PLAN)
    research, config, access = helper().configuration()
    assert jd({k: asdict(v) for k, v in config.profiles.items()}) == plan['profiles_sha256']
    checks = []
    for profile in config.profiles.values():
        assert os.environ.get(profile.api_key_env)
        host = urlsplit(profile.base_url).hostname
        answers = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        with socket.create_connection((host, 443), timeout=20) as raw:
            with ssl.create_default_context().wrap_socket(raw, server_hostname=host) as tls:
                checks.append(dict(host=host, dns_answers=len(answers), tls=tls.version(),
                    model=profile.model, logical_seconds=profile.timeout_seconds,
                    physical_seconds=profile.attempt_timeout_seconds))
    save(HERE / 'b-network-preflight.json', dict(checks=checks, supplier_calls=0))
    marker = HERE / 'execution/group-started.json'
    marker.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    with marker.open('x') as stream:
        json.dump(dict(task='6.GI', plan_sha256=sha(PLAN), freeze_sha256=sha(freeze_path),
            private_root=str(private), started_at=time.time()), stream)
    deadline = started + LIMITS['group_seconds']
    stopped = threading.Event()

    def company(row):
        stock, checkpoint = row['instrument_id'], Path(row['checkpoint'])
        output = private / stock / 'output'
        checkpoint.mkdir(parents=True, exist_ok=True)
        company_started = time.monotonic()
        budget = LlmRunBudget(deadline=min(deadline, company_started + 6000), prices={}, max_tokens=1000000,
            max_requests=10, max_cost_cny=Decimal('10'), ledger_path=checkpoint / 'budget.json',
            billing_mode=DEVELOPMENT_UNPRICED_BILLING, recovery_policy=LogicalRecoveryPolicy(3, 1),
            run_authorization='company_profile_workpaper_development.2026-11-11')
        async def execute():
            if stopped.is_set():
                raise RuntimeError('group stopped before company start')
            seed(row, output)
            assert jd(CompanyProfileReadService(output).research_profile(stock)) == row['before_profile_sha256']
            save(checkpoint / 'b-plan-disk-read.json', dict(path=row['plan_path'], sha256=sha(row['plan_path']),
                reloaded_before_TaskService=True, same_saved_plan=True, model_input_added=False))
            storage = storage_for(row, private / stock / 'db', research, access)
            client = LlmClient(config, physical_budget=budget)
            delegate = client.transport
            class Guarded:
                async def send(self, url, headers, payload, timeout_seconds):
                    if stopped.is_set() or (HERE / 'a-stop.json').exists() or time.monotonic() >= deadline:
                        raise RuntimeError('group stopped before supplier send')
                    assert all(sha(p) == h for p, h in plan['runtime'].items())
                    if not (checkpoint / 'b-first-send-boundary.json').exists():
                        save(checkpoint / 'b-first-send-boundary.json', dict(task='6.GI', stock=stock,
                            model=payload.get('model'), payload_sha256=jd(payload),
                            plan_path=row['plan_path'], plan_sha256=row['plan_sha256'],
                            parent_bound_locally=True, answers_from_A_injected=False))
                    response = await delegate.send(url, headers, payload, timeout_seconds)
                    if response.status_code in {401, 403}:
                        stopped.set()
                    return response
                async def close(self):
                    await delegate.close()
            client.transport = _TaskReceiptTransport(Guarded(), checkpoint / 'wires')
            provider = _PlanProvider(client=client, profile=EXTRACT, max_output_tokens=12000, timeout_seconds=2450,
                execution_authorization={'status': 'authorized', 'approval_reference': freeze['approval_reference']})
            provider.document_versions = {stock: row['document_version']}
            try:
                return await invoke(row, storage=storage, access=access, provider=provider, budget=budget, output=output)
            finally:
                await client.close()
                # ResearchStorageManager owns per-operation scoped connections;
                # original TaskService closes its pinned connection in finally.
        try:
            result = asyncio.run(execute())
            after = CompanyProfileReadService(output).research_profile(stock)
            save(checkpoint / 'b-profile.json', after)
            exported = CompanyProfileReadService(output).export((stock,), export_directory=private / stock / 'export')
            assert exported['profiles'] == CompanyProfileReadService(output).query((stock,))['profiles']
            assert read(Path(exported['export_directory']) / 'annual_profiles.json')['profiles'] == [after]
            assert CompanyProfileReadService(output).research_profile(stock) == after
            return dict(instrument_id=stock, state='finished_pending_A_source_audit', result=result,
                profile_sha256=jd(after), query_export_fresh_equal=True,
                elapsed_seconds=round(time.monotonic() - company_started, 3), budget=budget.snapshot())
        except Exception as exc:
            partial_error = None
            try:
                save(checkpoint / 'b-profile.json', CompanyProfileReadService(output).research_profile(stock))
            except (OSError, ValueError, KeyError) as read_exc:
                partial_error = dict(error_type=type(read_exc).__name__, error=str(read_exc)[:500])
            return dict(instrument_id=stock, state='failed', error_type=type(exc).__name__, error=str(exc)[:1000],
                partial_profile_error=partial_error,
                elapsed_seconds=round(time.monotonic() - company_started, 3), budget=budget.snapshot())
        finally:
            # Preserve only new canonical records. Existing seeds remain private
            # and are removed after A consumes the isolated aggregate profile.
            writer = CompanyProfileResearchWriter(HERE / 'raw3' / stock)
            old = {item['work_id'] for item in row['seed_files']}
            for path in (output / writer.namespace).glob('*.json'):
                if path.stem not in old:
                    writer.persist(CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text()))
            save(checkpoint / 'budget.json', budget.snapshot())

    with ThreadPoolExecutor(max_workers=3) as executor:
        results = list(executor.map(company, plan['sources']))
    save(HERE / 'b-result.json', dict(task='6.GI', cases=results, protection=protected(),
        business_seconds=round(time.monotonic() - started, 3), cost='unknown',
        state='finished_pending_A_independent_audit', main_writes=0))


def refresh_binding(_private=None):
    """Refresh only hashes before A freeze; no plans, questions or answers change."""
    environment()
    assert not (HERE / 'a-execution-freeze.json').exists()
    assert not (HERE / 'execution/group-started.json').exists()
    plan = read(PLAN)
    previous_runtime = plan['runtime']
    plan['runtime'] = {path: sha(path) for path in previous_runtime}
    plan['runtime_sha256'] = jd(plan['runtime'])
    save(PLAN, plan)
    return plan


def readiness(private):
    """Freeze final local wiring after direct checks; never regenerate model content."""
    import xml.etree.ElementTree as ET

    plan = refresh_binding()
    suites = []
    known_test = 'test_original_task_service_two_supplemental_reads_keep_base_and_target_only_stock'
    for name in ('direct-final', 'compat', 'baseline'):
        path = private / (name + '.xml')
        tree = ET.parse(path).getroot()
        nodes = list(tree.iter('testsuite'))
        result = dict(name=name, tests=sum(int(n.get('tests', 0)) for n in nodes),
            failures=sum(int(n.get('failures', 0)) for n in nodes),
            errors=sum(int(n.get('errors', 0)) for n in nodes),
            skipped=sum(int(n.get('skipped', 0)) for n in nodes),
            seconds=sum(float(n.get('time', 0)) for n in nodes),
            cases=[case.get('name') for case in tree.iter('testcase')],
            failed_cases=[dict(name=case.get('name'), message=case.find('failure').text)
                          for case in tree.iter('testcase') if case.find('failure') is not None])
        assert result['tests'] > 0 and result['errors'] == result['skipped'] == 0
        if name == 'direct-final':
            assert result['failures'] == 0
        else:
            assert result['failures'] == 1 and len(result['failed_cases']) == 1
            failure = result['failed_cases'][0]
            assert failure['name'] == known_test and 'first-read' in failure['message']
            assert 'AssertionError' in failure['message']
            result['classification'] = 'C: same existing query-ID assertion at HEAD; not changed or hidden'
        if name == 'baseline':
            assert result['tests'] == 1
            result['owners_at_HEAD'] = {str(path.relative_to(private / 'baseline')): sha(path)
                for path in sorted((private / 'baseline/research/company_profile').glob('*.py'))}
            result['reproducer'] = dict(path=str(HERE / 'b-head-repro.py'), sha256=sha(HERE / 'b-head-repro.py'))
            result['method'] = 'git archive HEAD four affected owners; import finder installed before research package imports'
        suites.append(result)
    previous = read(GH / 'b-postrun-implementation.json')
    reuse = {path: digest for path, digest in previous['source_sha256'].items() if sha(ROOT / path) == digest}
    changed = [path for path in previous['source_sha256'] if path not in reuse]
    save(HERE / 'b-readiness.json', dict(task='6.GI', ready=True, role='B', state='offline_complete_waiting_A_freeze',
        plan_sha256=sha(PLAN), runtime_sha256=plan['runtime_sha256'], verification=suites,
        original_GH_receipt=dict(path=str(GH / 'b-postrun-implementation.json'), sha256=sha(GH / 'b-postrun-implementation.json'),
            unchanged_files=reuse, changed_files_covered_by_current_local_checks=changed,
            note='23+116+2 are previous receipts, not new passes; changed local UseReview/reader tested here'),
        gap_follow_up='exact independent source judgment, partial remains open, no same-element semantic inference',
        reference_index=dict(path=str(SOURCE_INDEX), sha256=sha(SOURCE_INDEX)),
        actual_source_packet_boundary='first real select/extract request only after A freeze; original GC source() and TaskService own it',
        protection=protected(), model_calls=0, network_calls=0, main_writes=0,
        check_scope='offline guarded operator and direct tests; no source/model network sends',
        excluded_ASGI_check='Existing api_reads_gap_scope check did not complete; interrupted without a verdict. '
            'Not counted as pass. Current actual baseline HTTP200 is A-owned; post-load actual increment HTTP is still required.',
        requires='A guard freeze and fresh private root; B does not initiate suppliers',
        first_preparation_failure='Wrong local interpretation of _validated_snapshot second result; corrected before plan/model send',
        first_direct_failure='Missing controlled-budget prices then authority in test setup; corrected, no business source or gate changed'))
    print(json.dumps(dict(task='6.GI', ready=True, plan_sha256=sha(PLAN), runtime_sha256=plan['runtime_sha256'])))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'bind', 'check', 'run'))
    parser.add_argument('--private-root', required=True, type=Path)
    parser.add_argument('--freeze', type=Path)
    args = parser.parse_args()
    if args.action in {'prepare', 'bind', 'check'}:
        with offline():
            {'prepare': prepare, 'bind': refresh_binding, 'check': readiness}[args.action](args.private_root.resolve())
    else:
        if not args.freeze:
            parser.error('run requires A --freeze')
        run(args.freeze.resolve(), args.private_root.resolve())


if __name__ == '__main__':
    main()
