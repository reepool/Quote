"""6.GL R1 parameter adapter. Preparation is offline; only A may start a frozen run.

Clone the first snapshot, keep its config/env/gateway, replace only A-approved
v7 owners and task_entry. First files are immutable. New ledgers contain deltas.
"""
from __future__ import annotations

import argparse
import asyncio
from copy import deepcopy
from decimal import Decimal
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path('/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201')
WORKSPACE = Path('/home/python/Quote')
BAK = WORKSPACE / 'data/QuoteBak'
FIRST = BAK / 'company-profile-6gl-b-sz_3hz4l'
STOCKS = ('601688.SH', '000750.SZ', '600820.SH', '600977.SH')
GUIDE = 'company_profile_section_guide.2026-12-01.earning-consideration.v7'
POINTER = HERE / 'b-r1-draft.json'


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def write(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)


def denied(*args, **kwargs):
    raise RuntimeError('6.GL R1 offline preparation forbids networking')


def verify_first():
    seal = read(HERE / 'b-original-run-seal.json')
    assert read(HERE / 'b-resource-summary.json')['seal_sha256'] == sha(HERE / 'b-original-run-seal.json')
    assert all(sha(FIRST / p) == h for p, h in seal['original_manifest'].items())
    assert all(sha(HERE / p) == h for p, h in seal['archive_manifest'].items())
    assert all(sha(FIRST / p) == h for p, h in read(FIRST/'b-integrity.json').items())
    return seal


def prepare():
    assert not POINTER.exists(), 'never replace an existing R1 draft'
    verify_first()
    root = Path(tempfile.mkdtemp(prefix='company-profile-6gl-r1-b-', dir=BAK))
    root.chmod(0o700)
    snapshot = root / 'snapshot'
    snapshot.mkdir()
    inherited = {}
    for relative, digest in read(FIRST / 'b-integrity.json').items():
        if not relative.startswith('snapshot/'):
            continue
        source, target = FIRST / relative, root / relative
        assert sha(source) == digest
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        assert sha(target) == digest
        inherited[relative] = digest
    overrides = {}
    for relative in ('research/company_profile/workpaper_llm.py', 'research/company_profile/workpaper_review.py'):
        source = WORKSPACE / relative
        digest = sha(source)
        shutil.copyfile(source, snapshot / relative)
        assert sha(source) == sha(snapshot/relative) == digest
        overrides[relative] = digest
    assert GUIDE in (snapshot/'research/company_profile/workpaper_llm.py').read_text()
    shutil.copyfile(__file__, snapshot/'b-r1-operator.py')
    for name in ('b-assets.json', 'b-protection.json'):
        shutil.copyfile(FIRST/name, root/name)
    sources = [row for row in read(FIRST/'b-sources.json') if row['instrument_id'] in STOCKS]
    sources.sort(key=lambda row: STOCKS.index(row['instrument_id']))
    write(root/'b-sources.json', sources)
    write(root/'b-owner.json', dict(task='6.GL.R1', role='B', first_root=str(FIRST),
        first_seal_sha256=sha(HERE/'b-original-run-seal.json'), cleanup_authorized=False))
    seeds = {}
    for source in (FIRST/'b-output').rglob('bp-work-*.json'):
        if read(source)['report']['instrument_id'] != '600977.SH':
            continue
        target = root / source.relative_to(FIRST)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        assert sha(target) == sha(source)
        seeds[str(target.relative_to(root))] = sha(source)
    assert seeds, 'movie saved first/failed-review lineage required'
    (snapshot/'.env').chmod(0o400)
    write(POINTER, dict(task='6.GL.R1', state='snapshot_prepared_waiting_B3_and_A_budget_freeze', authorized=False,
        root=str(root), first_root=str(FIRST), first_seal_sha256=sha(HERE/'b-original-run-seal.json'),
        inherited_snapshot_sha256=inherited, B2_owner_sha256=overrides, B3_owner_sha256=None,
        section_guide_version=GUIDE, stocks=list(STOCKS), movie_seed_sha256=seeds,
        modes={stock: 'saved_review_only' if stock == '600977.SH' else 'source_and_downstream' for stock in STOCKS},
        source_manifest_sha256=sha(FIRST/'b-sources.json'), source_PDF_cache_copied=False,
        shared_config_env_gateway_refreshed=False, model_calls=0))
    print(json.dumps(dict(state='snapshot_prepared_waiting_B3_and_A_budget_freeze', root=str(root), B2_owner_sha256=overrides)))


def load_base():
    root = Path(__file__).resolve().parent.parent
    assert Path(__file__).resolve().parent.name == 'snapshot' and root.parent == BAK
    sys.path.insert(0, str(root/'snapshot'))
    os.chdir(root/'snapshot')
    spec = importlib.util.spec_from_file_location('sixgl_r1_original_adapter', root/'snapshot/b-operator.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return root, module


def budget_for(row, ledger, group_deadline):
    """Only residual physical/tokens/cost; recovery history remains cumulative."""
    from research.company_profile.task_entry import CompanyProfileTaskPlan
    from utils.llm.budget import LlmRunBudget, LogicalRecoveryPolicy
    bound = row['cumulative']
    assert sha(bound['original_ledger']) == bound['original_ledger_sha256']
    left = min(bound['absolute_deadline_epoch'], bound['group_absolute_deadline_epoch'])-time.time()
    if left <= 0 or bound['remaining_physical'] <= 0 or bound['remaining_tokens'] <= 0:
        raise TimeoutError('original cumulative budget/deadline exhausted; no new window')
    typed = CompanyProfileTaskPlan.model_validate_json(Path(row['plan_path']).read_text())
    assert typed.budget.recoveries == 3 and typed.budget.max_per_logical_request == 3
    return LlmRunBudget(deadline=min(time.monotonic()+left, group_deadline), prices={},
        max_tokens=bound['remaining_tokens'], max_requests=bound['remaining_physical'],
        max_cost_cny=Decimal('10')-Decimal(bound['first_known_priced_cny']), ledger_path=ledger,
        billing_mode='development_unpriced', recovery_policy=LogicalRecoveryPolicy(typed.budget.recoveries, typed.budget.max_per_logical_request),
        prior_logical_attempts=read(bound['original_ledger'])['attempts'],
        run_authorization='company_profile_workpaper_development.2026-11-11')


def bind_b3(task_entry_hash):
    root = Path(read(POINTER)['root'])
    assert not (HERE/'a-r1-execution-freeze.json').exists() and not (root/'b-plan.json').exists()
    source = WORKSPACE/'research/company_profile/task_entry.py'
    assert sha(source) == task_entry_hash
    target = root/'snapshot/research/company_profile/task_entry.py'
    shutil.copyfile(source, target)
    assert sha(source) == sha(target) == task_entry_hash
    binding = HERE/'b-r1-b3-binding.json'
    if binding.exists():
        assert read(binding)['task_entry_sha256'] == task_entry_hash
    else:
        write(binding, dict(task='6.GL.R1', root=str(root), task_entry_sha256=task_entry_hash,
            state='B3_bound_waiting_B4_final_freeze', max_per_logical_request=3, model_calls=0))
    print(json.dumps(read(binding)))


def finalize(task_entry_hash, metric_format_hash):
    """A-approved B3/B4 hashes are required; never recopy other shared files."""
    draft = read(POINTER)
    root = Path(draft['root'])
    assert not (HERE/'a-r1-execution-freeze.json').exists() and not (root/'b-plan.json').exists()
    # B3 was already bound by its A-approved hash; later shared edits cannot refresh it.
    assert read(HERE/'b-r1-b3-binding.json')['task_entry_sha256'] == task_entry_hash
    assert sha(root/'snapshot/research/company_profile/task_entry.py') == task_entry_hash
    for relative, digest in draft['B2_owner_sha256'].items():
        assert sha(root/'snapshot'/relative) == digest
    shutil.copyfile(__file__, root/'snapshot/b-r1-operator.py')
    metric_source = WORKSPACE/'research/company_profile/workpaper_metric_format.py'
    assert sha(metric_source) == metric_format_hash
    shutil.copyfile(metric_source, root/'snapshot/research/company_profile/workpaper_metric_format.py')
    assert sha(metric_source) == sha(root/'snapshot/research/company_profile/workpaper_metric_format.py') == metric_format_hash
    # The runtime path is always the cloned snapshot, even during final binding.
    spec = importlib.util.spec_from_file_location('sixgl_r1_final_binding', root/'snapshot/b-r1-operator.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.finish_snapshot(task_entry_hash, metric_format_hash)


def finish_snapshot(task_entry_hash, metric_format_hash):
    root, base = load_base()
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.task_entry import CompanyProfileTaskPlan
    from research.company_profile.workpaper_llm import EARNING_CONSIDERATION_SECTION_GUIDE_VERSION
    assert EARNING_CONSIDERATION_SECTION_GUIDE_VERSION == GUIDE
    summary = read(HERE/'b-resource-summary.json')
    group_epoch = summary['original_group_started_epoch']
    first_companies = {row['instrument_id']: row for row in summary['companies']}
    sources = []
    for row in read(root/'b-sources.json'):
        stock = row['instrument_id']
        old = first_companies[stock]
        ledger = FIRST/'b-execution'/stock/'run/budget.json'
        prior = read(ledger)
        typed = base.typed_plan(row).model_dump(mode='json')
        typed['run_id'] = '6gl-r1-' + stock.replace('.', '-')
        typed['budget']['max_per_logical_request'] = 3
        typed = CompanyProfileTaskPlan.model_validate_json(json.dumps(typed)).model_dump(mode='json')
        if stock == '600977.SH':
            reader = CompanyProfileReadService(root/'b-output')
            review = reader.plan_review_recovery(stock, request_id='6gl-r1-saved-source-review')
            assert review['state'] == 'planned'
            typed.update(action='review_batch', review_plans=[review])
            typed = CompanyProfileTaskPlan.model_validate_json(json.dumps(typed)).model_dump(mode='json')
        first_cost = sum((Decimal(a['charged_cost_cny']) for a in prior['attempts']
            if a.get('charged_cost_cny') not in (None, 'unknown')), Decimal(0))
        cumulative = dict(original_ledger=str(ledger), original_ledger_sha256=sha(ledger),
            first_physical=prior['physical_requests'], first_tokens=prior['charged_tokens'], first_recoveries=old['recoveries'],
            first_known_priced_cny=str(first_cost), remaining_physical=10-prior['physical_requests'],
            remaining_tokens=1000000-prior['charged_tokens'], remaining_recoveries=3-old['recoveries'],
            original_started_marker=old['original_started_marker'], absolute_deadline_epoch=group_epoch+6000,
            deadline_basis='conservative earlier original group epoch+6000; A must explicitly freeze this bound',
            group_absolute_deadline_epoch=group_epoch+12600)
        assert cumulative['remaining_physical'] > 0 and cumulative['remaining_tokens'] > 0
        row = {**row, 'cumulative': cumulative, 'r1_mode': 'saved_review_only' if stock == '600977.SH' else 'source_and_downstream'}
        path = root/'b-plans'/f'{stock}.json'
        write(path, typed)
        row.update(plan_path=str(path), plan_sha256=sha(path))
        sources.append(row)
    _, config, _ = base.configuration()
    binding = base.runtime(config)
    binding['processing_identity']['section_guide_version'] = GUIDE
    write(root/'b-runtime.json', binding)
    write(root/'b-manifest.json', dict(task='6.GL.R1', companies=sources))
    integrity = {str(p.relative_to(root)): sha(p) for p in (root/'snapshot').rglob('*') if p.is_file()
        and '__pycache__' not in p.parts and 'log' not in p.parts}
    for name in ('b-assets.json', 'b-protection.json', 'b-sources.json', 'b-owner.json'):
        integrity[name] = sha(root/name)
    write(root/'b-integrity.json', integrity)
    limits = dict(base.LIMITS)
    limits['per_logical_recovery'] = 3
    write(root/'b-plan.json', dict(task='6.GL.R1', authorized=False, fixed_denominator=4, original_fixed_denominator=6,
        sources=sources, limits=limits, runtime=binding, section_guide_version=GUIDE,
        first_root=str(FIRST), first_seal_sha256=sha(HERE/'b-original-run-seal.json'),
        first_resource_summary_sha256=sha(HERE/'b-resource-summary.json'), cause_sha256=sha(HERE/'a-r1-cause.md'),
        B2_owner_sha256=read(POINTER)['B2_owner_sha256'],
        B3_owner_sha256=task_entry_hash, B4_owner_sha256=metric_format_hash,
        group_absolute_deadline_epoch=group_epoch+12600,
        roots=dict(temporary_db=str(root), output=str(root/'b-output'), checkpoint=str(root/'b-execution')),
        single_run_lock=str(root/'b-run.lock'), accounting='first immutable totals + R1 delta ledgers; prior attempts constrain recovery only'))
    write(HERE/'b-r1-plan-binding.json', dict(task='6.GL.R1', root=str(root), state='offline_bound_waiting_A_freeze',
        plan_sha256=sha(root/'b-plan.json'), integrity_sha256=sha(root/'b-integrity.json'), model_calls=0))
    print(json.dumps(read(HERE/'b-r1-plan-binding.json')))


def runtime():
    root, base = load_base()
    original_identity = base.identity
    def identity():
        return {**original_identity(), 'section_guide_version': GUIDE}
    base.identity = identity
    plan = read(root/'b-plan.json')
    ga, fy, fn = base.schedule()
    original_limits = dict(base.LIMITS)
    original_limits['per_logical_recovery'] = 3
    ga.LIMITS = original_limits
    def guard(freeze):
        base.integrity()
        verify_first()
        assert freeze['task'] == '6.GL.R1' and freeze['authorized'] is True and freeze['approval_reference'].strip()
        assert freeze['plan_sha256'] == sha(root/'b-plan.json') and freeze['integrity_sha256'] == sha(root/'b-integrity.json')
        assert freeze['first_seal_sha256'] == sha(HERE/'b-original-run-seal.json')
        assert freeze['cause_sha256'] == sha(HERE/'a-r1-cause.md') == plan['cause_sha256']
        assert freeze['source_freeze_sha256'] == sha(HERE/'a-source-freeze.json')
        assert freeze['runtime_stop_file'] == str(root/'a-stop.json')
        assert freeze['absolute_deadlines'] == {r['instrument_id']: r['cumulative']['absolute_deadline_epoch'] for r in plan['sources']}
        assert freeze['limits'] == plan['limits'] and tuple(r['instrument_id'] for r in plan['sources']) == STOCKS
        expected_references = read(HERE/'a-execution-freeze.json')['references']
        assert freeze['references'] == {stock:expected_references[stock] for stock in STOCKS}
        for binding in freeze['references'].values():
            assert sha(binding['path']) == binding['sha256']
        for relative, digest in read(POINTER)['movie_seed_sha256'].items():
            assert sha(root/relative) == digest
        for row in plan['sources']:
            assert sha(row['plan_path']) == row['plan_sha256']
            assert sha(row['cumulative']['original_ledger']) == row['cumulative']['original_ledger_sha256']
    base.guard = ga.guard = fy.guard = guard
    def labels(value):
        value = dict(value)
        if 'task' in value:
            value['task'] = '6.GL.R1'
        if 'fixed_denominator' in value:
            value['fixed_denominator'] = 4
        if 'allowance' in value:
            value['allowance'] = 'same_card_once_only_successor_of_first6'
        return value
    ga.save = lambda p, v: base.save(p, labels(v))
    ga.json = SimpleNamespace(loads=json.loads, dumps=json.dumps, dump=lambda v,*a,**kw:json.dump(labels(v),*a,**kw))
    fy.json = ga.json
    first_group_state = ga.group_state
    ga.group_state = lambda freeze, deadline: first_group_state(freeze, min(deadline,
        time.monotonic()+plan['group_absolute_deadline_epoch']-time.time()))
    base.current_freeze = {}

    async def phases(row, storage, config, access, budget, state, evidence):
        from research.company_profile.task_entry import CompanyProfileTaskPlan, _PlanProvider, _TaskReceiptTransport, _validate_route_snapshot
        from research.company_profile.operations import execute_published_task
        from utils.llm import LlmClient
        typed = CompanyProfileTaskPlan.model_validate_json(Path(row['plan_path']).read_text())
        client = LlmClient(config, physical_budget=budget)
        delegate = client.transport
        class GuardedTransport:
            async def send(self, url, headers, payload, timeout_seconds):
                response = await delegate.send(url, headers, payload, timeout_seconds)
                if response.status_code in (401, 403):
                    state.cancel_all('authentication_or_permission_failure')
                return response
            async def close(self):
                await delegate.close()
        def before_send():
            state.admit_send()
            if time.time() >= row['cumulative']['absolute_deadline_epoch']:
                budget.cancel('original_company_absolute_deadline')
                raise TimeoutError('original company absolute deadline exhausted')
            for route in (typed.extract, typed.review):
                _validate_route_snapshot(client.config, route)
        client.transport = _TaskReceiptTransport(GuardedTransport(), evidence/'wires', before_send=before_send)
        provider = _PlanProvider(client=client, profile=typed.extract.name, max_output_tokens=12000,
            timeout_seconds=typed.budget.logical_seconds, execution_authorization=dict(status='authorized', approval_reference=state.freeze['approval_reference']))
        provider.document_versions = typed.document_versions
        provider.route_specs = (typed.extract, typed.review)
        assert client.physical_budget is budget
        try:
            if row['r1_mode'] == 'source_and_downstream':
                result = await fn.original_phases(row=row, storage=storage, provider=provider, client=client, budget=budget,
                    identity=identity(), output_root=root/'b-output', checkpoint_root=root/'b-execution'/row['instrument_id'],
                    evidence_root=evidence, shared_asset_access=access)
            else:
                reviewed = await execute_published_task(action='review_batch', storage=storage, output_root=root/'b-output',
                    checkpoint_root=root/'b-execution'/row['instrument_id'], provider=provider, shared_asset_access=access,
                    processing_identity=identity(), execution_budget=budget, token_budget=budget.max_tokens,
                    instrument_ids=(row['instrument_id'],), knowledge_cutoff='2026-11-25', review_plans=tuple(typed.review_plans),
                    max_items=1, max_elapsed_seconds=budget.remaining_time(), reason='6.GL.R1 saved movie source review only')
                status = (reviewed.get('items') or [{}])[0].get('review_status')
                result = dict(instrument_id=row['instrument_id'], state='completed' if status in {'completed','completed_with_open_findings'} else 'failed',
                    review_status=status, action_states=dict(review_batch=reviewed))
            result['execution_root_key'] = fn.structured_execution_root(provider, root/'b-output', row['instrument_id'])
            return result
        except Exception as exc:
            return dict(instrument_id=row['instrument_id'], state='failed', error_type=type(exc).__name__,
                execution_root_key=fn.structured_execution_root(provider, root/'b-output', row['instrument_id']))
        finally:
            base.save(evidence/'budget.json', budget.snapshot())
            await client.close()

    def company(row, reference, state, config, research, access, temporary):
        from research.storage import ResearchStorageManager
        stock, bound = row['instrument_id'], row['cumulative']
        evidence = root/'b-execution'/stock/'run'
        evidence.mkdir(parents=True, exist_ok=True)
        write(evidence/'started.json', dict(task='6.GL.R1', instrument_id=stock, mode=row['r1_mode'],
            started_epoch=time.time(), original_cumulative=bound, same_card_successor=True))
        budget = None
        started = time.monotonic()
        result = dict(instrument_id=stock, state='failed')
        try:
            budget = budget_for(row, evidence/'budget.json', state.deadline)
            with state.lock:
                state.active[stock] = budget
            cfg = deepcopy(research)
            directory = root/'b-databases'/stock
            directory.mkdir(parents=True)
            for key in ('db_path','financials_db_path','valuation_db_path','interests_db_path'):
                setattr(cfg.storage, key, str(directory/'research.db'))
            cfg.storage.attach_quotes_db = False
            storage = ResearchStorageManager(cfg)
            storage.initialize()
            base.save(evidence/'official-metadata-seed.json', fn.seed_official_frontier(storage, row, access))
            result = asyncio.run(phases(row, storage, config, access, budget, state, evidence))
        except Exception as exc:
            result.update(state='failed', error_type=type(exc).__name__)
        finally:
            result.update(elapsed_seconds=time.monotonic()-started, original_cumulative=bound, budget=budget.snapshot() if budget else None)
            if budget:
                base.save(evidence/'budget.json', budget.snapshot())
            base.save(evidence/'result.json', result)
            with state.lock:
                state.active.pop(stock, None)
            state.complete(result)
        return result
    fy.run_company = company
    return root, base, ga, guard


def check():
    from collections import Counter
    root, base, ga, _ = runtime()
    base.integrity()
    verify_first()
    plan = read(root/'b-plan.json')
    first_runtime = read(FIRST/'b-runtime.json')
    assert plan['runtime']['route_snapshots'] == first_runtime['route_snapshots']
    assert plan['runtime']['members'] == first_runtime['members']
    assert sha(root/'snapshot/.env') == sha(FIRST/'snapshot/.env')
    assert base.identity()['section_guide_version'] == GUIDE
    movie_guides = []
    for relative, digest in read(POINTER)['movie_seed_sha256'].items():
        assert sha(root/relative) == digest
        generation = read(root/relative)['workpaper']['generation']
        movie_guides.append(generation.get('section_guide_version'))
    assert movie_guides and all(guide.endswith('.v6') for guide in movie_guides)
    row = next(r for r in plan['sources'] if r['instrument_id'] == '601688.SH')
    prior = read(row['cumulative']['original_ledger'])['attempts']
    logical = Counter(a.get('logical_request_id') or a.get('request_id') for a in prior)
    inherited_logical = next(key for key, count in logical.items() if key and count == 2)
    assert row['cumulative']['first_recoveries'] == 1
    with tempfile.TemporaryDirectory(prefix='b-r1-budget-check-', dir=root) as directory:
        budget = budget_for(row, Path(directory)/'synthetic-budget.json', time.monotonic()+900)
        assert budget.snapshot()['physical_requests'] == 0
        for index in range(2):
            budget.reserve(resource='offline-check', model='offline-check', profile='offline-check',
                payload=dict(max_tokens=1, messages=[]), request_id=f'offline-only-{index}', attempt=1,
                logical_request_id=inherited_logical)
        try:
            budget.reserve(resource='offline-check', model='offline-check', profile='offline-check',
                payload=dict(max_tokens=1, messages=[]), request_id='offline-only-refused', attempt=1,
                logical_request_id=inherited_logical)
        except Exception as exc:
            assert 'logical_recovery_already_used' in str(exc) or 'card_recovery_exhausted' in str(exc)
        else:
            raise AssertionError('inherited recovery was reset')
        assert budget.snapshot()['physical_requests'] == 2
    assert not (root/'b-execution/group-started.json').exists()
    proof = dict(task='6.GL.R1', state='offline_checked_waiting_A_freeze', new_model_calls=0, network_calls=0,
        first_seal_unchanged=True, same_routes_members_env=True, explicit_v7=True, movie_generation_guides_unchanged=movie_guides,
        inherited_recovery_check=dict(first_recoveries=1, allowed_new_synthetic_recoveries=2, next_refused=True,
            ledger_contains_deltas_only=True, business_markers_consumed=0, temporary_check_removed=True),
        plan_sha256=sha(root/'b-plan.json'), integrity_sha256=sha(root/'b-integrity.json'),
        original_deadlines={r['instrument_id']:r['cumulative']['absolute_deadline_epoch'] for r in plan['sources']})
    write(HERE/'b-r1-check.json', proof)
    print(json.dumps(proof))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('prepare','bind-b3','finalize','check','run'))
    parser.add_argument('--task-entry-sha256')
    parser.add_argument('--metric-format-sha256')
    parser.add_argument('--freeze', type=Path)
    args = parser.parse_args()
    assert os.path.ismount(BAK) and all(os.environ.get(k) == str(BAK) for k in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'))
    if args.mode == 'run':
        assert args.freeze, 'A freeze required'
        root, base, ga, guard = runtime()
        freeze = read(args.freeze)
        base.current_freeze = freeze
        guard(freeze)
        ga.run(args.freeze)
    else:
        with patch.object(socket,'getaddrinfo',denied), patch.object(socket.socket,'connect',denied), patch.object(socket.socket,'connect_ex',denied):
            if args.mode == 'prepare':
                prepare()
            elif args.mode == 'bind-b3':
                assert args.task_entry_sha256, 'A-approved B3 source hash required'
                bind_b3(args.task_entry_sha256)
            elif args.mode == 'finalize':
                assert args.task_entry_sha256 and args.metric_format_sha256, 'A-approved B3/B4 source hashes required'
                finalize(args.task_entry_sha256, args.metric_format_sha256)
            else:
                check()
