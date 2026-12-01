"""One R1 adapter: original TaskService phases with original cumulative limits.

Only A invokes run after a new freeze. No first-run files or main data are written.
"""
from __future__ import annotations

import argparse
import asyncio
from copy import deepcopy
from decimal import Decimal
import importlib.util
import json
import os
from pathlib import Path
import shutil
import time
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('sixgj_r1_first_parameters', HERE / 'b-operator.py')
first = importlib.util.module_from_spec(spec)
spec.loader.exec_module(first)
ROOT, STOCKS = first.ROOT, first.STOCKS[:5]
R1 = HERE / 'b-r1'
PLAN = HERE / 'b-r1-plan.json'
SCOPE = HERE / 'a-r1-scope.md'
CHECKPOINT = R1 / 'execution'
RAW = R1 / 'raw6/company_profile_common_core.v1'
REVIEW_ONLY = {'000058.SZ'}
read, sha, jd = first.read, first.sha, first.jd


def save(path, value):
    from research.company_profile.task_entry import _save_result
    path = Path(path).resolve()
    assert path.is_relative_to(R1) or path.parent == HERE and path.name.startswith('b-r1-')
    path.parent.mkdir(parents=True, exist_ok=True)
    _save_result(path, value)


def identity():
    from research.company_profile.workpaper_llm import EARNING_FIRST_SECTION_GUIDE_VERSION, NESTED_NUMBERING_PREPROCESSING_VERSION
    return {**first.identity(), 'section_guide_version': EARNING_FIRST_SECTION_GUIDE_VERSION,
        'preprocessing_version': NESTED_NUMBERING_PREPROCESSING_VERSION}


def original_limits(row, *, now=None):
    """A chose the earlier original group epoch +6000 for every R1 company."""
    run = first.CHECKPOINT / row['instrument_id'] / 'run'
    ledger = run / 'budget.json'
    budget = read(ledger)
    group_epoch = read(first.CHECKPOINT / 'group-started.json')['started_epoch']
    deadline = group_epoch + 6000
    physical, tokens = budget['physical_requests'], budget['charged_tokens']
    return dict(original_ledger=str(ledger), original_ledger_sha256=sha(ledger),
        original_group_start_epoch=group_epoch, absolute_deadline_epoch=deadline,
        group_absolute_deadline_epoch=group_epoch + 12600,
        remaining_seconds_at_check=max(0, deadline - (time.time() if now is None else now)),
        first_physical=physical, first_tokens=tokens, remaining_physical=10 - physical,
        remaining_tokens=1000000 - tokens,
        first_known_priced_cny=str(sum((Decimal(a['charged_cost_cny']) for a in budget['attempts']
            if a.get('charged_cost_cny') not in (None, 'unknown')), Decimal(0))))


def budget_for(row, ledger, group_deadline):
    from utils.llm.budget import LlmRunBudget, LogicalRecoveryPolicy
    bound = row['cumulative']
    assert sha(bound['original_ledger']) == bound['original_ledger_sha256']
    left = min(bound['absolute_deadline_epoch'], bound['group_absolute_deadline_epoch']) - time.time()
    if left <= 0 or bound['remaining_physical'] <= 0 or bound['remaining_tokens'] <= 0:
        raise ValueError('original cumulative budget/deadline exhausted; no new window')
    return LlmRunBudget(deadline=min(time.monotonic() + left, group_deadline), prices={},
        max_tokens=bound['remaining_tokens'], max_requests=bound['remaining_physical'],
        max_cost_cny=Decimal('10') - Decimal(bound['first_known_priced_cny']),
        ledger_path=ledger, billing_mode='development_unpriced',
        recovery_policy=LogicalRecoveryPolicy(3, 1),
        prior_logical_attempts=read(bound['original_ledger'])['attempts'],
        run_authorization='company_profile_workpaper_development.2026-11-11')


def phase_save(path, value):
    # Canonical records/wires carry full content. Do not duplicate full profiles here.
    if Path(path).name in {'first-api.json', 'automatic-final-api.json'}:
        value = {k: value.get(k) for k in ('available', 'report', 'base_work_id', 'latest_reading_work_id')}
    save(path, value)
    if Path(path).name == 'review-plan.json':
        restored = read(path)
        assert restored == value
        value.clear(); value.update(restored)
        save(Path(path).with_name('b-review-plan-disk-read.json'), dict(path=str(path), sha256=sha(path),
            reloaded_before_review_batch=True, same_saved_plan=True, model_input_added=False))


def guard(freeze):
    assert freeze.get('task') == '6.GJ.R1' and freeze.get('authorized') is True
    assert freeze.get('approval_reference', '').strip()
    assert freeze['plan_sha256'] == sha(PLAN) and freeze['scope_sha256'] == sha(SCOPE)
    assert freeze['runtime_stop_file'] == str(R1 / 'a-stop.json')
    plan = read(PLAN)
    assert tuple(r['instrument_id'] for r in plan['sources']) == STOCKS
    assert all(sha(p) == h for p, h in plan['runtime']['files_sha256'].items())
    assert all(sha(ROOT / p) == h for p, h in read(HERE / 'b-original-run-seal.json')['manifest'].items())
    first.protected()
    for row in plan['sources']:
        bound = row['cumulative']
        assert sha(bound['original_ledger']) == bound['original_ledger_sha256']
        assert sha(row['pdf']) == row['document_version'] and sha(row['cache_path']) == row['cache_sha256']


async def phases(row, storage, config, access, budget, state, output, run):
    from research.company_profile.operations import execute_published_task
    from research.company_profile.task_entry import _PlanProvider, _TaskReceiptTransport
    from utils.llm import LlmClient
    client = LlmClient(config, physical_budget=budget)
    delegate = client.transport
    class Guarded:
        async def send(self, url, headers, payload, timeout_seconds):
            state.admit_send()
            if time.time() >= row['cumulative']['absolute_deadline_epoch']:
                raise ValueError('original company deadline exhausted')
            snapshot = budget.snapshot()
            assert row['cumulative']['first_physical'] + snapshot['physical_requests'] <= 10
            assert row['cumulative']['first_tokens'] + snapshot['charged_tokens'] <= 1000000
            response = await delegate.send(url, headers, payload, timeout_seconds)
            if response.status_code in (401, 403):
                state.cancel_all('authentication_or_permission_failure')
            return response
        async def close(self):
            await delegate.close()
    client.transport = _TaskReceiptTransport(Guarded(), run / 'wires')
    provider = _PlanProvider(client=client, profile='semantic_extraction__deepseek',
        max_output_tokens=12000, timeout_seconds=2450,
        execution_authorization={'status': 'authorized', 'approval_reference': state.freeze['approval_reference']})
    provider.document_versions = {row['instrument_id']: row['document_version']}
    module = scheduler().adapter()
    try:
        if row['r1_mode'] == 'source_and_downstream':
            result = await module.original().original_phases(row=row, storage=storage, provider=provider,
                client=client, budget=budget, identity=identity(), output_root=output,
                checkpoint_root=CHECKPOINT / row['instrument_id'], evidence_root=run, shared_asset_access=access)
        else:
            plan = read(row['review_plan_path'])
            assert jd(plan) == row['review_plan_hash']
            action_result = await execute_published_task(action='review_batch', review_plans=(plan,), storage=storage,
                output_root=output, checkpoint_root=CHECKPOINT / row['instrument_id'], provider=provider,
                shared_asset_access=access, processing_identity=identity(), execution_budget=budget,
                token_budget=budget.max_tokens, knowledge_cutoff=first.CUTOFF,
                max_elapsed_seconds=budget.remaining_time(), reason='6.GJ R1 saved current draft source review')
            status = (action_result.get('items') or [{}])[0].get('review_status')
            result = dict(instrument_id=row['instrument_id'], state='completed' if status in
                {'completed', 'completed_with_open_findings'} else 'failed', review_status=status,
                action_states={'review_batch': action_result})
        result['execution_root_key'] = module.original().structured_execution_root(provider, output, row['instrument_id'])
        return result
    except Exception as exc:
        return dict(instrument_id=row['instrument_id'], state='failed', error_type=type(exc).__name__,
            error=str(exc), execution_root_key=module.original().structured_execution_root(provider, output, row['instrument_id']))
    finally:
        save(run / 'budget.json', budget.snapshot())
        await client.close()


def run_company(row, reference, state, config, research, access, private):
    from research.storage import ResearchStorageManager
    stock = row['instrument_id']; run = CHECKPOINT / stock / 'run'
    run.mkdir(parents=True, exist_ok=True)
    with (run / 'started.json').open('x', encoding='utf-8') as stream:
        json.dump(dict(instrument_id=stock, mode=row['r1_mode'], first_start=row['cumulative'],
            reference_hash_only=reference, started_epoch=time.time()), stream)
    started = time.monotonic(); budget = None
    result = dict(instrument_id=stock, state='failed')
    try:
        budget = budget_for(row, run / 'budget.json', state.deadline)
        directory = private / stock; directory.mkdir()
        cfg = deepcopy(research)
        for key in ('db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path'):
            setattr(cfg.storage, key, str(directory / 'research.db'))
        cfg.storage.attach_quotes_db = False
        storage = ResearchStorageManager(cfg); storage.initialize()
        scheduler().adapter().original().seed_official_frontier(storage, row, access)
        output = private / 'output'
        result = asyncio.run(phases(row, storage, config, access, budget, state, output, run))
    except Exception as exc:
        result.update(state='failed', error_type=type(exc).__name__, error=str(exc))
    finally:
        # Also preserve a readable first draft if a later stage raised.
        for path in (private / 'output/company_profile_common_core.v1').glob('bp-work-*.json'):
            record = read(path)
            if record['report']['instrument_id'] == stock and path.name not in row.get('seed_names', []):
                target = RAW / path.name
                if not target.exists():
                    target.parent.mkdir(parents=True, exist_ok=True); shutil.copy2(path, target)
        result.update(elapsed_seconds=time.monotonic() - started, original_cumulative=row['cumulative'],
            budget=budget.snapshot() if budget else None)
        save(run / 'result.json', result)
        state.complete(result)
    print(json.dumps(dict(completed=stock, state=result['state'], r1_mode=row['r1_mode']), ensure_ascii=False), flush=True)
    return result


_scheduler = None
def scheduler():
    global _scheduler
    if _scheduler is None:
        ga = first.gh.schedule()
        ga.HERE, ga.PLAN, ga.MANIFEST = R1, PLAN, first.MANIFEST
        ga.OUTPUT, ga.CHECKPOINT, ga.LIMITS = RAW.parent, CHECKPOINT, first.LIMITS
        ga.guard, ga.protected, ga.runtime_binding = guard, first.protected, lambda config: read(PLAN)['runtime']
        ga.save = lambda path, value: save(path, {**value, 'task': '6.GJ.R1',
            **({'fixed_denominator': 5} if 'fixed_denominator' in value else {})})
        ga.json = SimpleNamespace(loads=json.loads, dumps=json.dumps,
            dump=lambda value, *args, **kwargs: json.dump({**value, 'task': '6.GJ.R1'}, *args, **kwargs))
        original_state = ga.group_state
        ga.group_state = lambda freeze, deadline: original_state(freeze, min(deadline,
            time.monotonic() + read(PLAN)['group_absolute_deadline_epoch'] - time.time()))
        module = ga.adapter()
        module.HERE, module.PLAN, module.CHECKPOINT = R1, PLAN, CHECKPOINT
        module.identity, module.guard, module.run_company = identity, guard, run_company
        module.runtime_binding = lambda config: read(PLAN)['runtime']
        module.original().save = phase_save
        _scheduler = ga
    return _scheduler


def prepare():
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_review import CURRENT_DRAFT_REVIEW_POLICY
    assert not (CHECKPOINT / 'group-started.json').exists()
    assert not (HERE / 'a-r1-execution-freeze.json').exists() and not (R1 / 'a-execution-freeze.json').exists()
    sources = []
    reader = CompanyProfileReadService(first.OUTPUT)
    for row in read(first.PLAN)['sources']:
        if row['instrument_id'] not in STOCKS:
            continue
        row = dict(row, cumulative=original_limits(row), r1_mode='review_current' if row['instrument_id'] in REVIEW_ONLY else 'source_and_downstream')
        if row['instrument_id'] in REVIEW_ONLY:
            profile = read(first.CHECKPOINT / row['instrument_id'] / 'run/automatic-final-api.json')
            plan = reader.plan_review_recovery(row['instrument_id'], request_id='6gj-r1-' + row['instrument_id'].replace('.', '-'),
                reading_work_id=profile['latest_reading_work_id'], source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)
            assert plan['state'] == 'planned'
            path = R1 / 'plans' / (row['instrument_id'] + '.json'); save(path, plan)
            seeds = [p for p in (first.OUTPUT / 'company_profile_common_core.v1').glob('bp-work-*.json')
                if read(p)['report']['instrument_id'] == row['instrument_id']]
            row.update(review_plan_path=str(path), review_plan_hash=jd(plan),
                seed_paths={str(p): sha(p) for p in seeds}, seed_names=[p.name for p in seeds])
        sources.append(row)
    files = {p: sha(p) for p in read(first.PLAN)['runtime']['files_sha256']}
    for p in (Path(__file__), HERE / 'b-r1-offline-check.py', SCOPE):
        files[str(p)] = sha(p)
    runtime = {**read(first.PLAN)['runtime'], 'files_sha256': files, 'bundle_sha256': jd(files),
        'identity': identity(), 'identity_sha256': jd(identity())}
    save(PLAN, dict(task='6.GJ.R1', fixed_denominator=5, original_fixed_denominator=6,
        excluded_without_transfer=['000069.SZ'], sources=sources, runtime=runtime,
        limits=first.LIMITS, group_absolute_deadline_epoch=sources[0]['cumulative']['group_absolute_deadline_epoch'],
        roots=dict(temporary_db='A_supplied_fresh_QuoteBak_R1_root'), single_run_lock='A_supplied_root/run.lock',
        cumulative_accounting='first ledger remains immutable; new budget caps are only original residuals',
        first_run_seal_sha256=sha(HERE / 'b-original-run-seal.json'), scope_sha256=sha(SCOPE),
        source_references='first frozen references hashes only; never read answers'))
    return dict(task='6.GJ.R1', state='offline_prepared_waiting_A_freeze', plan_sha256=sha(PLAN),
        scope_sha256=sha(SCOPE), sources=[dict(instrument_id=r['instrument_id'], mode=r['r1_mode'],
            cumulative=r['cumulative']) for r in sources])


def run(freeze, private):
    guard(read(freeze))
    assert private.parent == ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gj-r1-')
    assert private.is_dir() and not any(private.iterdir())
    output = private / 'output/company_profile_common_core.v1'; output.mkdir(parents=True)
    for row in read(PLAN)['sources']:
        for path, digest in row.get('seed_paths', {}).items():
            assert sha(path) == digest
            shutil.copy2(path, output / Path(path).name)
    ga = scheduler()
    disk_read = read
    def runtime_read(path):
        value = disk_read(path)
        if Path(path) == PLAN:
            value['roots']['temporary_db'] = str(private)
            value['single_run_lock'] = str(private / 'run.lock')
        return value
    ga.read = runtime_read
    ga.run(freeze)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'run'))
    parser.add_argument('--freeze', type=Path)
    parser.add_argument('--private-root', type=Path)
    args = parser.parse_args()
    if args.action == 'prepare':
        with first.gh.offline():
            result = prepare()
        print(json.dumps(result, ensure_ascii=False))
    else:
        assert args.freeze and args.private_root
        run(args.freeze.resolve(), args.private_root.resolve())
