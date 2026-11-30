"""6.GH terminal metadata collector. Read-only until one new B receipt/seal.

No business database, semantic audit, model client or network is used. GF's
existing saved-profile/wire metadata readers are reused unchanged.
"""
from __future__ import annotations

import argparse
from collections import Counter
import fcntl
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = Path('/home/python/Quote')


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


op = load('sixgh_postrun_parameters', HERE / 'b_operator.py')
gf = load('sixgh_postrun_gf_metadata', op.GF / 'b-postrun-resource.py')
read, sha = gf.read, gf.sha


def record_metadata(profile):
    if not profile['available']:
        return dict(available=False, work_id=None, path=None, sha256=None)
    work_id = profile['latest_reading_work_id']
    path = op.OUTPUT / 'company_profile_common_core.v1' / (work_id + '.json')
    return dict(available=path.is_file(), work_id=work_id, path=str(path),
        sha256=sha(path) if path.is_file() else None)


def collect(runtime_root):
    terminal_path = op.CHECKPOINT / 'group-result.json'
    if not terminal_path.is_file():
        return dict(task='6.GH', state='pending_terminal', output_written=False)
    assert runtime_root.parent == ROOT / 'data/QuoteBak'
    assert runtime_root.name.startswith('company-profile-6gh-b-run-')
    with (runtime_root / 'run.lock').open('rb') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(task='6.GH', state='pending_run_lock_release', output_written=False)
        return collect_locked(runtime_root, terminal_path)


def collect_locked(runtime_root, terminal_path):
    target = HERE / 'b-resource-summary.json'
    if target.exists():
        existing = read(target)
        assert existing['terminal']['sha256'] == sha(terminal_path)
        return dict(task='6.GH', state='already_collected', path=str(target), sha256=sha(target))
    freeze, plan, terminal = [read(p) for p in (HERE / 'a-execution-freeze.json', op.PLAN, terminal_path)]
    op.guard(freeze)
    protection = op.protected()
    marker = read(op.CHECKPOINT / 'group-started.json')
    assert marker['task'] == '6.GH' and marker['plan_sha256'] == sha(op.PLAN)
    results = {row['instrument_id']: row for row in terminal['results']}
    unstarted = terminal.get('unstarted', [])
    assert set(results) | set(unstarted) == set(op.STOCKS)
    companies = []
    for source in plan['sources']:
        stock = source['instrument_id']
        run = op.CHECKPOINT / stock / 'run'
        budget_path, result_path = run / 'budget.json', run / 'result.json'
        budget = read(budget_path) if budget_path.is_file() else {}
        result = read(result_path) if result_path.is_file() else results.get(stock, {})
        attempts = budget.get('attempts', [])
        logical = Counter(a.get('logical_request_id') or a.get('request_id') for a in attempts)
        first, final = [gf.saved_profile(run / name) for name in ('first-api.json', 'automatic-final-api.json')]
        disk_path, receipt_path = run / 'review-plan.json', run / 'b-review-plan-disk-read.json'
        disk_receipt = read(receipt_path) if receipt_path.is_file() else None
        if disk_receipt is not None:
            assert disk_receipt['sha256'] == sha(disk_path)
            assert disk_receipt['reloaded_before_review_batch'] and disk_receipt['same_saved_plan']
        usage = [a.get('usage') for a in attempts]
        usage_known = [u for u in usage if isinstance(u, dict) and u.get('total_tokens') is not None]
        companies.append(dict(instrument_id=stock, document_version=source['document_version'],
            started=(run / 'started.json').is_file(), terminal_state=result.get('state'),
            review_status=result.get('review_status'), failure_code=result.get('failure_code'),
            error_type=result.get('error_type'), first_readable=result.get('first_readable'),
            stage_results={stage: {k: value.get(k) for k in ('state', 'action', 'processed', 'failed') if k in value}
                for stage, value in result.get('action_states', {}).items()},
            first=first, final=final, first_record=record_metadata(first), final_record=record_metadata(final),
            review_plan=dict(path=str(disk_path), sha256=sha(disk_path) if disk_path.is_file() else None,
                disk_reloaded=disk_receipt is not None, proof=disk_receipt),
            physical_requests=budget.get('physical_requests', 0), charged_tokens=budget.get('charged_tokens', 0),
            recoveries=sum(n - 1 for request, n in logical.items() if request),
            recovery_basis='extra physical attempts for each saved logical_request_id, fallback request_id',
            actual_supplier_total_tokens=sum(u['total_tokens'] for u in usage_known),
            supplier_usage_known_attempts=len(usage_known), supplier_usage_unknown_attempts=len(attempts) - len(usage_known),
            charged_cost_cny=budget.get('charged_cost_cny', 'unknown'), cost_status=budget.get('cost_status', 'unknown'),
            elapsed_seconds=result.get('elapsed_seconds'), ledger_stopped_reason=budget.get('stopped_reason'),
            ledger=dict(path=str(budget_path), sha256=sha(budget_path) if budget_path.is_file() else None),
            result=dict(path=str(result_path), sha256=sha(result_path) if result_path.is_file() else None),
            attempt_metadata=[{k: a.get(k) for k in ('sequence', 'logical_request_id', 'request_id', 'profile',
                'source_label', 'model', 'attempt', 'status', 'finish_reason', 'charged_tokens', 'cost_status', 'usage')}
                for a in attempts],
            wire_receipts=[gf.wire_metadata(p) for p in sorted((run / 'wires').glob('*.json'))]))
    totals = {key: sum(c[key] for c in companies) for key in ('physical_requests', 'charged_tokens',
        'recoveries', 'actual_supplier_total_tokens', 'supplier_usage_known_attempts', 'supplier_usage_unknown_attempts')}
    totals['cost_cny'] = 'unknown'  # Existing price tables are empty for this run.
    assert totals['physical_requests'] <= 40 and totals['charged_tokens'] <= 4000000
    files = {p for name in ('execution', 'raw4', 'plans') for p in (HERE / name).rglob('*') if p.is_file()}
    files.update(HERE / name for name in ('b_operator.py', 'b-offline-check.py', 'b-plan.json',
        'b-source-manifest.json', 'b-protection-baseline.json', 'a-source-freeze.json',
        'a-execution-freeze.json', 'b-network-preflight.json') if (HERE / name).is_file())
    seal_path = HERE / 'b-original-run-seal.json'
    assert not seal_path.exists()
    seal = dict(task='6.GH', original_run_only=True, new_model_calls=0,
        manifest={str(p.relative_to(ROOT)): sha(p) for p in sorted(files)},
        file_count=len(files), file_bytes=sum(p.stat().st_size for p in files),
        plan_sha256=sha(op.PLAN), terminal_sha256=sha(terminal_path),
        runtime_bundle_sha256=plan['runtime']['bundle_sha256'])
    summary = dict(task='6.GH', state='terminal_resource_collection_complete', fixed_denominator=4,
        resource_only=True, semantic_verdicts_created=0, new_model_calls=0, collector_network_calls=0,
        main_research_writes=0, knowledge_cutoff=op.CUTOFF, companies=companies, totals=totals,
        terminal=dict(path=str(terminal_path), sha256=sha(terminal_path)),
        wall_seconds=terminal.get('wall_seconds'), business_seconds=terminal.get('business_seconds'),
        source_idle_wait_seconds=terminal.get('source_idle_wait_seconds'),
        unstarted=unstarted, stop_reason=terminal.get('stop_reason'), protection=protection,
        original_run_seal=dict(path=str(seal_path), sha256=None),
        runtime_root=str(runtime_root), runtime_cleanup_authorized=False,
        original_GF_helpers='saved_profile/wire_metadata only; no old hardcoded20 collector or old lock path',
        profile_consistency_scope='Existing saved first/final metadata and disk-plan proof only; no semantic judgment or live HTTP claim.')
    with seal_path.open('x', encoding='utf-8') as stream:
        json.dump(seal, stream, ensure_ascii=False, indent=2)
    summary['original_run_seal']['sha256'] = sha(seal_path)
    with target.open('x', encoding='utf-8') as stream:
        json.dump(summary, stream, ensure_ascii=False, indent=2)
    return dict(task='6.GH', state=summary['state'], path=str(target), sha256=sha(target), totals=totals)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--runtime-root', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(collect(args.runtime_root.resolve()), ensure_ascii=False))
