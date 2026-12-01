"""6.GJ metadata-only terminal collector over existing GF/GH readers.

Waits for the terminal and released original run lock. Never sends a model,
judges source semantics, publishes to main, or deletes the real runtime root.
"""
from __future__ import annotations

import argparse
from collections import Counter
import fcntl
import importlib.util
import json
from pathlib import Path
import tempfile
import time

HERE = Path(__file__).resolve().parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


op = load('sixgj_postrun_parameters', HERE / 'b-operator.py')
metadata = load('sixgj_saved_resource_metadata', op.GF / 'b-postrun-resource.py')
read, sha = metadata.read, metadata.sha


def triple_read():
    """Read isolated raw6 only; discard export copies, keep only equality/hashes."""
    from research.company_profile.reads import CompanyProfileReadService
    reader = CompanyProfileReadService(op.OUTPUT)
    queried = reader.query(op.STOCKS)
    with tempfile.TemporaryDirectory(prefix='company-profile-6gj-postrun-export-') as directory:
        exported = reader.export(op.STOCKS, export_directory=Path(directory) / 'export')
        fresh = CompanyProfileReadService(op.OUTPUT).query(op.STOCKS)
        equal = queried['profiles'] == exported['profiles'] == fresh['profiles']
        files = [p for p in Path(directory).rglob('*') if p.is_file()]
        temporary = dict(files=len(files), bytes=sum(p.stat().st_size for p in files))
        profiles = {p['instrument_id']: op.jd(p) for p in queried['profiles']}
    assert not Path(directory).exists()
    return dict(query_export_fresh_equal=equal, profile_sha256=profiles,
        missing_instrument_ids=queried['missing_instrument_ids'],
        source_root=str(op.OUTPUT), main_root_read=False, export_copies_removed=temporary)


def collect(private):
    terminal_path = op.CHECKPOINT / 'group-result.json'
    if not terminal_path.is_file():
        return dict(task='6.GJ', state='pending_terminal', output_written=False)
    assert private.parent == op.ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gj-')
    with (private / 'run.lock').open('rb') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(task='6.GJ', state='pending_run_lock_release', output_written=False)
        return collect_locked(private, terminal_path)


def collect_locked(private, terminal_path):
    target, seal_path = HERE / 'b-resource-summary.json', HERE / 'b-original-run-seal.json'
    if target.exists():
        previous = read(target)
        assert previous['terminal']['sha256'] == sha(terminal_path)
        assert previous['original_run_seal']['sha256'] == sha(seal_path)
        assert all(sha(op.ROOT / p) == h for p, h in read(seal_path)['manifest'].items())
        return dict(task='6.GJ', state='already_collected', path=str(target), sha256=sha(target))
    assert not seal_path.exists(), 'partial collection requires A inspection; never overwrite'
    freeze, plan, terminal = [read(p) for p in (HERE / 'a-execution-freeze.json', op.PLAN, terminal_path)]
    op.guard(freeze)
    marker = read(op.CHECKPOINT / 'group-started.json')
    assert marker['task'] == '6.GJ' and marker['plan_sha256'] == sha(op.PLAN)
    results = {row['instrument_id']: row for row in terminal['results']}
    unstarted = terminal.get('unstarted', [])
    assert set(results) | set(unstarted) == set(op.STOCKS) and not set(results) & set(unstarted)
    companies = []
    for source in plan['sources']:
        stock = source['instrument_id']
        run = op.CHECKPOINT / stock / 'run'
        ledger, result_path = run / 'budget.json', run / 'result.json'
        budget = read(ledger) if ledger.is_file() else {}
        result = read(result_path) if result_path.is_file() else results.get(stock, {})
        attempts = budget.get('attempts', [])
        logical = Counter(a.get('logical_request_id') or a.get('request_id') for a in attempts)
        usage = [a.get('usage') for a in attempts]
        known = [u for u in usage if isinstance(u, dict) and isinstance(u.get('total_tokens'), int)]
        disk, proof_path = run / 'review-plan.json', run / 'b-review-plan-disk-read.json'
        proof = read(proof_path) if proof_path.exists() else None
        if proof:
            assert proof['sha256'] == sha(disk) and proof['reloaded_before_review_batch'] and proof['same_saved_plan']
        companies.append(dict(instrument_id=stock, document_version=source['document_version'],
            started=(run / 'started.json').exists(), unstarted=stock in unstarted,
            terminal_state=result.get('state'), review_status=result.get('review_status'),
            error_type=result.get('error_type'), failure_code=result.get('failure_code'),
            elapsed_seconds=result.get('elapsed_seconds'), execution_root_key=result.get('execution_root_key'),
            stage_results={name: {k: v.get(k) for k in ('state', 'action', 'processed', 'failed') if k in v}
                for name, v in result.get('action_states', {}).items()},
            first=metadata.saved_profile(run / 'first-api.json'), final=metadata.saved_profile(run / 'automatic-final-api.json'),
            review_plan_disk_proof=proof,
            physical_requests=budget.get('physical_requests', 0), charged_tokens=budget.get('charged_tokens', 0),
            ledger_present=bool(budget), recoveries=sum(n - 1 for request, n in logical.items() if request),
            actual_supplier_total_tokens=sum(u['total_tokens'] for u in known),
            supplier_usage_known_attempts=len(known), supplier_usage_unknown_attempts=len(attempts) - len(known),
            charged_cost_cny=budget.get('charged_cost_cny', 'unknown'), cost_status=budget.get('cost_status', 'unknown'),
            ledger_stopped_reason=budget.get('stopped_reason'),
            ledger=dict(path=str(ledger), sha256=sha(ledger) if ledger.exists() else None),
            result=dict(path=str(result_path), sha256=sha(result_path) if result_path.exists() else None),
            attempt_metadata=[{k: a.get(k) for k in ('sequence', 'logical_request_id', 'request_id',
                'profile', 'source_label', 'model', 'attempt', 'status', 'finish_reason', 'charged_tokens', 'cost_status', 'usage')}
                for a in attempts],
            wire_receipts=[metadata.wire_metadata(p) for p in sorted((run / 'wires').glob('*.json'))]))
    totals = {k: sum(c[k] for c in companies) for k in ('physical_requests', 'charged_tokens', 'recoveries',
        'actual_supplier_total_tokens', 'supplier_usage_known_attempts', 'supplier_usage_unknown_attempts')}
    totals.update(cost_cny='unknown', within_group_limits=totals['physical_requests'] <= op.LIMITS['group_physical']
        and totals['charged_tokens'] <= op.LIMITS['group_tokens'])
    consistency, protection = triple_read(), op.protected()
    paths = {p for name in ('execution', 'raw6', 'plans') for p in (HERE / name).rglob('*')
        if p.is_file() and p.suffix not in {'.lock', '.tmp'} and not p.name.startswith('.nfs')}
    paths.update(HERE / name for name in ('b-operator.py', 'b-offline-check.py', 'b-saved-input-check.py',
        'b-plan.json', 'b-source-manifest.json', 'b-protection-baseline.json', 'b-readiness.json',
        'a-source-freeze.json', 'a-execution-freeze.json', 'b-network-preflight.json'))
    paths.add(op.CARD)
    assert all(p.is_file() for p in paths)
    manifest = {str(p.relative_to(op.ROOT)): sha(p) for p in sorted(paths)}
    assert all(sha(op.ROOT / p) == h for p, h in manifest.items()), 'terminal files still changing'
    seal = dict(task='6.GJ', original_run_only=True, manifest=manifest, file_count=len(paths),
        file_bytes=sum(p.stat().st_size for p in paths), terminal_sha256=sha(terminal_path),
        plan_sha256=sha(op.PLAN), runtime_bundle_sha256=plan['runtime']['bundle_sha256'])
    with seal_path.open('x', encoding='utf-8') as stream:
        json.dump(seal, stream, ensure_ascii=False, indent=2)
    summary = dict(task='6.GJ', state='terminal_resources_and_originals_sealed', fixed_denominator=6,
        resource_only=True, new_model_calls=0, collector_network_calls=0, semantic_verdicts_created=0,
        main_writes=0, companies=companies, totals=totals, consistency=consistency,
        terminal=dict(path=str(terminal_path), sha256=sha(terminal_path)),
        wall_seconds=terminal.get('wall_seconds'), business_seconds=terminal.get('business_seconds'),
        source_idle_wait_seconds=terminal.get('source_idle_wait_seconds'), unstarted=unstarted,
        stop_reason=terminal.get('stop_reason'), protection=protection,
        original_run_seal=dict(path=str(seal_path), sha256=sha(seal_path)),
        private_root=str(private), private_cleanup_authorized=False,
        limits='Execution/read consistency only; model correctness, API, publication and Git belong to A.')
    with target.open('x', encoding='utf-8') as stream:
        json.dump(summary, stream, ensure_ascii=False, indent=2)
    return dict(task='6.GJ', state=summary['state'], path=str(target), sha256=sha(target),
        totals=totals, query_export_fresh_equal=consistency['query_export_fresh_equal'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--private-root', type=Path, required=True)
    parser.add_argument('--watch', action='store_true')
    args = parser.parse_args()
    with op.gh.offline():
        while True:
            result = collect(args.private_root.resolve())
            if not args.watch or result.get('state') not in {'pending_terminal', 'pending_run_lock_release'}:
                break
            marker = read(op.CHECKPOINT / 'group-started.json')
            if time.time() > marker['started_epoch'] + op.LIMITS['group_seconds'] + 60:
                raise TimeoutError('not terminal within frozen group window; no seal or cleanup')
            time.sleep(10)
        print(json.dumps(result, ensure_ascii=False))
