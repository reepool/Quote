"""6.GI terminal resource metadata and immutable original-run seal; no suppliers."""
from __future__ import annotations

import argparse
from collections import Counter
import importlib.util
from pathlib import Path
import time

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('six_gi_postrun_parameters', HERE / 'b_operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)
read, sha, jd = op.read, op.sha, op.jd


def accounting(budget):
    attempts = budget.get('attempts', [])
    logical = Counter(a.get('logical_request_id') or a.get('request_id') for a in attempts)
    usage = [a.get('usage') for a in attempts]
    known = [u for u in usage if isinstance(u, dict) and isinstance(u.get('total_tokens'), int)]
    return dict(physical_requests=budget.get('physical_requests', 0),
        charged_tokens=budget.get('charged_tokens', 0),
        recoveries=sum(n - 1 for request, n in logical.items() if request),
        actual_supplier_total_tokens=sum(u['total_tokens'] for u in known),
        supplier_usage_known_attempts=len(known), supplier_usage_unknown_attempts=len(attempts) - len(known),
        charged_cost_cny=budget.get('charged_cost_cny'), cost_status=budget.get('cost_status', 'unknown'),
        cost_cny='unknown', ledger_stopped_reason=budget.get('stopped_reason'),
        attempt_metadata=[{k: a.get(k) for k in ('sequence', 'logical_request_id', 'request_id', 'profile',
            'source_label', 'model', 'attempt', 'status', 'finish_reason', 'charged_tokens', 'cost_status', 'usage')}
            for a in attempts])


def collect(private):
    terminal_path = HERE / 'b-result.json'
    if not terminal_path.is_file():
        return dict(task='6.GI', state='pending_terminal', new_model_calls=0, output_written=False)
    marker = read(HERE / 'execution/group-started.json')
    assert private == Path(marker['private_root']).resolve()
    assert private.parent == op.ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gi-b-run-')
    plan, terminal = read(op.PLAN), read(terminal_path)
    assert marker['plan_sha256'] == sha(op.PLAN)
    assert all(sha(p) == h for p, h in plan['runtime'].items()), 'frozen runtime drift'
    targets = {r['instrument_id']: r for r in terminal['cases']}
    assert set(targets) == set(op.PARENTS) and len(terminal['cases']) == 3
    result_path, seal_path = HERE / 'b-resource-summary.json', HERE / 'b-original-run-seal.json'
    if result_path.exists():
        previous = read(result_path)
        assert previous['terminal']['sha256'] == sha(terminal_path)
        assert sha(seal_path) == previous['original_run_seal']['sha256']
        assert all(sha(op.ROOT / p) == h for p, h in read(seal_path)['manifest'].items())
        return dict(task='6.GI', state='already_collected', path=str(result_path), sha256=sha(result_path))
    assert not seal_path.exists(), 'existing partial seal requires A inspection, never overwrite'
    old_resource = op.CHANGE / 'workpaper-independent-core-prospective20-plan-20261130/b-postrun-resource.py'
    spec = importlib.util.spec_from_file_location('six_gi_existing_wire_metadata', old_resource)
    metadata = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(metadata)
    companies = []
    for row in plan['sources']:
        stock = row['instrument_id']
        run = HERE / 'execution' / stock
        budget_path, profile_path = run / 'budget.json', run / 'b-profile.json'
        budget, result = read(budget_path), targets[stock]
        assert budget == result['budget'], 'terminal case and final ledger differ'
        records = []
        for path in sorted((HERE / 'raw3' / stock / 'company_profile_common_core.v1').glob('*.json')):
            raw = read(path)
            assert raw['report'] == row['report']
            paper = raw['workpaper']
            assert paper.get('use_review') is None, 'original model record cannot contain A decisions'
            identity = raw['execution']['input_identity']['processing_identity']
            assert identity['workpaper_enrichment'] == read(row['plan_path'])
            records.append(dict(path=str(path), sha256=sha(path), work_id=raw['work_id'],
                review_status=(paper.get('quality_review') or {}).get('status', 'not_reviewed'),
                original_receipt_purposes=[r.get('purpose') for r in raw.get('workpaper_receipts', [])]))
        assert len(records) <= 1, 'one inline enrichment paper per stock; no synthetic full-company successor'
        accounting_result = accounting(budget)
        assert accounting_result['physical_requests'] <= 10 and accounting_result['charged_tokens'] <= 1000000
        assert accounting_result['recoveries'] <= 3
        companies.append(dict(instrument_id=stock, document_version=row['document_version'],
            parent_work_id=row['base_work_id'], parent_workpaper_sha256=row['parent_workpaper_sha256'],
            terminal_state=result['state'], error_type=result.get('error_type'), error=result.get('error'),
            elapsed_seconds=result.get('elapsed_seconds'), query_export_fresh_equal=result.get('query_export_fresh_equal'),
            raw_records=records, profile=dict(path=str(profile_path), sha256=sha(profile_path)) if profile_path.exists() else None,
            ledger=dict(path=str(budget_path), sha256=sha(budget_path)), **accounting_result,
            wire_receipts=[metadata.wire_metadata(p) for p in sorted((run / 'wires').glob('*.json'))]))
    totals = {key: sum(c[key] for c in companies) for key in ('physical_requests', 'charged_tokens', 'recoveries',
        'actual_supplier_total_tokens', 'supplier_usage_known_attempts', 'supplier_usage_unknown_attempts')}
    assert totals['physical_requests'] <= 30 and totals['charged_tokens'] <= 3000000
    totals['cost_cny'] = 'unknown'
    protected = op.protected()
    paths = {p for directory in ('execution', 'raw3', 'plans') for p in (HERE / directory).rglob('*')
             if p.is_file() and p.suffix not in {'.lock', '.tmp'} and not p.name.startswith('.nfs')}
    paths.update(HERE / name for name in ('b-result.json', 'b-plan.json', 'b-protection-baseline.json',
        'b-readiness.json', 'b_operator.py', 'b-offline-check.py', 'b-network-preflight.json',
        'a-execution-freeze.json', 'a-source-freeze.json', 'a-api-baseline.json'))
    paths.add(op.CARD)
    manifest = {str(p.relative_to(op.ROOT)): sha(p) for p in sorted(paths)}
    seal = dict(task='6.GI', original_run_only=True, manifest=manifest, files=len(manifest),
        file_bytes=sum(p.stat().st_size for p in paths), new_model_calls=0,
        terminal_sha256=sha(terminal_path), plan_sha256=sha(op.PLAN))
    # Every worker/client/final copy completes before the original operator
    # publishes b-result; do not read or seal in-flight ledgers or SQLite files.
    assert all(sha(op.ROOT / p) == h for p, h in manifest.items()), 'run files still moving'
    op.save(seal_path, seal)
    summary = dict(task='6.GI', state='terminal_resources_and_originals_sealed', companies=companies, totals=totals,
        business_seconds=terminal.get('business_seconds'), protection=protected, new_model_calls=0,
        new_semantic_verdicts=0, main_writes=0, actual_HTTP='A pending after safe publication/service loading',
        terminal=dict(path=str(terminal_path), sha256=sha(terminal_path)),
        original_run_seal=dict(path=str(seal_path), sha256=sha(seal_path)),
        private_root=str(private), private_cleanup_authorized=False,
        quality_checks='15 direct passed;29 compatibility passed;query-ID failure reproduced at HEAD;ASGI incomplete')
    op.save(result_path, summary)
    return dict(task='6.GI', state=summary['state'], path=str(result_path), sha256=sha(result_path), totals=totals)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--private-root', type=Path, required=True)
    parser.add_argument('--watch', action='store_true')
    args = parser.parse_args()
    with op.offline():
        if args.watch:
            started = read(HERE / 'execution/group-started.json')['started_at']
            while not (HERE / 'b-result.json').exists():
                if time.time() > started + op.LIMITS['group_seconds'] + 60:
                    raise TimeoutError('original run not terminal after its frozen group window; no cleanup or seal')
                time.sleep(10)
        print(__import__('json').dumps(collect(args.private_root.resolve()), ensure_ascii=False))
