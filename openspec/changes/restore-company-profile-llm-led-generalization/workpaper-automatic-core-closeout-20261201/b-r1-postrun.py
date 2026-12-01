"""R1 terminal resources/record indices/three reads; no model or publication.

The original first seal protects historical files; current source is checked
against R1 only. A small disposable read view adds only S's two saved parents.
"""
from __future__ import annotations

import argparse
from collections import Counter
import fcntl
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import time

HERE = Path(__file__).resolve().parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


op = load('sixgj_r1_postrun_parameters', HERE / 'b-r1-operator.py')
old = load('sixgj_r1_wire_metadata', op.first.GF / 'b-postrun-resource.py')
read, sha, jd = op.read, op.sha, op.jd


def accounting(budget):
    attempts = budget.get('attempts', [])
    logical = Counter(str(a.get('logical_request_id') or a.get('request_id') or '') for a in attempts)
    known = [a['usage'] for a in attempts if isinstance(a.get('usage'), dict)
        and isinstance(a['usage'].get('total_tokens'), int)]
    return dict(physical_requests=budget.get('physical_requests', 0),
        charged_tokens=budget.get('charged_tokens', 0),
        recoveries=sum(n - 1 for key, n in logical.items() if key),
        supplier_total_tokens=sum(u['total_tokens'] for u in known),
        known_usage_attempts=len(known), unknown_usage_attempts=len(attempts) - len(known),
        cost_cny='unknown', ledger_stopped_reason=budget.get('stopped_reason'),
        attempts=[{k: a.get(k) for k in ('sequence', 'logical_request_id', 'request_id', 'model', 'profile',
            'source_label', 'status', 'finish_reason', 'charged_tokens', 'charged_cost_cny', 'cost_status', 'usage')}
            for a in attempts])


def record_index(path):
    record = read(path); paper = record['workpaper']
    elements = [*paper.get('elements', {}).values(), *(paper.get('supply_chain') or {}).values()]
    if paper.get('company_features'):
        elements.append(paper['company_features'])
    facts = [f for e in elements if isinstance(e, dict) for f in e.get('facts', [])]
    generation = paper.get('generation') or {}
    identity = record['execution']['input_identity']['processing_identity']
    assert paper.get('use_review') is None
    assert 'workpaper_enrichment' not in identity
    return dict(path=str(path), sha256=sha(path), instrument_id=record['report']['instrument_id'],
        work_id=record['work_id'], report=record['report'], fact_instances=len(facts),
        metric_instances=sum(len(f.get('metrics', [])) for f in facts),
        review_status=(paper.get('quality_review') or {}).get('status', 'not_reviewed'),
        generation={k: generation.get(k) for k in ('prompt_version', 'preprocessing_version', 'section_guide_version')},
        execution_policy={k: identity.get(k) for k in ('prompt_version', 'preprocessing_version', 'section_guide_version', 'workpaper_review_policy')})


def three_reads(plan, raw_files):
    from research.company_profile.reads import CompanyProfileReadService
    with tempfile.TemporaryDirectory(prefix='company-profile-6gj-r1-postrun-') as directory:
        root = Path(directory); namespace = root / 'read/company_profile_common_core.v1'
        namespace.mkdir(parents=True)
        seeds = {path: digest for row in plan['sources'] for path, digest in row.get('seed_paths', {}).items()}
        for path, digest in seeds.items():
            assert sha(path) == digest
            shutil.copy2(path, namespace / Path(path).name)
        for path in raw_files:
            assert not (namespace / path.name).exists(), 'new record collides with an old parent'
            shutil.copy2(path, namespace / path.name)
        reader = CompanyProfileReadService(root / 'read')
        query = reader.query(op.STOCKS)
        exported = reader.export(op.STOCKS, export_directory=root / 'export')
        fresh = CompanyProfileReadService(root / 'read').query(op.STOCKS)
        same = query['profiles'] == exported['profiles'] == fresh['profiles']
        files = [p for p in root.rglob('*') if p.is_file()]
        proof = dict(query_export_fresh_equal=same, missing_instrument_ids=query['missing_instrument_ids'],
            profile_sha256={p['instrument_id']: jd(p) for p in query['profiles']},
            readview_seed_records=len(seeds), readview_R1_records=len(raw_files), main99_copied=False,
            temporary_files=len(files), temporary_bytes=sum(p.stat().st_size for p in files))
    assert not Path(directory).exists()
    proof['temporary_root_removed'] = True
    return proof


def collect(private):
    terminal_path = op.CHECKPOINT / 'group-result.json'
    if not terminal_path.exists():
        return dict(task='6.GJ.R1', state='pending_terminal', output_written=False)
    assert private.parent == op.ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gj-r1-run-')
    with (private / 'run.lock').open('rb') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(task='6.GJ.R1', state='pending_lock_release', output_written=False)
        return collect_locked(private, terminal_path)


def collect_locked(private, terminal_path):
    target, seal_path = HERE / 'b-r1-resource-summary.json', HERE / 'b-r1-original-run-seal.json'
    if target.exists():
        summary = read(target)
        assert summary['terminal']['sha256'] == sha(terminal_path)
        assert summary['seal']['sha256'] == sha(seal_path)
        assert all(sha(op.ROOT / p) == h for p, h in read(seal_path)['manifest'].items())
        return dict(task='6.GJ.R1', state='already_collected', path=str(target), sha256=sha(target))
    assert not seal_path.exists(), 'partial collector output needs A inspection; never overwrite'
    plan, terminal = read(op.PLAN), read(terminal_path)
    # A stopped run caused by drift still needs its truthful terminal receipts.
    # This collector never sends, so record changed runtime files instead of
    # applying the send-time guard and losing the failure evidence.
    freeze = read(HERE / 'a-r1-execution-freeze.json')
    assert freeze['plan_sha256'] == sha(op.PLAN) and freeze['scope_sha256'] == sha(op.SCOPE)
    drift = [dict(path=path, expected_sha256=digest, current_sha256=sha(path))
        for path, digest in plan['runtime']['files_sha256'].items() if sha(path) != digest]
    first_seal = read(HERE / 'b-original-run-seal.json')
    assert all(sha(op.ROOT / path) == digest for path, digest in first_seal['manifest'].items())
    marker = read(op.CHECKPOINT / 'group-started.json')
    assert marker['task'] == '6.GJ.R1' and marker['plan_sha256'] == sha(op.PLAN)
    results = {r['instrument_id']: r for r in terminal['results']}
    unstarted = terminal.get('unstarted', [])
    assert set(results) | set(unstarted) == set(op.STOCKS) and not set(results) & set(unstarted)
    raw_files = sorted(op.RAW.glob('bp-work-*.json'))
    records = [record_index(path) for path in raw_files]
    companies = []
    for row in plan['sources']:
        stock = row['instrument_id']; run = op.CHECKPOINT / stock / 'run'
        ledger_path, result_path = run / 'budget.json', run / 'result.json'
        budget = read(ledger_path) if ledger_path.exists() else {}
        result = read(result_path) if result_path.exists() else results.get(stock, {})
        original = read(row['cumulative']['original_ledger'])
        current = accounting(budget)
        cumulative = accounting(dict(physical_requests=original['physical_requests'] + current['physical_requests'],
            charged_tokens=original['charged_tokens'] + current['charged_tokens'],
            attempts=[*original['attempts'], *budget.get('attempts', [])]))
        bounds = row['cumulative']
        cumulative['within_original_limits'] = cumulative['physical_requests'] <= 10 and cumulative['charged_tokens'] <= 1000000 and cumulative['recoveries'] <= 3
        started_path = run / 'started.json'
        started = read(started_path) if started_path.exists() else {}
        wire_paths = sorted((run / 'wires').glob('*.json'))
        receipt_epoch = max((p.stat().st_mtime_ns / 1000000000 for p in wire_paths), default=None)
        deadline = bounds['absolute_deadline_epoch']
        assert deadline == bounds['original_group_start_epoch'] + 6000
        assert result.get('original_cumulative', bounds) == bounds
        companies.append(dict(instrument_id=stock, r1_mode=row['r1_mode'], started=(run / 'started.json').exists(),
            terminal_state=result.get('state'), review_status=result.get('review_status'),
            failure_code=result.get('failure_code'), error_type=result.get('error_type'), error=result.get('error'),
            execution_root_key=result.get('execution_root_key'), elapsed_seconds=result.get('elapsed_seconds'),
            absolute_deadline_epoch=bounds['absolute_deadline_epoch'], budget_present=bool(budget),
            deadline_evidence=dict(original_group_start_epoch=bounds['original_group_start_epoch'],
                company_deadline_epoch=deadline, original_group_deadline_epoch=bounds['group_absolute_deadline_epoch'],
                R1_worker_started_epoch=started.get('started_epoch'),
                terminal_record_mtime_epoch=result_path.stat().st_mtime_ns / 1000000000 if result_path.exists() else None,
                latest_wire_receipt_mtime_epoch=receipt_epoch,
                latest_receipt_saved_by_deadline=receipt_epoch <= deadline if receipt_epoch is not None else None,
                original_cumulative_binding_unchanged=True, frozen_guard_checks_absolute_epoch_before_each_send=True,
                actual_send_start_wall_timestamps='not separately persisted; receipt mtime is not a send-start timestamp'),
            first=dict(physical_requests=original['physical_requests'], charged_tokens=original['charged_tokens'],
                ledger_path=bounds['original_ledger'], ledger_sha256=sha(bounds['original_ledger'])),
            R1=current, cumulative={k: v for k, v in cumulative.items() if k != 'attempts'},
            ledger=dict(path=str(ledger_path), sha256=sha(ledger_path) if ledger_path.exists() else None),
            result=dict(path=str(result_path), sha256=sha(result_path) if result_path.exists() else None),
            stages={k: {field: v.get(field) for field in ('action', 'state', 'processed', 'failed') if field in v}
                for k, v in result.get('action_states', {}).items()},
            records=[r for r in records if r['instrument_id'] == stock],
            wire_receipts=[old.wire_metadata(p) for p in wire_paths]))
    totals = {k: sum(c['R1'][k] for c in companies) for k in ('physical_requests', 'charged_tokens',
        'recoveries', 'supplier_total_tokens', 'known_usage_attempts', 'unknown_usage_attempts')}
    first_total = read(HERE / 'b-resource-summary.json')['totals']
    cumulative_group = dict(physical_requests=first_total['physical_requests'] + totals['physical_requests'],
        charged_tokens=first_total['charged_tokens'] + totals['charged_tokens'],
        recoveries=first_total['recoveries'] + totals['recoveries'], excluded_OCT_new_calls=0)
    cumulative_group['within_original_limits'] = cumulative_group['physical_requests'] <= 60 and cumulative_group['charged_tokens'] <= 6000000
    consistency = three_reads(plan, raw_files)
    paths = {p for p in op.R1.rglob('*') if p.is_file() and p.suffix not in {'.lock', '.tmp'} and not p.name.startswith('.nfs')}
    paths.update(HERE / name for name in ('b-r1-operator.py', 'b-r1-offline-check.py', 'b-r1-plan.json',
        'b-r1-readiness.json', 'a-r1-scope.md', 'a-r1-execution-freeze.json'))
    manifest = {str(p.relative_to(op.ROOT)): sha(p) for p in sorted(paths)}
    assert all(sha(op.ROOT / p) == h for p, h in manifest.items())
    seal = dict(task='6.GJ.R1', original_run_only=True, manifest=manifest, file_count=len(paths),
        file_bytes=sum(p.stat().st_size for p in paths), terminal_sha256=sha(terminal_path),
        first_seal_sha256=sha(HERE / 'b-original-run-seal.json'), plan_sha256=sha(op.PLAN),
        runtime_bundle_sha256=plan['runtime']['bundle_sha256'])
    with seal_path.open('x', encoding='utf-8') as stream:
        json.dump(seal, stream, ensure_ascii=False, indent=2)
    summary = dict(task='6.GJ.R1', state='terminal_resources_records_and_originals_sealed', resource_only=True,
        companies=companies, R1_totals={**totals, 'cost_cny': 'unknown'},
        cumulative_original_group=cumulative_group, consistency=consistency,
        business_seconds=terminal.get('business_seconds'), wall_seconds=terminal.get('wall_seconds'),
        source_idle_wait_seconds=terminal.get('source_idle_wait_seconds'),
        unstarted=unstarted, stop_reason=terminal.get('stop_reason'),
        terminal=dict(path=str(terminal_path), sha256=sha(terminal_path)),
        seal=dict(path=str(seal_path), sha256=sha(seal_path)), protection=op.first.protected(),
        current_runtime_match=not drift, runtime_drift=drift, first_runtime_source_match_required=False,
        first_original_seal_unchanged=True, private_root=str(private), private_cleanup_authorized=False,
        semantic_verdicts_created=0, new_model_calls=0, collector_network_calls=0, main_writes=0)
    with target.open('x', encoding='utf-8') as stream:
        json.dump(summary, stream, ensure_ascii=False, indent=2)
    return dict(task='6.GJ.R1', state=summary['state'], path=str(target), sha256=sha(target),
        R1_totals=summary['R1_totals'], cumulative_group=cumulative_group,
        query_export_fresh_equal=consistency['query_export_fresh_equal'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--private-root', type=Path, required=True)
    parser.add_argument('--watch', action='store_true')
    args = parser.parse_args()
    with op.first.gh.offline():
        while True:
            result = collect(args.private_root.resolve())
            if not args.watch or result.get('state') not in {'pending_terminal', 'pending_lock_release'}:
                break
            if time.time() > read(op.PLAN)['sources'][0]['cumulative']['absolute_deadline_epoch'] + 120:
                raise TimeoutError('R1 still active beyond original absolute deadline; no seal or cleanup')
            time.sleep(10)
        print(json.dumps(result, ensure_ascii=False))
