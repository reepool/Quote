"""Once terminal, retain one exact fixed20 raw archive and its original accounting."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import tarfile

HERE = Path(__file__).resolve().parent


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def forbidden_reasoning(value):
    if isinstance(value, dict):
        return any((k in {'reasoning_content', 'reasoning'} and v not in (None, '', [], {}))
            or (k == 'type' and v in ('thinking', 'reasoning', 'thought'))
            or forbidden_reasoning(v) for k, v in value.items())
    if isinstance(value, list):
        return any(forbidden_reasoning(v) for v in value)
    return False


def main():
    runtime = read(HERE / 'execution/runtime.json')
    terminal = read(HERE / 'execution/final-status.json')
    assert terminal['state'] == 'terminal' and terminal['in_flight'] == []
    assert len(terminal['results']) + len(terminal['undispatched']) == 20
    rows, inputs = [], []
    for code in runtime['order']:
        descriptor = runtime['plans'][code]
        plan_path = Path(descriptor['path'])
        assert sha(plan_path) == descriptor['sha256']
        plan = read(plan_path)
        base = Path(plan['checkpoint_root']).parent
        run = Path(plan['checkpoint_root']) / 'executions' / plan['run_id']
        used = (Path(runtime['root']) / 'entries' / (code + '.json')).exists()
        ledger = read(run / 'budget.json') if (run / 'budget.json').exists() else {}
        attempts = ledger.get('attempts', [])
        usage = Counter()
        logical = Counter(a['logical_request_id'] for a in attempts)
        recovery = sum(n-1 for n in logical.values())
        assert recovery <= 8 and max(logical.values(), default=0) <= 2
        assert ledger.get('physical_requests', 0) <= 35
        assert ledger.get('charged_tokens', 0) <= 15000000
        assert ledger.get('charged_tokens', 0) == sum(a['charged_tokens'] for a in attempts)
        unknown, released = 0, 0
        for attempt in attempts:
            if attempt.get('usage'):
                usage.update({k: v for k, v in attempt['usage'].items()
                              if isinstance(v, int) and not isinstance(v, bool)})
            elif attempt.get('usage_status') == 'http_rejected_no_inference':
                assert attempt['charged_tokens'] == 0
                released += 1
            else:
                unknown += 1
        wires = sorted((run / 'receipts').glob('*.json'))
        assert len(wires) <= ledger.get('physical_requests', 0)
        for path in wires:
            assert not forbidden_reasoning(read(path).get('response'))
        current = next((r for r in terminal['results'] if r['instrument_id'] == code), None)
        rows.append(dict(instrument_id=code, entry_used=used,
            state=current['state'] if current else 'undispatched',
            complete_chain=current['success'] if current else False,
            admitted_physical_requests=ledger.get('physical_requests', 0), actual_wire_receipts=len(wires),
            conservative_tokens=ledger.get('charged_tokens', 0), recoveries=recovery,
            reported_usage_sum=dict(usage), unknown_reserved_attempts=unknown,
            http_rejected_reservation_releases=released,
            actual_models=dict(Counter(a['model'] for a in attempts)),
            actual_profiles=dict(Counter(a['profile'] for a in attempts)),
            cost_cny=ledger.get('charged_cost_cny', 'unknown'),
            ledger_sha256=sha(run / 'budget.json') if ledger else None,
            first_work_ids=(current or {}).get('first_work_ids'), item=(current or {}).get('item')))
        for folder in (base / 'output', base / 'checkpoints'):
            for path in sorted(folder.rglob('*.json')):
                inputs.append((path, 'companies/' + code + '/' + str(path.relative_to(base))))
        inputs.append((plan_path, 'authorized_plans/' + plan_path.name))
    for name, digest in runtime['source_files'].items():
        path = Path(runtime['app']) / name
        assert sha(path) == digest
        inputs.append((path, 'frozen_app/' + name))
    for folder in ('terminals', 'entries'):
        for path in sorted((Path(runtime['root']) / folder).glob('*.json')):
            inputs.append((path, 'controller/' + folder + '/' + path.name))
    totals = {k: sum(row[k] for row in rows) for k in ('admitted_physical_requests',
        'actual_wire_receipts', 'conservative_tokens', 'recoveries',
        'unknown_reserved_attempts', 'http_rejected_reservation_releases')}
    totals['reported_total_tokens'] = sum(r['reported_usage_sum'].get('total_tokens', 0) for r in rows)
    totals['reported_cached_tokens'] = sum(r['reported_usage_sum'].get('cached_tokens', 0) for r in rows)
    totals['reported_reasoning_tokens'] = sum(r['reported_usage_sum'].get('reasoning_tokens', 0) for r in rows)
    assert totals['admitted_physical_requests'] <= 700 and totals['conservative_tokens'] <= 300000000
    assert totals['recoveries'] <= 160 and terminal['elapsed_seconds'] <= 180600
    resource = dict(scope='This single approved fixed20 v11/v19 original execution only; old scores unchanged.',
        companies=rows, totals=totals, company_entries_used=sum(r['entry_used'] for r in rows),
        complete_chains=sum(r['complete_chain'] for r in rows), fixed_company_denominator=20,
        business_wall_seconds=terminal['elapsed_seconds'], started_wall=terminal['started_wall'],
        business_wall_measurement=terminal.get('business_wall_measurement', 'original controller elapsed'),
        termination_interval_seconds=terminal.get('termination_interval_seconds'),
        preparation_and_independent_review_time_included=False, cost_cny='unknown',
        notes=['Cached/reasoning are reported subcomponents, never add them again to total.',
            'Clear429/503 release is local reservation policy, not proof of zero provider invoice.',
            'Admission counts may include a blocked-before-wire attempt; preserve both counts.',
            '15M per company and300M group are conservative allowance ceilings, not measured supplier demand.',
            'No archive includes credentials, wholePDF/native cache duplicates or development databases.'])
    with (HERE / 'execution/resources.json').open('x') as stream:
        json.dump(resource, stream, ensure_ascii=False, indent=2)
    archive = HERE / 'execution/original-execution.tar.gz'
    entries = []
    with tarfile.open(archive, 'x:gz') as tar:
        for path, name in inputs:
            assert path.name != '.env' and path.suffix not in {'.db', '.pdf'}
            entries.append(dict(path=name, sha256=sha(path), bytes=path.stat().st_size))
            tar.add(path, arcname=name, recursive=False)
    with tarfile.open(archive, 'r:gz') as tar:
        for entry in entries:
            assert hashlib.sha256(tar.extractfile(entry['path']).read()).hexdigest() == entry['sha256']
    with (HERE / 'execution/original-evidence-index.json').open('x') as stream:
        json.dump(dict(archive=archive.name, sha256=sha(archive), bytes=archive.stat().st_size,
            files=entries, all_archived_hashes_verified=True,
            formal_sources_and_native_authority='source/cohort.json and source/cache-index.json'),
            stream, ensure_ascii=False, indent=2)
    print(json.dumps(dict(totals=totals, company_entries_used=resource['company_entries_used'],
        complete_chains=resource['complete_chains'], business_wall_seconds=terminal['elapsed_seconds'],
        archive_files=len(entries), archive_bytes=archive.stat().st_size, cost_cny='unknown')))


if __name__ == '__main__':
    main()
