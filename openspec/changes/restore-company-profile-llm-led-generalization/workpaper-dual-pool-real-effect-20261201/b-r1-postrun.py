"""Read-only R1 terminal collection, using the existing first collector helpers.

Only A's explicit terminal confirmation permits collection. No sends, DBs,
publication, frozen-file edits or runtime cleanup. First resources plus deltas
are counted once; inherited movie records link to the first durable originals.
"""
from __future__ import annotations

import argparse
from collections import Counter
from decimal import Decimal
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BAK = Path('/home/python/Quote/data/QuoteBak')
FIRST = BAK / 'company-profile-6gl-b-sz_3hz4l'
RUN = BAK / 'company-profile-6gl-r1-b-w2uk4pf_'
STOCKS = ('601688.SH', '000750.SZ', '600820.SH', '600977.SH')
SUMMARY = HERE / 'b-r1-resource-summary.json'
SEAL = HERE / 'b-r1-original-run-seal.json'
ARCHIVE = HERE / 'b-r1-run-evidence'

spec = importlib.util.spec_from_file_location('gl_saved_postrun_helpers', HERE / 'b-postrun.py')
helpers = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helpers)
read, sha, write = helpers.read, helpers.sha, helpers.save_new
# In-memory parameter binding only; the first collector and seal remain unchanged.
helpers.RUN, helpers.SNAPSHOT, helpers.STOCKS = RUN, RUN / 'snapshot', STOCKS
helpers.__file__ = str(Path(__file__).resolve())


def verified_inputs():
    freeze, plan = read(HERE / 'a-r1-execution-freeze.json'), read(RUN / 'b-plan.json')
    assert freeze['task'] == plan['task'] == '6.GL.R1'
    assert sha(RUN / 'b-plan.json') == freeze['plan_sha256']
    assert sha(RUN / 'b-integrity.json') == freeze['integrity_sha256']
    assert all(sha(RUN / p) == h for p, h in read(RUN / 'b-integrity.json').items())
    first_seal = read(HERE / 'b-original-run-seal.json')
    first = read(HERE / 'b-resource-summary.json')
    assert sha(HERE / 'b-original-run-seal.json') == freeze['first_seal_sha256'] == first['seal_sha256']
    assert sha(HERE / 'b-resource-summary.json') == plan['first_resource_summary_sha256']
    assert all(sha(FIRST / p) == h for p, h in first_seal['original_manifest'].items())
    assert all(sha(HERE / p) == h for p, h in first_seal['archive_manifest'].items())
    main = Path('/home/python/Quote/data/research/company_profile_research_v1_20261123')
    manifest = read(RUN / 'b-protection.json')
    assert len(manifest) == 555 and {str(p) for p in main.rglob('*') if p.is_file()} == set(manifest)
    assert all(sha(p) == h for p, h in manifest.items())
    return plan, first, first_seal


def recovery_count(attempts):
    logical = Counter(a.get('logical_request_id') or a.get('request_id') for a in attempts)
    return sum(n - 1 for key, n in logical.items() if key)


def collect(confirmation):
    terminal_path = RUN / 'b-execution/group-result.json'
    if not terminal_path.is_file():
        return dict(task='6.GL.R1', state='pending_terminal', output_written=False)
    with (RUN / 'b-run.lock').open('rb') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(task='6.GL.R1', state='pending_run_lock_release', output_written=False)
        plan, first, first_seal = verified_inputs()
        if SUMMARY.exists():
            previous = read(SUMMARY)
            assert previous['terminal_sha256'] == sha(terminal_path) and previous['seal_sha256'] == sha(SEAL)
            assert all(sha(HERE / p) == h for p, h in read(SEAL)['archive_manifest'].items())
            return dict(task='6.GL.R1', state='already_collected', path=str(SUMMARY), sha256=sha(SUMMARY))
        assert not SEAL.exists(), 'partial sealed collection must be inspected, never overwritten'
        terminal, marker = read(terminal_path), read(RUN / 'b-execution/group-started.json')
        assert terminal['task'] == marker['task'] == '6.GL.R1' and terminal['fixed_denominator'] == 4
        assert marker['plan_sha256'] == sha(RUN / 'b-plan.json')
        results = {r['instrument_id']: r for r in terminal['results']}
        unstarted = terminal.get('unstarted', [])
        assert set(results) | set(unstarted) == set(STOCKS) and not set(results) & set(unstarted)
        paths = {p for folder in ('b-output', 'b-execution', 'b-plans') for p in (RUN / folder).rglob('*')
            if p.is_file() and p.suffix not in {'.tmp', '.lock', '.db', '.sqlite', '.sqlite3'}
            and not p.name.startswith(('.env', '.nfs')) and '.db-' not in p.name}
        paths.update(RUN / name for name in ('b-plan.json', 'b-runtime.json', 'b-manifest.json', 'b-sources.json',
            'b-assets.json', 'b-network-preflight.json', 'b-integrity.json', 'b-owner.json'))
        assert all(p.is_file() and not p.is_symlink() and p.resolve().is_relative_to(RUN) for p in paths)
        original_manifest = {str(p.relative_to(RUN)): sha(p) for p in sorted(paths)}
        seed_hashes = read(HERE / 'b-r1-draft.json')['movie_seed_sha256']
        # Latest source-review outcome is determined from newly authored typed
        # records, separately from the untouched inherited diagnostic string.
        authored = {stock: [] for stock in STOCKS}
        for path in (RUN / 'b-output').rglob('bp-work-*.json'):
            relative = str(path.relative_to(RUN))
            value = read(path)
            stock = value['report']['instrument_id']
            if stock not in authored or seed_hashes.get(relative) == sha(path):
                continue
            authored[stock].append(value)
        consistency = helpers.triple_read()
        # The common helper's historical label says six; the actual R1 scope is four.
        consistency['all_r1_nonempty'] = consistency.pop('all_six_nonempty')
        consistency['all_r1_nonempty'] = len(consistency['nonempty_instrument_ids']) == len(STOCKS)
        first_companies = {c['instrument_id']: c for c in first['companies']}
        companies = []
        for row in plan['sources']:
            stock, bound = row['instrument_id'], row['cumulative']
            run = RUN / 'b-execution' / stock / 'run'
            result = read(run / 'result.json') if (run / 'result.json').exists() else results.get(stock, {})
            budget = read(run / 'budget.json') if (run / 'budget.json').exists() else {}
            attempts = budget.get('attempts', [])
            old = first_companies[stock]
            prior = read(bound['original_ledger'])['attempts']
            assert sha(bound['original_ledger']) == bound['original_ledger_sha256']
            assert old['physical_requests'] == bound['first_physical'] and old['charged_tokens'] == bound['first_tokens']
            # Original logical/request IDs may recur during a real recovery;
            # delta identity comes from this ledger's own sequence and caps.
            assert budget.get('physical_requests', 0) == len(attempts)
            assert [a['sequence'] for a in attempts] == list(range(1, len(attempts) + 1))
            assert len(attempts) <= bound['remaining_physical']
            delta_recoveries = recovery_count(prior + attempts) - recovery_count(prior)
            known = [a['usage']['total_tokens'] for a in attempts if isinstance(a.get('usage'), dict)
                and isinstance(a['usage'].get('total_tokens'), int)]
            current = consistency['current_profiles'].get(stock, {})
            nonempty = current.get('nonempty', False)
            active_readings = [r for r in current.get('readings', []) if not r.get('superseded_by_review_work_id')]
            active_ids = [r['work_id'] for r in active_readings]
            new_records = authored[stock]
            latest = next((record for work_id in reversed(active_ids) for record in new_records if record['work_id'] == work_id), None)
            if latest is None and new_records:
                latest = max(new_records, key=lambda record: (str(record.get('updated_at') or ''), str(record.get('work_id') or '')))
            latest_paper = (latest or {}).get('workpaper') or {}
            latest_quality = latest_paper.get('quality_review') or {}
            latest_status = latest_quality.get('status')
            actual_completed = nonempty and latest_status in {'completed', 'completed_with_open_findings'}
            cumulative = dict(physical_requests=old['physical_requests'] + budget.get('physical_requests', 0),
                charged_tokens=old['charged_tokens'] + budget.get('charged_tokens', 0), recoveries=old['recoveries'] + delta_recoveries)
            companies.append(dict(instrument_id=stock, mode=row['r1_mode'], started=(run / 'started.json').exists(),
                unstarted=stock in unstarted, terminal_state=result.get('state'), review_status=result.get('review_status'),
                failure_code=result.get('failure_code'), error_type=result.get('error_type'),
                original_result_execution_root_key=result.get('execution_root_key'), elapsed_seconds=result.get('elapsed_seconds'),
                actual_latest_r1_record=dict(work_id=(latest or {}).get('work_id'), origin=latest_paper.get('origin'),
                    quality_review_status=latest_status, review_call_count=len(latest_quality.get('calls', [])),
                    calls=[helpers.call_metadata(c) for c in latest_quality.get('calls', [])],
                    execution_failure=latest_quality.get('execution_failure'),
                    generation=latest_paper.get('generation'), source='new R1 writer record; first copied movie seeds excluded') if latest else None,
                result_diagnostic_vs_latest='prior_failure_diagnostic_does_not_override_new_completed_review'
                    if actual_completed and result.get('execution_root_key') else 'reported_separately',
                original_deadline_epoch=bound['absolute_deadline_epoch'], first=old,
                r1_first=helpers.saved_profile(run / 'first-api.json'), r1_automatic=helpers.saved_profile(run / 'automatic-final-api.json'),
                current=current, no_readable_draft=not nonempty, core_conditions_met=None if nonempty else 0,
                accuracy='not_assessed_by_postrun' if nonempty else 'not_assessable_no_readable_draft',
                result_reports_r1_completed=result.get('state') == 'completed' and result.get('review_status') in {'completed', 'completed_with_open_findings'},
                r1_complete_automatic_chain=actual_completed,
                delta=dict(physical_requests=budget.get('physical_requests', 0), charged_tokens=budget.get('charged_tokens', 0),
                    recoveries=delta_recoveries, known_supplier_total_tokens=sum(known),
                    unknown_reserved_tokens=sum(a['charged_tokens'] for a in attempts if a.get('usage_status') == 'unknown_reserved' or not a.get('usage')),
                    supplier_usage_known_attempts=len(known), supplier_usage_unknown_attempts=len(attempts) - len(known)),
                cumulative=cumulative, within_company_count_caps=cumulative['physical_requests'] <= 10
                    and cumulative['charged_tokens'] <= 1000000 and cumulative['recoveries'] <= 3,
                ledger_stopped_reason=budget.get('stopped_reason'), ledger_denied_request=budget.get('denied_request'),
                attempt_metadata=attempts, wire_receipts=[helpers.wire_metadata(p) for p in sorted((run / 'wires').glob('*.json'))]))
        delta = {key: sum(c['delta'][key] for c in companies) for key in ('physical_requests', 'charged_tokens', 'recoveries',
            'known_supplier_total_tokens', 'unknown_reserved_tokens', 'supplier_usage_known_attempts', 'supplier_usage_unknown_attempts')}
        cumulative = {key: first['totals'][key] + delta[key] for key in delta}
        delta_cost = sum((Decimal(a['charged_cost_cny']) for c in companies for a in c['attempt_metadata']
            if a.get('charged_cost_cny') not in (None, 'unknown')), Decimal(0))
        cumulative['known_priced_cost_cny'] = str(Decimal(first['totals']['known_priced_cost_cny']) + delta_cost)
        cumulative['fee_cny'] = 'unknown' if first['totals']['fee_cny'] == 'unknown' or any(
            a.get('cost_status') == 'unknown' for c in companies for a in c['attempt_metadata']) else cumulative['known_priced_cost_cny']
        cumulative['within_group_count_caps'] = cumulative['physical_requests'] <= 60 and cumulative['charged_tokens'] <= 6000000
        verified_inputs()
        assert all(sha(RUN / p) == h for p, h in original_manifest.items()), 'R1 still changing'
        ARCHIVE.mkdir(exist_ok=True)
        by_hash = {digest: path for path, digest in first_seal['archive_manifest'].items()}
        archive_manifest, omitted = {}, []
        for relative, digest in original_manifest.items():
            if digest in by_hash:
                omitted.append(dict(path=relative, sha256=digest, identical_archive_path=by_hash[digest]))
                continue
            if Path(relative).name in {'first-api.json', 'automatic-final-api.json'} or Path(relative).suffix in {'.md', '.csv'}:
                omitted.append(dict(path=relative, sha256=digest, reason='derived full projection; canonical writer/wires retained'))
                continue
            destination = ARCHIVE / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.exists():
                assert sha(destination) == digest
            else:
                with (RUN / relative).open('rb') as source, destination.open('xb') as target:
                    shutil.copyfileobj(source, target)
            assert sha(destination) == digest == sha(RUN / relative)
            archived = str(destination.relative_to(HERE))
            archive_manifest[archived] = digest
            by_hash[digest] = archived
        seal = dict(task='6.GL.R1', first_seal_sha256=sha(HERE / 'b-original-run-seal.json'),
            original_run_root=str(RUN), original_manifest=original_manifest, archive_manifest=archive_manifest,
            omitted_duplicate_projections_or_bytes=omitted, terminal_sha256=sha(terminal_path),
            plan_sha256=sha(RUN / 'b-plan.json'), integrity_sha256=sha(RUN / 'b-integrity.json'),
            collector_sha256=sha(__file__), reused_helper_sha256=sha(HERE / 'b-postrun.py'),
            archived_bytes=sum((HERE / p).stat().st_size for p in archive_manifest),
            secret_DB_PDF_cache_archived=False, first_files_modified=False, runtime_roots_retained=True)
        write(SEAL, seal)
        summary = dict(task='6.GL.R1', state='terminal_collected_and_sealed', a_terminal_confirmation=confirmation,
            terminal_sha256=sha(terminal_path), seal_sha256=sha(SEAL), first_summary_sha256=sha(HERE / 'b-resource-summary.json'),
            first_seal_sha256=sha(HERE / 'b-original-run-seal.json'), fixed_r1_denominator=4, original_denominator=6,
            companies=companies, consistency=consistency, first_totals=first['totals'], delta_totals=delta,
            cumulative_totals=cumulative, recovery_basis='recovery_count(prior+delta)-recovery_count(prior); inherited attempts are never added to token/physical delta',
            first_group_business_seconds=first['totals']['business_seconds'], r1_business_seconds=terminal.get('business_seconds'),
            original_group_started_epoch=first['original_group_started_epoch'], group_absolute_deadline_epoch=plan['group_absolute_deadline_epoch'],
            stop_reason=terminal.get('stop_reason'), unstarted=unstarted,
            protection=dict(first_seal_and_originals_unchanged=True, frozen_r1_inputs_unchanged=True, main99_files555_unchanged=True),
            main_writes=0, network_calls=0, new_model_calls=0, runtime_roots_deleted=False,
            actual_API='Old main-root availability only; prior LAN timeout and direct no-proxy local/LAN Sege200 do not publish GL or R1',
            semantic_quality='Not judged by this collector; first and successor results remain separate for A source audit')
        write(SUMMARY, summary)
        return dict(task='6.GL.R1', state=summary['state'], summary=str(SUMMARY), seal=str(SEAL),
            r1_complete=sum(c['r1_complete_automatic_chain'] for c in companies), delta=delta, cumulative=cumulative,
            consistency=consistency['state'], main_writes=0)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--a-terminal-confirmation', required=True)
    args = parser.parse_args()
    assert args.a_terminal_confirmation.strip() and os.path.ismount(BAK)
    assert all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    with patch.object(socket, 'getaddrinfo', helpers.denied), patch.object(socket.socket, 'connect', helpers.denied), patch.object(socket.socket, 'connect_ex', helpers.denied):
        print(json.dumps(collect(args.a_terminal_confirmation), ensure_ascii=False))
