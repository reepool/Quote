"""6.GL terminal-only reader/resource collector. No model, network, DB or publication.

Run after A confirms group termination. Original runtime files are read and
sealed, never changed; temporary exports are discarded and the runtime remains.
"""
from __future__ import annotations

import argparse
from collections import Counter
from decimal import Decimal
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import socket
import sys
import tempfile
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BAK = Path('/home/python/Quote/data/QuoteBak')
RUN = BAK / 'company-profile-6gl-b-sz_3hz4l'
SNAPSHOT = RUN / 'snapshot'
CHECKPOINT = RUN / 'b-execution'
SUMMARY = HERE / 'b-resource-summary.json'
SEAL = HERE / 'b-original-run-seal.json'
ARCHIVE = HERE / 'b-run-evidence'
STOCKS = ('601688.SH', '000750.SZ', '000058.SZ', '600820.SH', '600977.SH', '000069.SZ')


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def jd(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def save_new(path, value):
    with path.open('x', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)


def denied(*args, **kwargs):
    raise RuntimeError('6.GL postrun forbids networking and model construction')


def frozen_and_main():
    ready, freeze = read(HERE / 'b-ready.json'), read(HERE / 'a-execution-freeze.json')
    assert sha(RUN / 'b-plan.json') == ready['plan_sha256'] == freeze['plan_sha256']
    assert sha(RUN / 'b-integrity.json') == ready['integrity_sha256'] == freeze['integrity_sha256']
    assert sha(HERE / 'a-source-freeze.json') == freeze['source_freeze_sha256']
    assert sha(freeze['method']['path']) == freeze['method']['sha256']
    assert all(sha(RUN / p) == h for p, h in read(RUN / 'b-integrity.json').items())
    manifest = read(RUN / 'b-protection.json')
    main = Path('/home/python/Quote/data/research/company_profile_research_v1_20261123')
    assert len(manifest) == 555 and {str(p) for p in main.rglob('*') if p.is_file()} == set(manifest)
    assert all(sha(p) == h for p, h in manifest.items())
    return dict(main_companies=99, unchanged_main_files=555, main_writes=0,
        snapshot_and_plan_unchanged=True, snapshot_secrets_copied=False)


def call_metadata(value):
    return {key: value[key] for key in ('purpose', 'call_type', 'logical_profile', 'selected_profile',
        'model', 'source_label', 'reasoning_effort', 'route_fingerprint', 'request_id', 'request_hash',
        'status', 'contract_status', 'finish_reason', 'error_code', 'usage', 'input_tokens', 'output_tokens', 'total_tokens') if key in value}


def stream_observation(summary):
    if summary.get('content_chars') == 0 and summary.get('reasoning_present'):
        return ('provider_reasoning_only_output_limit' if summary.get('finish_reason') == 'length'
            else 'provider_reasoning_only_incomplete_or_empty_completion')
    return None


def profile_metadata(value):
    visible = [entry['fact'] for entry in value.get('facts', []) if entry.get('fact')]
    readings = []
    for item in value.get('readings', []):
        generation = item.get('generation') or {}
        readings.append(dict(work_id=item.get('work_id'), workpaper_sha256=item.get('workpaper_sha256'),
            review_status=item.get('review_status'), review_execution=item.get('review_execution'),
            generation={key: call_metadata(generation[key]) for key in ('selection', 'extraction') if generation.get(key)},
            review_calls=[call_metadata(c) for c in item.get('review_calls', [])],
            review_execution_failure=item.get('review_execution_failure')))
    return dict(available=True, nonempty=bool(visible), visible_facts=len(visible),
        underlying_metrics=sum(len(f.get('metrics', [])) for f in visible),
        profile_sha256=jd(value), latest_reading_work_id=value.get('latest_reading_work_id'), readings=readings)


def saved_profile(path):
    return dict(path=str(path), sha256=sha(path), **profile_metadata(read(path))) if path.is_file() else dict(
        path=str(path), available=False, nonempty=False, visible_facts=0, sha256=None)


def wire_metadata(path):
    value = read(path)
    response, request = value.get('response') or {}, value.get('request') or {}
    choices = response.get('choices') or [] if isinstance(response, dict) else []
    stream = response.get('stream_summary') or {} if isinstance(response, dict) else {}
    return dict(path=str(path), sha256=sha(path), host=value.get('host'), request_model=request.get('model'),
        response_model=response.get('model') if isinstance(response, dict) else None,
        status_code=value.get('status_code'), error_type=value.get('error_type'),
        elapsed_seconds=value.get('elapsed_seconds'), physical_timeout_seconds=value.get('physical_timeout_seconds'),
        supplier_usage=response.get('usage') if isinstance(response, dict) else None,
        finish_reasons=[c.get('finish_reason') for c in choices],
        stream_summary=stream, protocol_observation=stream_observation(stream),
        requested_output_tokens=next((request[k] for k in ('max_completion_tokens', 'max_tokens', 'max_output_tokens') if k in request), None),
        requested_reasoning_effort=request.get('reasoning_effort'),
        content_present=any(bool((c.get('message') or {}).get('content')) for c in choices),
        reasoning_present=bool(stream.get('reasoning_present')) or any(bool((c.get('message') or {}).get('reasoning_content') or
            (c.get('message') or {}).get('reasoning')) for c in choices))


def triple_read():
    """Use only frozen readers. Export once temporarily, retain hashes/counts only."""
    original_cwd, old_log = Path.cwd(), os.environ.get('QUOTE_DEV_LOG_DIR')
    with tempfile.TemporaryDirectory(prefix='company-profile-6gl-b-postrun-', dir=BAK) as temporary:
        os.environ['QUOTE_DEV_LOG_DIR'] = str(Path(temporary) / 'logs')
        sys.path.insert(0, str(SNAPSHOT))
        os.chdir(SNAPSHOT)
        try:
            from research.company_profile.reads import CompanyProfileReadService
            from utils.llm import LlmClient
            with patch.object(LlmClient, '__init__', denied):
                reader = CompanyProfileReadService(RUN / 'b-output')
                query = reader.query(STOCKS)
                exported = reader.export(STOCKS, export_directory=Path(temporary) / 'export')
                fresh = CompanyProfileReadService(RUN / 'b-output')
                fresh_query = fresh.query(STOCKS)
                annual_file = next((Path(p) for p in exported['files'] if Path(p).name == 'annual_profiles.json'), None)
                annual = {p['instrument_id']: p for p in read(annual_file)['profiles']} if annual_file else {}
                batch = {p['instrument_id']: p for p in reader.research_profiles(STOCKS)['profiles']}
                current = {stock: profile_metadata(profile) for stock, profile in batch.items()}
                details_equal = set(annual) == set(batch) and all(
                    batch[stock] == profile == fresh.research_profile(stock) == reader.research_profile(stock)
                    for stock, profile in annual.items())
                query_equal = query['profiles'] == exported['profiles'] == fresh_query['profiles']
                nonempty = sorted(stock for stock, profile in current.items() if profile['nonempty'])
                state = ('verified_nonempty_subset' if query_equal and details_equal else 'inconsistent') if nonempty else 'not_applicable_no_readable_profiles'
                receipt = dict(state=state,
                    query_export_fresh_equal=query_equal if nonempty else None,
                    annual_export_detail_batch_fresh_equal=details_equal if nonempty else None,
                    all_six_nonempty=len(current) == 6 and all(p['nonempty'] for p in current.values()),
                    found_instrument_ids=sorted(current), nonempty_instrument_ids=nonempty,
                    missing_instrument_ids=[s for s in STOCKS if s not in current],
                    current_profiles=current, exported_files_sha256={str(p.relative_to(Path(temporary))): sha(p)
                        for p in map(Path, exported['files'])},
                    temporary_export_bytes=sum(Path(p).stat().st_size for p in exported['files']),
                    duplicate_full_exports_retained=False)
            for name, module in tuple(sys.modules.items()):
                filename = getattr(module, '__file__', None)
                if filename and Path(filename).resolve().is_relative_to('/home/python/Quote'):
                    assert Path(filename).resolve().is_relative_to(SNAPSHOT) or Path(filename).resolve() == Path(__file__).resolve(), name
        finally:
            logging.shutdown()
            os.chdir(original_cwd)
            if old_log is None:
                os.environ.pop('QUOTE_DEV_LOG_DIR', None)
            else:
                os.environ['QUOTE_DEV_LOG_DIR'] = old_log
    receipt['temporary_export_and_logs_removed'] = not Path(temporary).exists()
    return receipt


def collect(confirmation):
    terminal_path = CHECKPOINT / 'group-result.json'
    if not terminal_path.is_file():
        return dict(task='6.GL', state='pending_terminal', output_written=False)
    with (RUN / 'b-run.lock').open('rb') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(task='6.GL', state='pending_run_lock_release', output_written=False)
        protection = frozen_and_main()
        if SUMMARY.exists():
            previous = read(SUMMARY)
            assert previous['terminal_sha256'] == sha(terminal_path) and previous['seal_sha256'] == sha(SEAL)
            assert all(sha(HERE / p) == h for p, h in read(SEAL)['archive_manifest'].items())
            return dict(task='6.GL', state='already_collected', path=str(SUMMARY), sha256=sha(SUMMARY))
        assert not SEAL.exists(), 'an existing seal is never overwritten'
        plan, terminal, marker = read(RUN / 'b-plan.json'), read(terminal_path), read(CHECKPOINT / 'group-started.json')
        assert marker['task'] == terminal['task'] == '6.GL' and terminal['fixed_denominator'] == 6
        assert marker['plan_sha256'] == sha(RUN / 'b-plan.json')
        assert tuple(row['instrument_id'] for row in plan['sources']) == STOCKS
        results = {r['instrument_id']: r for r in terminal['results']}
        unstarted = terminal.get('unstarted', [])
        assert set(results) | set(unstarted) == set(STOCKS) and not set(results) & set(unstarted)
        originals = {p for folder in ('b-output', 'b-execution', 'b-plans') for p in (RUN / folder).rglob('*')
            if p.is_file() and p.suffix not in {'.tmp', '.lock', '.db', '.sqlite', '.sqlite3'}
            and not p.name.startswith(('.env', '.nfs')) and '.db-' not in p.name}
        originals.update(RUN / name for name in ('b-plan.json', 'b-manifest.json', 'b-runtime.json', 'b-sources.json',
            'b-assets.json', 'b-network-preflight.json', 'b-offline-check.json', 'b-integrity.json', 'b-source-provenance.json'))
        assert all(p.is_file() and not p.is_symlink() and p.resolve().is_relative_to(RUN) for p in originals)
        original_manifest = {str(p.relative_to(RUN)): sha(p) for p in sorted(originals)}
        for row in plan['sources']:
            assert sha(row['pdf']) == row['document_version'] and sha(row['cache_path']) == row['cache_sha256']
        consistency = triple_read()
        companies = []
        for row in plan['sources']:
            stock = row['instrument_id']
            run = CHECKPOINT / stock / 'run'
            result = read(run / 'result.json') if (run / 'result.json').exists() else results.get(stock, {})
            budget = read(run / 'budget.json') if (run / 'budget.json').exists() else {}
            attempts = budget.get('attempts', [])
            logical = Counter(a.get('logical_request_id') or a.get('request_id') for a in attempts)
            known = [a['usage']['total_tokens'] for a in attempts if isinstance(a.get('usage'), dict)
                and isinstance(a['usage'].get('total_tokens'), int)]
            current = consistency['current_profiles'].get(stock, {})
            no_draft = not current.get('nonempty', False)
            proof_path = run / 'b-review-plan-disk-read.json'
            proof = read(proof_path) if proof_path.exists() else None
            if proof:
                assert proof['sha256'] == sha(run / 'review-plan.json') and proof['reloaded_before_review_batch'] is True
            started_path = run / 'started.json'
            started_stat = started_path.stat() if started_path.exists() else None
            companies.append(dict(instrument_id=stock, started=(run/'started.json').exists(), unstarted=stock in unstarted,
                original_started_marker=dict(path=str(started_path), sha256=sha(started_path),
                    mtime_ns=started_stat.st_mtime_ns, ctime_ns=started_stat.st_ctime_ns,
                    payload_started_epoch=read(started_path).get('started_epoch')) if started_stat else None,
                terminal_state=result.get('state'), review_status=result.get('review_status'),
                failure_code=result.get('failure_code'), error_type=result.get('error_type'),
                execution_root_key=result.get('execution_root_key'), elapsed_seconds=result.get('elapsed_seconds'),
                first=saved_profile(run/'first-api.json'), automatic=saved_profile(run/'automatic-final-api.json'),
                current=current, no_readable_draft=no_draft, core_condition_denominator=3,
                core_conditions_met=0 if no_draft else None,
                accuracy='not_assessable_no_readable_draft' if no_draft else 'not_assessed_by_postrun',
                complete_automatic_chain=not no_draft and result.get('state') == 'completed' and result.get('review_status') in
                    {'completed', 'completed_with_open_findings'}, review_plan_disk_proof=proof,
                physical_requests=budget.get('physical_requests', 0), charged_tokens=budget.get('charged_tokens', 0),
                recoveries=sum(n-1 for key, n in logical.items() if key), max_recoveries_per_logical=max((n-1 for n in logical.values()), default=0),
                known_supplier_total_tokens=sum(known), supplier_usage_known_attempts=len(known),
                supplier_usage_unknown_attempts=len(attempts)-len(known),
                unknown_reserved_tokens=sum(a['charged_tokens'] for a in attempts if a.get('usage_status') == 'unknown_reserved' or not a.get('usage')),
                charged_cost_cny=budget.get('charged_cost_cny', 'unknown' if stock not in unstarted else '0'),
                cost_status=budget.get('cost_status', 'unknown' if stock not in unstarted else 'not_started'),
                ledger_stopped_reason=budget.get('stopped_reason'), ledger_denied_request=budget.get('denied_request'),
                attempt_metadata=attempts,
                provider_stream_observations=[dict(sequence=a.get('sequence'), profile=a.get('profile'), model=a.get('model'),
                    logical_request_id=a.get('logical_request_id'), observation=stream_observation(a.get('stream_summary') or {}),
                    stream_summary=a.get('stream_summary'), reserved_output_tokens=a.get('reserved_output_tokens'),
                    charged_tokens=a.get('charged_tokens'), usage_status=a.get('usage_status')) for a in attempts
                    if stream_observation(a.get('stream_summary') or {})],
                wire_receipts=[wire_metadata(p) for p in sorted((run/'wires').glob('*.json'))]))
        totals = {key: sum(c[key] for c in companies) for key in ('physical_requests', 'charged_tokens', 'recoveries',
            'known_supplier_total_tokens', 'unknown_reserved_tokens', 'supplier_usage_known_attempts', 'supplier_usage_unknown_attempts')}
        totals['known_priced_cost_cny'] = str(sum((Decimal(a['charged_cost_cny']) for c in companies for a in c['attempt_metadata']
            if a.get('charged_cost_cny') not in (None, 'unknown')), Decimal(0)))
        totals['fee_cny'] = 'unknown' if any(c['cost_status'] == 'unknown' for c in companies) else totals['known_priced_cost_cny']
        totals['business_seconds'] = terminal.get('business_seconds')
        totals['wall_seconds'] = terminal.get('wall_seconds')
        totals['provider_stream_observations'] = dict(Counter(o['observation'] for c in companies for o in c['provider_stream_observations']))
        totals['within_group_physical_and_token_caps'] = totals['physical_requests'] <= 60 and totals['charged_tokens'] <= 6000000
        assert all(sha(RUN / p) == h for p, h in original_manifest.items()), 'original run changed during postrun'
        protection = frozen_and_main()
        ARCHIVE.mkdir(exist_ok=True)
        archive_manifest, omitted, hashes = {}, [], {}
        for relative, digest in original_manifest.items():
            if Path(relative).name in {'first-api.json', 'automatic-final-api.json'}:
                omitted.append(dict(path=relative, sha256=digest, reason='duplicate reader projection; canonical writer/wires retained'))
                continue
            if Path(relative).suffix in {'.md', '.csv'}:
                omitted.append(dict(path=relative, sha256=digest, reason='derived full rendering; canonical writer/wires retained'))
                continue
            if digest in hashes:
                omitted.append(dict(path=relative, sha256=digest, identical_archive_path=hashes[digest]))
                continue
            destination = ARCHIVE / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.exists():
                assert sha(destination) == digest, 'never overwrite different evidence bytes'
            else:
                with (RUN / relative).open('rb') as source, destination.open('xb') as target:
                    shutil.copyfileobj(source, target)
            assert sha(destination) == digest == sha(RUN / relative)
            archived = str(destination.relative_to(HERE))
            archive_manifest[archived] = digest
            hashes[digest] = archived
        seal = dict(task='6.GL', original_run_root=str(RUN), original_manifest=original_manifest,
            archive_manifest=archive_manifest, omitted_duplicate_projections_or_bytes=omitted,
            terminal_sha256=sha(terminal_path), plan_sha256=sha(RUN/'b-plan.json'),
            runtime_integrity_sha256=sha(RUN/'b-integrity.json'), collector_sha256=sha(__file__),
            durable_existing_evidence={str(p): sha(p) for p in (HERE/'a-execution-freeze.json', HERE/'a-source-freeze.json',
                HERE/'b-ready.json', HERE/'b-snapshot.json')},
            archived_bytes=sum((HERE/p).stat().st_size for p in archive_manifest),
            source_PDF_cache_copied=False, secrets_or_databases_archived=False, runtime_root_retained=True,
            run_scope='first ordinary six-report group only; successor evidence must use a separate root and seal')
        save_new(SEAL, seal)
        summary = dict(task='6.GL', state='terminal_collected_and_sealed', fixed_denominator=6,
            a_terminal_confirmation=confirmation, terminal_sha256=sha(terminal_path), seal_sha256=sha(SEAL),
            original_group_started_epoch=marker.get('started_epoch'),
            companies=companies, totals=totals, consistency=consistency, protection=protection,
            started_count=sum(c['started'] for c in companies), complete_automatic_count=sum(c['complete_automatic_chain'] for c in companies),
            no_readable_draft=[c['instrument_id'] for c in companies if c['no_readable_draft']],
            unstarted=unstarted, stop_reason=terminal.get('stop_reason'), source_idle_wait_seconds=terminal.get('source_idle_wait_seconds'),
            new_model_calls=0, network_calls=0, semantic_verdicts_created=0, main_writes=0,
            runtime_root_deleted=False, cleanup_authorized=False,
            limits='Read consistency and resource accounting only. No quality pass, HTTP deployment or publication judgment.')
        save_new(SUMMARY, summary)
        return dict(task='6.GL', state=summary['state'], summary=str(SUMMARY), seal=str(SEAL),
            started=summary['started_count'], complete_automatic=summary['complete_automatic_count'],
            no_readable_draft=summary['no_readable_draft'], totals=totals, consistency=consistency['state'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--a-terminal-confirmation', required=True, help='A explicit terminal confirmation; not a send grant')
    arguments = parser.parse_args()
    assert arguments.a_terminal_confirmation.strip()
    assert os.path.ismount(BAK) and all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    with patch.object(socket, 'getaddrinfo', denied), patch.object(socket.socket, 'connect', denied), patch.object(socket.socket, 'connect_ex', denied):
        print(json.dumps(collect(arguments.a_terminal_confirmation), ensure_ascii=False))
