"""GM single-submit HTTP client and original-reader evidence collection."""
from __future__ import annotations

import argparse
import hashlib
from http.client import HTTPConnection
import importlib.util
import json
from pathlib import Path
import time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent.parent
assert ROOT.parent == Path('/home/python/Quote/data/QuoteBak')
spec = importlib.util.spec_from_file_location('gm_runtime', ROOT / 'snapshot/b-runtime.py')
rt = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rt)
PREFIX = '/api/v1/research/company/'


def http(method, path, body=None):
    endpoint = urlsplit(rt.read(ROOT / 'b-endpoint.json')['base_url'])
    assert endpoint.scheme == 'http' and endpoint.hostname == '127.0.0.1' and endpoint.port != 8000
    assert path.startswith(PREFIX) and '?' not in path and '://' not in path
    from dotenv import dotenv_values
    token = dotenv_values(ROOT / 'snapshot/.env')['QUOTE_COMPANY_PROFILE_TASK_TOKEN']
    connection = HTTPConnection(endpoint.hostname, endpoint.port, timeout=30)
    try:
        connection.request(method, path, body=None if body is None else json.dumps(body),
            headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'})
        response = connection.getresponse()
        data = response.read()
        return {'http_status': response.status, 'body': json.loads(data)}
    finally:
        connection.close()


def projection(label, stock):
    detail = http('GET', PREFIX + stock + '/annual-profile')
    rt.save(ROOT / 'http-evidence' / (label + '-detail-check.json'),
        {'http_status': detail['http_status'], 'body_sha256': digest(detail['body'])})
    return detail


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def final_projection():
    path = ROOT / 'http-evidence/final-batch.json'
    assert not path.exists(), 'do not replace the final HTTP response'
    rt.save(path, http('POST', PREFIX + 'annual-profiles/query', {'instrument_ids': list(rt.STOCKS)}))


def failure_signature(stock):
    """Read typed owner failures only; no semantic evaluation or repair here."""
    from research.company_profile.reads import CompanyProfileReadService
    record = CompanyProfileReadService(ROOT / 'output')._latest_by_instrument(
        include_enrichments=True).get(stock)
    review = getattr(getattr(record, 'workpaper', None), 'quality_review', None)
    if getattr(review, 'status', None) in ('completed', 'completed_with_open_findings'):
        return None
    failure = getattr(review, 'execution_failure', None)
    return failure.model_dump(exclude_none=True, exclude={'purpose'}) if failure else None


def run():
    rt.approval()
    assert http('GET', PREFIX + 'annual-profiles')['http_status'] == 200
    marker = ROOT / 'b-group-started.json'
    started = time.time()
    # Never reopen a group, even after a lost response or client interruption.
    with marker.open('x') as stream:
        json.dump({'first_submission_unix': started, 'absolute_deadline_unix': started + 18000,
            'request_ids': [f'6gm-{stock.replace(".", "-")}-{phase}' for stock in rt.STOCKS
                            for phase in ('first_read', 'review_batch')]}, stream)
    deadline = started + 18000
    history, last_failure = [], None
    for stock in rt.STOCKS:
        for phase in ('first_read', 'review_batch'):
            request_id = f'6gm-{stock.replace(".", "-")}-{phase}'
            evidence = ROOT / 'http-evidence' / request_id
            evidence.mkdir(parents=True, exist_ok=False)
            request = {'request_id': request_id, 'action': phase, 'instrument_ids': [stock]}
            rt.save(evidence / 'request.json', request)
            if deadline - time.time() < 3000 + 30:
                rt.save(ROOT / 'b-client-result.json', {'state': 'not_started_deadline',
                    'not_started': {'instrument_id': stock, 'phase': phase, 'request_id': request_id},
                    'history': history})
                final_projection()
                return
            # Deliberately exactly one POST: transport errors are not resubmitted.
            submitted = http('POST', PREFIX + 'annual-profile-tasks', request)
            rt.save(evidence / 'accepted-or-rejected.json', submitted)
            row = {'instrument_id': stock, 'phase': phase, 'request_id': request_id,
                   'http_status': submitted['http_status']}
            history.append(row)
            if submitted['http_status'] == 202:
                task = submitted['body']
                polls = 0
                while time.time() < deadline:
                    status = http('GET', task['status_url'])
                    polls += 1
                    assert status['http_status'] == 200
                    if status['body']['state'] in ('completed', 'failed', 'interrupted'):
                        break
                    time.sleep(2)
                else:
                    rt.save(ROOT / 'b-client-result.json', {'state': 'group_deadline_in_flight', 'history': history})
                    return
                rt.save(evidence / 'status.json', status)
                result = http('GET', task['result_url'])
                rt.save(evidence / 'result.json', result)
                row.update(task_id=task['task_id'], state=status['body']['state'],
                    failure_code=status['body'].get('failure_code'), polls=polls)
            else:
                row.update(state='not_executable', detail=submitted['body'])
                assert submitted['http_status'] == 409 and phase == 'review_batch', 'unexpected rejection; no next submission'
            detail = projection(request_id, stock)
            if submitted['http_status'] == 202 and detail['http_status'] == 200:
                profiles = result['body']['result']['profiles']
                assert len(profiles) == 1 and detail['body'] == profiles[0]
            rt.save(ROOT / 'b-client-result.json', {'state': 'running', 'history': history})
        # Only typed execution causes determine the consecutive-company stop.
        signature = failure_signature(stock)
        if signature and signature == last_failure:
            rt.save(ROOT / 'b-client-result.json', {'state': 'stopped_two_same_core_failures',
                'failure_signature': signature, 'history': history})
            final_projection()
            return
        last_failure = signature
    rt.save(ROOT / 'b-client-result.json', {'state': 'fixed_group_finished', 'history': history,
        'elapsed_wall_seconds': time.time() - started})
    final_projection()


def collect():
    """No new models: original query/export/fresh projection and resource ledgers."""
    rt.integrity()
    assert (ROOT / 'b-server-closed.json').is_file(), 'close the server and its real workers before archiving'
    assert not (rt.HERE / 'b-run-evidence').exists(), 'authoritative run evidence already exists'
    from research.company_profile.reads import CompanyProfileReadService
    comparisons = {'query_export_fresh_HTTP_equal': False}
    try:
        reader = CompanyProfileReadService(ROOT / 'output')
        batch = reader.research_profiles(rt.STOCKS)
        fresh = CompanyProfileReadService(ROOT / 'output').research_profiles(rt.STOCKS)
        assert batch == fresh
        queried = reader.query(rt.STOCKS)
        exported = reader.export(rt.STOCKS, export_directory=ROOT / 'postrun/export')
        actual_response = rt.read(ROOT / 'http-evidence/final-batch.json')
        actual = actual_response['body'] if actual_response['http_status'] == 200 else None
        assert actual == batch, 'actual HTTP projection differs or is missing'
        export_hashes = {str(p.relative_to(ROOT)): rt.sha(p) for p in (ROOT / 'postrun/export').rglob('*') if p.is_file()}
        exported_annual = ROOT / 'postrun/export/annual_profiles.json'
        if batch['profiles']:
            assert rt.read(exported_annual)['profiles'] == batch['profiles']
            assert reader.query(rt.STOCKS) == queried
        else:
            assert not exported_annual.exists()
        comparisons = {'query_sha256': digest(queried), 'fresh_api_sha256': digest(fresh),
            'actual_api_sha256': digest(actual), 'export_files_sha256': export_hashes,
            'export_state': exported.get('state'), 'delivered_profiles': len(batch['profiles']),
            'query_export_fresh_HTTP_equal': True}
    except Exception as exc:
        # A failed comparison must not prevent retaining original failure evidence.
        comparisons['comparison_error_type'] = type(exc).__name__
    rt.save(ROOT / 'b-comparisons.json', comparisons)
    # Copy original run artifacts exactly once; exclude DBs, config and credentials.
    # Do not run while workers are active: A closes the server after client completion.
    import shutil
    destination = rt.HERE / 'b-run-evidence'
    destination.mkdir(exist_ok=False)
    files = []
    for directory in ('output', 'checkpoint', 'http-evidence'):
        for source in sorted((ROOT / directory).rglob('*')):
            if not source.is_file() or source.suffix in ('.sqlite', '.sqlite3', '.db') or source.name.endswith('.lock'):
                continue
            relative = source.relative_to(ROOT)
            target = destination / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
            assert rt.sha(source) == rt.sha(target)
            files.append({'path': str(relative), 'sha256': rt.sha(target), 'bytes': target.stat().st_size})
    for name in ('b-client-result.json', 'b-group-started.json', 'b-server-closed.json', 'b-comparisons.json'):
        source = ROOT / name
        if not source.is_file():
            continue
        shutil.copyfile(source, destination / name)
        files.append({'path': name, 'sha256': rt.sha(source), 'bytes': source.stat().st_size})
    rt.save(rt.HERE / 'b-postrun.json', {'state': 'original_artifacts_archived_A_audit_pending',
        'files': files, 'comparisons': comparisons,
        'query_export_fresh_and_actual_HTTP_equal': comparisons['query_export_fresh_HTTP_equal'],
        'supplier_sends_added_by_collect': 0, 'layers': 'first_read HTTP snapshots / automatic review snapshots / A protection kept separate',
        'root_retained_for_A_audit': str(ROOT), 'quality': 'not assessed by this tool'})
    # Only disposable duplicate exports produced by this collect invocation.
    if comparisons['query_export_fresh_HTTP_equal'] and (ROOT / 'postrun/export').is_dir():
        shutil.rmtree(ROOT / 'postrun/export')
    print(json.dumps({'archived_files': len(files), 'query_export_fresh_HTTP_equal':
        comparisons['query_export_fresh_HTTP_equal'], 'new_model_requests': 0}))
    if not comparisons['query_export_fresh_HTTP_equal']:
        raise SystemExit(1)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=('run', 'collect'))
    command = parser.parse_args().command
    if command == 'run':
        try:
            run()
        except BaseException as exc:
            if (ROOT / 'b-group-started.json').exists():
                path = ROOT / 'b-client-result.json'
                prior = rt.read(path) if path.exists() else {}
                rt.save(path, {**prior, 'state': 'client_stopped_without_resubmission',
                    'error_type': type(exc).__name__})
            raise
    else:
        collect()
