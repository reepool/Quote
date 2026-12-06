"""Verify the approved package through existing read-only LAN endpoints."""
from pathlib import Path
import argparse
import gzip
import hashlib
import json
import time
import urllib.error
import urllib.request

repo = Path('/home/python/Quote')
evidence = repo / 'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-research-api-and-model-limits-20261206'
with gzip.open(evidence / 'api/expected-api-batch-reader-fix.json.gz', 'rt', encoding='utf-8') as stream:
    expected = json.load(stream)
base_url = 'http://192.168.188.66:8000/api/v1'
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
started = time.monotonic()
rows = []
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--output', default='a-live-api.json')
arguments = parser.parse_args()
if Path(arguments.output).name != arguments.output or not arguments.output.endswith('.json'):
    parser.error('output must be a JSON filename in this evidence directory')


def request(path, payload=None):
    body = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(base_url + path, data=body,
        headers={} if body is None else {'Content-Type': 'application/json'})
    began = time.monotonic()
    with opener.open(req, timeout=300) as response:
        value = json.load(response)
        return response.status, value, round(time.monotonic() - began, 3)


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


result = {'card': '6.GW', 'model_calls': 0, 'task_submissions': 0, 'writes': 0,
          'service_restarts': 0, 'endpoints': rows}
try:
    stocks = expected['requested_instrument_ids']
    status, actual, seconds = request('/research/company/annual-profiles/query', {'instrument_ids': stocks})
    rows.append({'method': 'POST_read_only_query', 'status': status, 'elapsed_seconds': seconds,
                 'equal_expected': actual == expected, 'delivered': actual.get('delivered'),
                 'sha256': digest(actual), 'expected_sha256': digest(expected)})
    mismatches = [] if actual == expected else ['batch']
    by_code = {p['instrument_id']: p for p in expected['profiles']}
    for code in stocks:
        status, actual, seconds = request('/research/company/' + code + '/annual-profile')
        rows.append({'instrument_id': code, 'status': status, 'elapsed_seconds': seconds,
                     'equal_expected': actual == by_code[code], 'sha256': digest(actual)})
        if actual != by_code[code]:
            mismatches.append(code)
    status, catalog, seconds = request('/research/company/annual-profiles')
    rows.append({'method': 'GET_catalog', 'status': status, 'elapsed_seconds': seconds,
                 'total': catalog.get('total'),
                 'all_twenty_present': set(stocks) <= {p['instrument_id'] for p in catalog['profiles']}})
    if not rows[-1]['all_twenty_present']:
        raise ValueError('catalog does not contain every approved stock')
    result['state'] = 'actual_API_differs' if mismatches else 'all20_actual_detail_and_batch_equal'
    result['mismatches'] = mismatches
except (OSError, ValueError, urllib.error.URLError) as exc:
    result.update(state='actual_API_not_verified', failure_type=type(exc).__name__, failure=str(exc))
finally:
    result['elapsed_seconds'] = round(time.monotonic() - started, 3)
    output = evidence / arguments.output
    if output.exists():
        raise FileExistsError('retain original live verification: ' + str(output))
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(result, ensure_ascii=False))
if result['state'] != 'all20_actual_detail_and_batch_equal':
    raise SystemExit(1)
