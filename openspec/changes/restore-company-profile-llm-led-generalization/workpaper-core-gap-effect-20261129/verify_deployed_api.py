"""Read-only HTTP parity for the two explicitly published 6.GC enrichments."""
import hashlib
import json
from pathlib import Path
import sys

import requests

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent


def main():
    approval = json.loads((HERE / 'a-publication-approval.json').read_text())
    preview = json.loads((HERE / 'b-publication-check.json').read_text())
    assert approval['authorized'] and preview['state'] == 'checked_not_published'
    expected_hashes = {t['instrument_id']: t['preview_profile_sha256'] for t in preview['targets']}
    for target in approval['targets']:
        raw = Path(target['record_path'])
        published = ROOT / 'data/research/company_profile_research_v1_20261123/company_profile_common_core.v1' / raw.name
        assert hashlib.sha256(published.read_bytes()).hexdigest() == target['sha256']
    stocks = ['601818.SH', '300059.SZ']
    session = requests.Session()
    session.trust_env = False
    base = 'http://192.168.188.66:8000/api/v1/research/company'
    catalog = session.get(base + '/annual-profiles', timeout=120)
    catalog.raise_for_status()
    assert catalog.json()['total'] == 79
    responses, profiles = [], []
    for stock in stocks:
        response = session.get(base + '/' + stock + '/annual-profile', timeout=120)
        response.raise_for_status()
        expected = response.json()
        profile_hash = hashlib.sha256(json.dumps(expected, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
        assert profile_hash == expected_hashes[stock], 'deployed detail differs from original-reader preview: ' + stock
        profiles.append(expected)
        responses.append({'instrument_id': stock, 'status': response.status_code,
            'profile_sha256': profile_hash,
            'latest_reading_work_id': expected['latest_reading_work_id']})
    batch = session.post(base + '/annual-profiles/query', json={'instrument_ids': stocks}, timeout=120)
    batch.raise_for_status()
    assert batch.json() == {
        'schema_version': 'company_profile_research_batch.v1', 'state': 'found',
        'requested_instrument_ids': stocks, 'delivered': 2, 'profiles': profiles,
        'missing_instrument_ids': [], 'missing': [], 'coverage_assessment': 'selected_scope_only',
        'full_report_completeness': 'not_assessed', 'research_only': True,
        'production_authorization': 'not_authorized'}
    result = {'task': '6.GC', 'state': 'passed', 'companies': 79, 'details': responses,
        'batch_status': batch.status_code, 'complete_profiles_equal': True,
        'new_model_calls': 0, 'research_tasks_submitted': 0,
        'execution_environment': 'approved network execution', 'service_restarted': False}
    (HERE / 'a-http-result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
