"""Read-only actual HTTP equality with the original-owner local projection hash."""
import hashlib
import json
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def main():
    published = json.loads((HERE / 'a-publication.json').read_text())
    assert published['state'] == 'published'
    session = requests.Session()
    session.trust_env = False
    base = 'http://192.168.188.66:8000/api/v1/research/company'
    response = session.get(base + '/600377.SH/annual-profile', timeout=120)
    response.raise_for_status()
    profile = response.json()
    assert digest(profile) == published['profile_sha256']
    batch = session.post(base + '/annual-profiles/query', json={'instrument_ids': ['600377.SH']}, timeout=120)
    batch.raise_for_status()
    assert batch.json()['profiles'] == [profile] and batch.json()['missing_instrument_ids'] == []
    result = {'task': '6.GD', 'state': 'passed', 'detail_status': response.status_code, 'batch_status': batch.status_code,
        'complete_profile_equal_original_owner': True, 'latest_reading_work_id': profile['latest_reading_work_id'],
        'profile_sha256': digest(profile), 'model_calls': 0, 'tasks_submitted': 0, 'service_restarted': False}
    (HERE / 'a-http-result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
