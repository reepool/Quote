"""Read-only post-reload verification; never starts a model or research task.

Run with scripts/quote_dev_env.sh and the Quote Python in the approved network
environment after an administrator restarts quote-system.
"""
import json
from pathlib import Path

import requests


def main():
    release = json.loads(Path(__file__).with_name('a-release-result.json').read_text())
    session = requests.Session()
    session.trust_env = False
    result = []
    for item in release['releases']:
        stock = item['instrument_id']
        response = session.get(
            f'http://192.168.188.66:8000/api/v1/research/company/{stock}/annual-profile', timeout=120)
        response.raise_for_status()
        profile = response.json()
        assert profile['latest_reading_work_id'] == item['released_work_id'], f'Old reader still active: {stock}'
        if stock == '601156.SH':
            assert any(e['fact'] and e['fact_id'] == 'review-add:R005' for e in profile['facts'])
        result.append(dict(instrument_id=stock,status=response.status_code,current_reading_verified=True))
    print(json.dumps(dict(state='passed',results=result,new_model_tasks=0),ensure_ascii=False))


if __name__ == '__main__':
    main()
