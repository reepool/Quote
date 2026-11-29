"""Read-only full research projection check after normal quote-system reload."""
import json
from pathlib import Path

import requests


def main():
    root = Path('/home/python/Quote/data/research/company_profile_research_v1_20261123')
    expected = json.loads((root/'twenty-reviewed-current-6ga-20261129.json').read_text())
    session = requests.Session()
    session.trust_env = False
    base = 'http://192.168.188.66:8000/api/v1/research/company'
    catalog = session.get(base+'/annual-profiles', timeout=120)
    catalog.raise_for_status()
    assert catalog.json()['total'] == 79
    response = session.post(base+'/annual-profiles/query',
        json={'instrument_ids': expected['requested_instrument_ids']}, timeout=120)
    response.raise_for_status()
    assert response.json() == expected, 'Deployed gap projection has not loaded or differs from saved research delivery'
    print(json.dumps(dict(state='passed', companies=79, checked_profiles=20,
        status_codes=[catalog.status_code,response.status_code],full_profiles_equal=True,
        new_model_calls=0,research_tasks_submitted=0),ensure_ascii=False))


if __name__ == '__main__':
    main()
