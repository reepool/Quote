"""A-only read-only HTTP binding of current gaps; no model task is submitted."""
import hashlib
import json
from pathlib import Path
import requests

HERE=Path(__file__).resolve().parent
ROOT=Path('/home/python/Quote')
OLD=HERE.parent/'workpaper-compact-real-effect-20261130'
STOCKS=['601688.SH','000750.SZ','000058.SZ']
FACTS={'601688.SH':'RM-N01','000750.SZ':'rm-n1','000058.SZ':'N014'}
jd=lambda value:hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True).encode()).hexdigest()
session=requests.Session();session.trust_env=False
response=session.post('http://192.168.188.66:8000/api/v1/research/company/annual-profiles/query',
                      json={'instrument_ids':STOCKS},timeout=180)
response.raise_for_status();batch=response.json()
expected={p['instrument_id']:p for p in json.loads((OLD/'a-safe-api4.json').read_text())['profiles']}
rows=[]
for profile in batch['profiles']:
    stock=profile['instrument_id']; assert stock in STOCKS and profile==expected[stock]
    latest=profile['latest_reading_work_id']
    reading=next(r for r in profile['readings'] if r['work_id']==latest)
    gaps=[g for g in profile['information_gaps'] if g.get('reading_work_id')==latest
          and g.get('fact_id')==FACTS[stock] and g.get('review_basis')=='independent_source_check']
    assert len(gaps)==1
    rows.append(dict(instrument_id=stock,current_profile_sha256=jd(profile),base_work_id=latest,
        base_workpaper_sha256=reading['workpaper_sha256'],report=profile['report'],
        target_gap=gaps[0],target_gap_sha256=jd(gaps[0]),fact_id=FACTS[stock],
        existing_visible_facts=sum(f['fact'] is not None for f in profile['facts']),
        existing_visible_metrics=sum(len(f['fact']['metrics']) for f in profile['facts'] if f['fact'] is not None)))
assert len(rows)==3 and not batch['missing_instrument_ids']
out=dict(task='6.GI',state='actual_API_current_gap_baseline_frozen',http_status=response.status_code,
    stocks=STOCKS,companies=rows,full_current_profiles_equal_GH_safe_publication=True,
    model_calls=0,tasks_submitted=0,model_input_allowed=False,
    reason='Gap text contains independent human findings; send research questions only, never these answers as source.')
(HERE/'a-api-baseline.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'task':'6.GI','HTTP':response.status_code,'companies':len(rows),
    'base_work_ids':[r['base_work_id'] for r in rows],'model_calls':0},ensure_ascii=False))
