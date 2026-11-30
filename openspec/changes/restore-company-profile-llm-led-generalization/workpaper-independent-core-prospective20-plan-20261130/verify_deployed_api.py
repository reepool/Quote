"""Read-only equality of persisted safe20 and actual research HTTP projections."""
import hashlib
import json
from pathlib import Path
import requests

HERE=Path(__file__).resolve().parent
jd=lambda v:hashlib.sha256(json.dumps(v,ensure_ascii=False,sort_keys=True).encode()).hexdigest()


def main():
    expected=json.loads((HERE/'a-safe-api20.json').read_text())
    publication=json.loads((HERE/'a-publication.json').read_text()); assert publication['state']=='published'
    session=requests.Session(); session.trust_env=False
    base='http://192.168.188.66:8000/api/v1/research/company'
    catalog=session.get(base+'/annual-profiles',timeout=180); catalog.raise_for_status()
    assert catalog.json()['total']==99
    batch=session.post(base+'/annual-profiles/query',json={'instrument_ids':expected['requested_instrument_ids']},timeout=180)
    batch.raise_for_status(); assert batch.json()==expected
    details=[]
    # One per main stratum proves detail and batch share the original projection.
    for profile in expected['profiles'][:4]:
        response=session.get(base+'/'+profile['instrument_id']+'/annual-profile',timeout=120)
        response.raise_for_status(); assert response.json()==profile
        details.append({'instrument_id':profile['instrument_id'],'status':response.status_code,'profile_sha256':jd(profile)})
    result={'task':'6.GF','state':'passed','catalog_status':catalog.status_code,'catalog_companies':99,
        'batch_status':batch.status_code,'batch_profiles':20,'full_profiles_equal':True,
        'batch_sha256':jd(expected),'details':details,'new_model_calls':0,'tasks_submitted':0,'service_restarted':False}
    (HERE/'a-http-result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':main()
