"""Read-only local/API equality for the four A-approved existing research successors."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT=Path('/home/python/Quote'); sys.path.insert(0,str(ROOT))
HERE=Path(__file__).resolve().parent
STOCKS=['601688.SH','000750.SZ','000058.SZ','600820.SH']
MAIN=ROOT/'data/research/company_profile_research_v1_20261123'
jd=lambda v:hashlib.sha256(json.dumps(v,ensure_ascii=False,sort_keys=True).encode()).hexdigest()

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=('local','http'))
    args=parser.parse_args()
    if args.mode=='local':
        from research.company_profile.reads import CompanyProfileReadService
        from research.company_profile.annual_render import render_annual_profiles
        publication=json.loads((HERE/'b-publication-result.json').read_text())
        assert publication['state']=='published'
        reader=CompanyProfileReadService(MAIN)
        expected=reader.research_profiles(STOCKS)
        for row,p in zip(publication['companies'],expected['profiles']):
            assert p['instrument_id']==row['instrument_id'] and p['latest_reading_work_id']==row['safe_work_id']
        texts={p['instrument_id']:json.dumps(p.get('information_gaps'),ensure_ascii=False) for p in expected['profiles']}
        assert '参股联营' in texts['601688.SH']
        assert '研究公募佣金' in texts['000750.SZ']
        assert '电站售电' in texts['000058.SZ']
        assert '租金' in texts['600820.SH']
        (HERE/'a-safe-api4.json').write_text(json.dumps(expected,ensure_ascii=False,indent=2)+'\n')
        rendered=render_annual_profiles(expected['profiles'])
        (HERE/'a-profiles.md').write_text('\n'.join(line.rstrip() for line in rendered.splitlines()).rstrip()+'\n')
        result=dict(task='6.GH',state='local_read_passed',profiles=4,batch_sha256=jd(expected),
                    exact_publication_selected=True,role_gaps_machine_readable=True,model_calls=0)
        (HERE/'a-local-delivery.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    else:
        import requests
        expected=json.loads((HERE/'a-safe-api4.json').read_text())
        session=requests.Session();session.trust_env=False
        base='http://192.168.188.66:8000/api/v1/research/company'
        response=session.post(base+'/annual-profiles/query',json={'instrument_ids':STOCKS},timeout=180)
        response.raise_for_status();assert response.json()==expected
        details=[]
        for profile in expected['profiles']:
            item=session.get(base+'/'+profile['instrument_id']+'/annual-profile',timeout=120)
            item.raise_for_status();assert item.json()==profile
            details.append(dict(instrument_id=profile['instrument_id'],status=item.status_code,sha256=jd(profile)))
        catalog=session.get(base+'/annual-profiles',timeout=180);catalog.raise_for_status()
        assert catalog.json()['total']==99
        result=dict(task='6.GH',state='actual_http_passed',catalog_companies=99,batch_status=response.status_code,
                    batch_sha256=jd(expected),full_projection_equal=True,details=details,
                    model_calls=0,tasks_submitted=0)
        (HERE/'a-http-result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False))

if __name__=='__main__':main()
