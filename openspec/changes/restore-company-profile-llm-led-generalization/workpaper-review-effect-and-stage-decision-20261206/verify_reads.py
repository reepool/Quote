"""Verify current GX saved reads/export/fresh without network or model work."""
from pathlib import Path
import hashlib
import json
import sys
from tempfile import TemporaryDirectory

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE/'engineering'))
import live_operator as operator


def guard(event,args):
    if event in {'socket.connect','socket.getaddrinfo','socket.bind','sqlite3.connect'}:
        raise PermissionError('GX read verification denies network/database construction')


def sha(value):
    return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def main():
    runtime=operator.read(HERE/'execution/runtime.json')
    operator.verify(runtime)
    operator.bootstrap(Path(runtime['app']))
    sys.addaudithook(guard)
    from research.company_profile.reads import CompanyProfileReadService
    rows=[]
    with TemporaryDirectory(prefix='company-profile-6gx-readcheck-',dir='/home/python/Quote/data/QuoteBak') as temp:
        for code in runtime['order']:
            plan=operator.read(runtime['plans'][code]['path'])
            namespace=Path(plan['output_root'])/'company_profile_common_core.v1'
            before={p.name:operator.sha(p) for p in namespace.glob('*.json')}
            reader=CompanyProfileReadService(plan['output_root'])
            profile=reader.research_profile(code)
            query=reader.query((code,))
            out=Path(temp)/code
            exported=reader.export((code,),export_directory=out)
            fresh=CompanyProfileReadService(plan['output_root'])
            assert fresh.research_profile(code)==profile
            assert fresh.query((code,))==query
            assert exported['profiles']==query['profiles']
            assert operator.read(out/'annual_profiles.json')['profiles']==[profile]
            assert before=={p.name:operator.sha(p) for p in namespace.glob('*.json')}
            rows.append({'instrument_id':code,'query_export_fresh_equal':True,'records_unchanged':True,
                'research_profile_sha256':sha(profile),'latest_reading_work_id':profile['latest_reading_work_id'],
                'visible_fact_count':sum(r['fact'] is not None for r in profile['facts']),
                'actual_current_reading_count':len(profile['readings']),
                'limits_and_gaps_not_asserted_closed':True})
    value={'state':'all6_saved_query_export_fresh_equal','companies':rows,'new_model_calls':0,
        'network_calls':0,'main_store_writes':0,'temporary_exports_removed':True,
        'scope':'Mechanical consistency only. Current isolated automatic observations contain declared residual errors/uncertainty; they were not installed into the guarded main research API.'}
    with (HERE/'execution/read-consistency.json').open('x') as stream:json.dump(value,stream,ensure_ascii=False,indent=2)
    print(json.dumps({'state':value['state'],'companies':len(rows),'model_calls':0}))


if __name__=='__main__':main()
