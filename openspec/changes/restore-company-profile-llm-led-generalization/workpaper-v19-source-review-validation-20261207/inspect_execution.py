"""Read actual GY wires/status; compare evidence scope without semantic scoring."""
from pathlib import Path
import argparse
import hashlib
import json

HERE=Path(__file__).resolve().parent


def read(path):return json.loads(Path(path).read_text())
def digest(value):return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def content(value):
    try:return json.loads(value)
    except ValueError:return json.loads(value.rsplit('\n\n',1)[-1])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out')
    args=parser.parse_args()
    runtime=read(HERE/'execution/runtime.json');manifest=read(HERE/'engineering/input-manifest.json')
    rows=[];checks=[];prefixes={}
    for code in runtime['order']:
        plan=read(runtime['plans'][code]['path']);binding=manifest['records'][code]
        run=Path(plan['checkpoint_root'])/'executions'/plan['run_id']
        if not run.exists():continue
        wire_rows=[]
        for path in sorted((run/'receipts').glob('*.json')):
            receipt=read(path);payload=receipt['request'];messages=payload['messages']
            data=content(messages[-1]['content'])
            phase='unknown';scope=None
            if 'source_text' in data and 'draft' in data:
                phase='shard'
                draft=data['draft'];groups=list(draft.get('elements',{}).values())+list((draft.get('supply_chain')or{}).values())
                if draft.get('company_features'):groups.append(draft['company_features'])
                ids=[f['fact_id']for g in groups if isinstance(g,dict)for f in g.get('facts',[])]
                found=[s for s in binding['shards']if s['fact_ids']==ids]
                assert len(found)==1,(code,path.name,'shard IDs changed')
                scope=found[0]['index']
                assert hashlib.sha256(data['source_text'].encode()).hexdigest()==found[0]['source_text_sha256'],(code,scope)
                assert 'quality_review'not in draft and 'use_review'not in draft
                checks.append({'instrument_id':code,'receipt':path.name,'shard':scope,
                    'actual_fact_ids_equal':True,'actual_own_and_definition_source_hash_equal':True})
            elif len(messages)>=3:
                source=content(messages[1]['content'])
                assert hashlib.sha256(source['source_text'].encode()).hexdigest()==binding['full_source_text_sha256'],code
                phase=('repair'if 'repair_targets'in data else 'verify'if 'candidates'in data else 'macro'if 'draft'in data else 'full_packet_other')
                prefix=digest(messages[:2]);prefixes.setdefault(code,[]).append({'phase':phase,'sha256':prefix,'model':payload['model']})
            assert not any(k in data for k in ('challenge_targets','correct_controls','reference_contract','quality_review','use_review'))
            feedback=data.get('source_validation_feedback')or{}
            if feedback:
                assert feedback.get('trust')=='untrusted_program_diagnostics_not_source_evidence'
            wire_rows.append({'receipt':path.name,'phase':phase,'shard':scope,'model':payload['model'],
                'status_code':receipt.get('status_code'),'elapsed_seconds':receipt.get('elapsed_seconds'),
                'program_advisory_present':bool(feedback),
                'literal_advisories':feedback.get('literal_advisories',[]),
                'source_rejections':feedback.get('rejections',[]),
                'feedback_trust':feedback.get('trust'),
                'usage':(receipt.get('response')or{}).get('usage')})
        budget=read(run/'budget.json')if(run/'budget.json').exists()else{}
        rows.append({'instrument_id':code,'wire_count':len(wire_rows),'wires':wire_rows,
            'charged_tokens':budget.get('charged_tokens'),'http_rejected_no_inference_count':budget.get('http_rejected_no_inference_count'),
            'reported_cached_tokens':budget.get('reported_cached_tokens'),'reported_reasoning_tokens':budget.get('reported_reasoning_tokens')})
    result={'scope':'Only mechanical request/evidence/telemetry comparison; no semantic verdict.',
        'companies':rows,'shard_wire_checks':checks,'full_packet_prefixes':prefixes,'new_model_calls':0}
    if args.out:
        target=(HERE/args.out).resolve()
        if target.parent!=HERE/'execution'or target.exists():raise ValueError('new execution/ output required')
        with target.open('x')as stream:json.dump(result,stream,ensure_ascii=False,indent=2)
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':main()
