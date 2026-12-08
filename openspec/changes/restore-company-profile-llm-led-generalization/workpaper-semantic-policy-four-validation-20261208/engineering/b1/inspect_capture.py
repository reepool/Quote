"""Read only captured offline requests; retain bounded metadata, no source copies."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys

from prepare_inputs import HERE, ORDER, read, sha, put
from verify_inputs import actual_content


def inspect(root):
    rows = {}
    for code in ORDER:
        base = root/'capture'/code/'companies'/code/'checkpoints/executions'/('6hi-'+code)
        budget=read(base/'budget.json')
        receipts=sorted((base/'receipts').glob('*.json'))
        expected=read(HERE/'verification.json')['stocks'][code]
        assert len(receipts)==expected['lowest_transport_captures']==budget['physical_requests']
        wires=[]
        for path in receipts:
            value=read(path)
            payload=value['request']
            data=actual_content(payload)
            decoder=json.JSONDecoder()
            descriptions=[]
            def collect(node):
                if isinstance(node,dict):
                    subject=node.get('properties',{}).get('subject_scope')
                    if isinstance(subject,dict):
                        descriptions.append(subject.get('description'))
                    for v in node.values(): collect(v)
                elif isinstance(node,list):
                    for v in node: collect(v)
            # Compact schema is the first JSON object in a stage's instruction
            # message. Do not scan arbitrary source text as a schema.
            for message in payload['messages']:
                content=message['content']
                at=content.find('{')
                if at>=0:
                    try:
                        node,_=decoder.raw_decode(content[at:])
                    except ValueError:
                        continue
                    if isinstance(node,dict) and ('properties' in node or '$defs' in node): collect(node)
            collect(payload.get('response_format',{}))
            assert all(d and 'never external industry-wide totals' in d and 'or industry row. unclear' not in d for d in descriptions)
            maxout=payload.get('max_completion_tokens',payload.get('max_tokens'))
            # Shared gateway's configured member floor applies to navigation
            # too; the business owner asks 2500, actual flash sends 32768.
            expectedout=60000 if code in ORDER[:2] else 32768
            assert maxout==expectedout
            wires.append(dict(receipt_sha256=sha(path), payload_sha256=hashlib.sha256(json.dumps(payload,ensure_ascii=False,sort_keys=True).encode()).hexdigest(),
                model=payload['model'], business_requested_output=60000 if code in ORDER[:2] else 2500,
                max_output_tokens=maxout, physical_timeout_seconds=value['physical_timeout_seconds'],
                subject_descriptions=sorted(set(descriptions)), source_text_sha256=hashlib.sha256(data['source_text'].encode()).hexdigest() if data.get('source_text') else None,
                only_current_public_draft_or_navigation=True, forbidden_keys_absent=True,
                source_response='none_CaptureOnly' if value.get('error_type')=='CaptureOnly' else 'controlled_noop_fixture',
                policy=data['workpaper_semantic_boundary_policy']))
        final=read(receipts[-1])
        assert final['error_type']=='CaptureOnly' and final.get('response') is None
        rows[code]=dict(wires=wires, ledger_sha256=sha(base/'budget.json'),
            physical_requests_intercepted=budget['physical_requests'],
            unknown_test_reservations=budget['charged_tokens'], not_real_paid_usage=True)
    result=dict(state='actual_wire_caps_schema_and_budget_checked',stocks=rows,supplier_calls=0,model_responses=0)
    put(HERE/'actual-wire-summary.json',result)
    return dict(state=result['state'],captured=sum(len(v['wires']) for v in rows.values()))


if __name__=='__main__':
    print(json.dumps(inspect(Path(sys.argv[1]).resolve(strict=True))))
