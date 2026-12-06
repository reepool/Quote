"""Compare actual GX initial wire inputs with the frozen source contract."""
from pathlib import Path
import argparse
import copy
import hashlib
import json

HERE=Path(__file__).resolve().parent
REPO=Path('/home/python/Quote')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out',required=True)
    args=parser.parse_args()
    destination=HERE/args.out
    if destination.parent!=HERE/'execution' or destination.exists():
        raise ValueError('new output under execution/ required')
    manifest=json.loads((HERE/'engineering/input-manifest.json').read_text())
    runtime=json.loads((HERE/'execution/runtime.json').read_text())
    rows=[]
    for code in runtime['order']:
        plan=json.loads(Path(runtime['plans'][code]['path']).read_text())
        binding=manifest['records'][code]
        root=Path(plan['checkpoint_root'])/'executions'/plan['run_id']/'receipts'
        if not root.exists():
            continue
        for path in sorted(root.glob('*.json')):
            receipt=json.loads(path.read_text())
            request=receipt.get('request',{})
            content=json.loads(request['messages'][-1]['content'])
            if 'draft' not in content:
                continue  # Repair/own-final phases are independently checked later.
            draft=content['draft']
            old=next(r for r in json.loads((REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-research-api-and-model-limits-20261206/model-residuals.json').read_text())['records'].values() if r['instrument_id']==code)
            system='\n'.join(m['content'] for m in request['messages'] if m['role']=='system')
            source_hash=hashlib.sha256(content['source_text'].encode()).hexdigest()
            wire_draft=copy.deepcopy(draft)
            wire_draft['limitations']=[]
            groups=list(wire_draft.get('elements',{}).values())
            groups+=list((wire_draft.get('supply_chain') or {}).values())
            if wire_draft.get('company_features'):
                groups.append(wire_draft['company_features'])
            for group in groups:
                if isinstance(group,dict):
                    group['limitations']=[]
            draft_hash=hashlib.sha256(json.dumps(wire_draft,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
            assert source_hash==binding['full_source_text_sha256'],code
            assert draft_hash==binding['original_wire_draft_sha256'],code
            assert 'in that fact\'s OWN bound evidence_ids' in ' '.join(system.split()),code
            assert not any(k in draft for k in ('quality_review','use_review','findings')),code
            assert not any(k in content for k in ('source_request_context','reference_contract','challenge_targets','correct_controls')),code
            rows.append({'instrument_id':code,'receipt':path.name,'model':request.get('model'),
                'source_hash':source_hash,'old_draft_without_only_author_notes_equal':True,
                'existing_own_citation_instruction_sent':True,'old_reviews_and_A_reference_excluded':True,
                'original_wire_reference':next(c['physical_receipt_member'] for c in old['calls'] if c['purpose']=='review_profile_workpaper')})
    result={'state':'actual_wires_match_frozen_input','actual_initial_attempts_checked':len(rows),'rows':rows,
        'semantic_quality':'not scored by this mechanical check','new_supplier_calls':0}
    destination.parent.mkdir(parents=True,exist_ok=True)
    with destination.open('x') as stream:json.dump(result,stream,ensure_ascii=False,indent=2)
    print(json.dumps({'initial_attempts_checked':len(rows),'all_compared_inputs_match':True}))


if __name__=='__main__':main()
