"""Read one terminal GX result for independent source audit; never score it."""
from pathlib import Path
import argparse
import hashlib
import json


def read(path):
    raw = Path(path).read_bytes()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def facts(paper):
    result = {}
    groups = dict(paper['elements'])
    if paper.get('company_features'):
        groups['company_features'] = paper['company_features']
    if paper.get('supply_chain'):
        groups.update(paper['supply_chain'])
    for element, group in groups.items():
        if not isinstance(group, dict):
            continue
        for fact in group.get('facts', []):
            if fact['fact_id'] in result:
                raise ValueError('ambiguous fact ID within one reading')
            result[fact['fact_id']] = {'element': element, 'fact': fact}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    output = args.out.resolve()
    if not output.is_relative_to(here / 'audits') or output.exists():
        raise ValueError('audit output must be a new file inside this card audits/')
    plan, plan_hash = read(args.plan)
    code, = plan['instrument_ids']
    result_path = Path(plan['checkpoint_root']) / 'executions' / plan['run_id'] / 'result.json'
    terminal, terminal_hash = read(result_path)
    item, = terminal['items']
    if not item.get('work_id'):
        raise ValueError('terminal result has no saved reading')
    namespace = Path(plan['output_root']) / 'company_profile_common_core.v1'
    original_path = namespace / (plan['review_plans'][0]['reading_work_id'] + '.json')
    current_path = namespace / (item['work_id'] + '.json')
    original, original_hash = read(original_path)
    current, current_hash = read(current_path)
    before, after = facts(original['workpaper']), facts(current['workpaper'])
    if original['report'] != current['report']:
        raise ValueError('report changed across audit inputs')
    changes = [{'fact_id': fid, 'before': before.get(fid), 'after': after.get(fid)}
               for fid in sorted(before.keys() | after.keys()) if before.get(fid) != after.get(fid)]
    reference, reference_hash = read(here / 'reference-contract.json')
    selected = {r['fact_id'] for r in reference['challenge_targets'] if r['instrument_id'] == code}
    selected.update(r['fact_id'] for r in reference['correct_controls'][code]['facts'])
    selected.update(r['fact_id'] for r in changes)
    quality = current['workpaper'].get('quality_review') or {}
    selected.update(r['affected_fact_id'] for r in quality.get('findings', []) if r.get('affected_fact_id'))
    evidence = {e['evidence_id']: e for e in current['workpaper']['evidence']}
    receipts = [r for r in current.get('workpaper_receipts', []) if r.get('receipt_origin') != 'retained_receipt']
    audit = {'instrument_id': code, 'terminal_state': terminal['state'], 'item': item,
        'reference_sha256': reference_hash, 'plan_sha256': plan_hash, 'terminal_sha256': terminal_hash,
        'original_record_path': str(original_path), 'original_record_sha256': original_hash,
        'current_record_path': str(current_path), 'current_record_sha256': current_hash,
        'original_fact_count': len(before), 'current_fact_count': len(after),
        'authored_changes': changes, 'quality_review': quality,
        'selected_objects': {fid: {'before': before.get(fid), 'after': after.get(fid)} for fid in sorted(selected)},
        'source_evidence': evidence,
        'new_calls': [{k: v for k, v in r.items() if k not in {'raw_content', 'response_payload'}} for r in receipts],
        'repair_and_final_responses': [{k: r.get(k) for k in ('purpose','response_hash','model','response_payload')}
            for r in receipts if r.get('purpose') != 'review_profile_workpaper'],
        'semantic_scoring': 'not performed; source judgment is independent of this mechanical extraction'}
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open('x') as stream:
        json.dump(audit, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    print(json.dumps({'stock': code, 'review_status': quality.get('status'), 'changes': len(changes),
                      'source_judgment': 'required', 'out': str(output)}, ensure_ascii=False))


if __name__ == '__main__':
    main()
