"""Read only original HB business owners; export once for this authorized run."""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import time


REPO = Path('/home/python/Quote')
ROOT = REPO/'data/QuoteBak/company-profile-6hb-b1-ready-dz5PQm'
APP = ROOT/'frozen_app'
CARD = REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-hosted-saved-follow-up-20261207'
CODES = ('002020.SZ','603040.SH')


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    target = ROOT/'read-verification/proof.json'
    if target.exists():
        raise ValueError('read proof already exists; do not overwrite evidence')
    spec = importlib.util.spec_from_file_location('live_read_inputs',APP/'engineering/prepare_saved_followup.py')
    prep = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(prep)
    prep.REPO = APP
    prep.bootstrap(ROOT/'read-verification')
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper import workpaper_elements

    seal = json.loads((ROOT/'seal.json').read_text())
    assert all(sha(APP/n)==h for n,h in seal['files'].items())
    manifest = json.loads((CARD/'engineering/seed-manifest.json').read_text())
    rows = {}
    for code in CODES:
        result_path = ROOT/'results'/f'{code}.json'
        if not result_path.exists():
            raise ValueError(f'{code} has no recorded terminal task result')
        result = json.loads(result_path.read_text())
        output = ROOT/'live'/code/'output'
        reader = CompanyProfileReadService(output)
        query = reader.query((code,))
        export_directory = ROOT/'read-verification'/code/'exports'
        if not (export_directory/'export_manifest.json').exists():
            exported = reader.export((code,),export_directory=export_directory)
            assert query['profiles']==exported['profiles']
        fresh = CompanyProfileReadService(output).query((code,))
        disk = json.loads((export_directory/f'{code}_2025-12-31.json').read_text())
        assert query['profiles'] and query['profiles']==fresh['profiles']==[disk]
        profile = reader.research_profile(code)
        annual = json.loads((ROOT/'read-verification'/code/'exports/annual_profiles.json').read_text())
        assert [profile]==annual['profiles']==CompanyProfileReadService(output).research_profiles((code,))['profiles']
        record = reader._latest_by_instrument(work_id=profile['latest_reading_work_id'],include_enrichments=True)[code]
        paper = record.workpaper
        review = paper.quality_review
        for call in review.calls if review else ():
            if call.contract_status!='accepted':
                continue  # A failed/unreturned call cannot have fabricated accepted bytes.
            receipts = [r for r in record.workpaper_receipts if r['request_id']==call.request_id and r['purpose']==call.purpose]
            assert len(receipts)==1
            receipt = receipts[0]
            assert hashlib.sha256(receipt['raw_content'].encode()).hexdigest()==receipt['response_hash']==call.response_hash
            assert json.loads(receipt['raw_content'])==receipt['response_payload']
        old = manifest['records'][code]
        expected_record_sha = next(x['sha256'] for x in old['selected_members'] if x['path']==old['record_member'])
        seed_path = output/'company_profile_common_core.v1'/f"{old['original_work_id']}.json"
        assert sha(seed_path)==expected_record_sha
        ledger_path = ROOT/'live'/code/'checkpoints/executions'/f'6hb-saved-{code}'/'budget.json'
        ledger = json.loads(ledger_path.read_text())
        attempts = ledger['attempts']
        logical = len({a['logical_request_id'] for a in attempts})
        accepted = sorted({f.revised_fact.fact_id for f in review.findings
            if f.resolution=='corrected_pending_trust' and f.revised_fact is not None}) if review else []
        rows[code] = dict(task_state=result['state'],review_status=review.status if review else None,
            record_work_id=record.work_id,record_path=str(output/'company_profile_common_core.v1'/f'{record.work_id}.json'),
            raw_record_sha256=sha(output/'company_profile_common_core.v1'/f'{record.work_id}.json'),
            original_seed_unchanged=True,query_export_disk_fresh_equal=True,all_accepted_review_receipts_persisted=True,
            retained_request_ids=list(review.retained_request_ids) if review else [],
            visible_fact_records=sum(len(e.facts) for e in workpaper_elements(paper).values()),
            visible_metrics=sum(len(f.metrics) for e in workpaper_elements(paper).values() for f in e.facts),
            unique_accepted_repair_ids=accepted,accepted_finding_count=sum(f.resolution=='corrected_pending_trust' for f in review.findings) if review else 0,
            unresolved_or_limited_findings=[dict(finding_id=f.finding_id,resolution=f.resolution) for f in review.findings
                if f.resolution!='corrected_pending_trust'] if review else [],
            calls=[c.model_dump(mode='json') for c in review.calls] if review else [],
            new_physical=len(attempts),new_logical=logical,new_recoveries=len(attempts)-logical,
            new_conservative_tokens=ledger['charged_tokens'],new_reported_tokens=sum((a.get('usage') or {}).get('total_tokens',0) for a in attempts),
            new_unknown_reservations=sum(a['charged_tokens'] for a in attempts if a.get('usage') is None),
            ledger_stopped_reason=ledger.get('stopped_reason'),cost_cny='unknown',
            export_files={str(p.relative_to(ROOT)):sha(p) for p in (ROOT/'read-verification'/code/'exports').rglob('*') if p.is_file()})
    result = dict(state='actual_two_successors_read_and_resource_verified',at=time.time(),companies=rows,
        totals={k:sum(v[k] for v in rows.values()) for k in ('new_physical','new_logical','new_recoveries','new_conservative_tokens','new_reported_tokens','new_unknown_reservations')},
        seal_sha256=sha(ROOT/'seal.json'),main_research_writes=False,model_calls_by_this_read_check=0,
        interpretation='Actual model acceptance and read consistency, not independent semantic truth or a retrospective GZ/S2 pass.')
    target.parent.mkdir(parents=True,exist_ok=True)
    with target.open('x',encoding='utf-8') as stream:
        json.dump(result,stream,ensure_ascii=False,indent=2)
        stream.write('\n')
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':
    main()
