"""Zero-network reproduction of the stopped HC report-identity guard mismatch."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import time


REPO=Path('/home/python/Quote')
ROOT=REPO/'data/QuoteBak/company-profile-6hc-b2-seal-qjrrCK0p'
REL=Path('openspec/changes/restore-company-profile-llm-led-generalization/workpaper-hosted-prospective20-20261207/engineering')


def main():
    app=ROOT/'app'
    sys.path.insert(0,str(app/REL))
    spec=importlib.util.spec_from_file_location('stopped_guard',app/REL/'hosted_run.py')
    guard=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(guard)
    frozen=json.loads((ROOT/'seal.json').read_text())
    helper=guard.module('stopped_asset_projection',app/guard.GZ_REL/'live_operator.py')
    helper.bootstrap(app,ROOT/'diagnosis-logs')
    from research.company_profile.models import ReportIdentity

    rows=[]
    for code in frozen['order'][:2]:
        company=next(c for c in frozen['companies'] if c['instrument_id']==code)
        asset=helper.asset_for(company)
        checkpoint=next((ROOT/'companies'/code/'output/company_profile_common_core.v1/checkpoints').glob('*.json'))
        current=json.loads(checkpoint.read_text())['report']
        expected=ReportIdentity(instrument_id=code,
            report_id=str(asset.get('source_asset_id') or asset.get('filing_id') or asset['source_announcement_id']),
            document_version=company['document_version'],report_period=asset['report_period'],
            published_at=asset['published_at'],document_type='annual_report').model_dump(mode='json')
        differing={k:dict(expected=expected.get(k),actual=current.get(k)) for k in set(expected)|set(current) if expected.get(k)!=current.get(k)}
        assert set(differing)=={'report_id'}
        assert current['report_id']==company['source']['asset_id']==asset['source_file_id']
        # Reconstruct the report field, not a missing original HTTP request.
        payload=dict(messages=[dict(role='user',content=json.dumps(dict(report=current)))])
        calls=[]
        async def never_network(*args):
            calls.append(True)
            raise AssertionError('The stopped guard must not reach its delegate')
        with tempfile.TemporaryDirectory(prefix='company-profile-6hc-live-diag-',dir=REPO/'data/QuoteBak') as directory:
            testroot=Path(directory)
            (testroot/'group-start.json').write_text(json.dumps(dict(deadline_monotonic=time.monotonic()+30)))
            rejected=False
            try:
                asyncio.run(guard.send_guard(testroot,{**company,'expected_wire_report':expected},
                    {'scorpio.reepool.com'},never_network)(None,'https://scorpio.reepool.com/v1',{},payload,10))
            except PermissionError:
                rejected=True
            assert rejected and not calls and (testroot/'BLOCK_SENDS').exists()
        rows.append(dict(instrument_id=code,checkpoint=str(checkpoint),actual_report=current,
            stopped_guard_expected_report=expected,differing=differing,
            source_projection_keys=dict(asset_id=asset.get('asset_id'),source_file_id=asset.get('source_file_id'),
                source_asset_id=asset.get('source_asset_id'),filing_id=asset.get('filing_id'),
                source_announcement_id=asset.get('source_announcement_id')),
            rejected_locally_without_delegate=True,delegate_invocations=0))
    result=dict(state='root_cause_reproduced_without_network',at=datetime.now(timezone.utc).isoformat(),rows=rows,
        root_cause='Operator independently constructed expected report_id from raw source_announcement_id; the application used the registered source_asset_id. All other ReportIdentity fields match. Public in-scope reports were falsely rejected before receipt/HTTP transport.',
        responsibility='This card operator and A preflight composition coverage, not supplier/model semantic capability or shared gateway routing.',
        test_gap='Old fixture exercised the original TaskService but not the new real leaf identity builder; boundary unit test used caller-authored matching expected report and never registered the actual asset.',
        ledger_caution='Two budget reservations are retained as failed_or_cancelled/usage unknown; no actual supplier HTTP send is evidenced and the guard path delegates zero times. Do not describe reservations as two model calls or invent usage/refunds.',
        current_run='Stopped, no hotfix/resend/approval extension. Any code correction applies prospectively only, never to the sealed current app.')
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':main()
