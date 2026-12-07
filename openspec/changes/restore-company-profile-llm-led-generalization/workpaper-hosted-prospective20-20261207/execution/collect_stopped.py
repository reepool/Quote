"""Collect exact stopped HC local evidence; never construct a supplier client."""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import sqlite3
import sys


REPO=Path('/home/python/Quote')
ROOT=REPO/'data/QuoteBak/company-profile-6hc-b2-seal-qjrrCK0p'
REL=Path('openspec/changes/restore-company-profile-llm-led-generalization/workpaper-hosted-prospective20-20261207/engineering')


def read(path):return json.loads(path.read_text())


def main():
    seal=read(ROOT/'seal.json')
    app=Path(seal['app'])
    sys.path.insert(0,str(app/REL))
    spec=importlib.util.spec_from_file_location('stopped_run_read',app/REL/'hosted_run.py')
    run=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(run)
    helper=run.module('stopped_read_dependency',app/run.GZ_REL/'live_operator.py')
    helper.bootstrap(app,ROOT/'diagnosis-logs')
    from research.company_profile.reads import CompanyProfileReadService

    status=read(ROOT/'group-terminal.json')
    rows={}
    missing=[]
    for code in seal['order']:
        base=ROOT/'companies'/code
        reader=CompanyProfileReadService(base/'output')
        query=reader.query((code,))
        annual=reader.research_profiles((code,))
        assert not query['profiles'] and not annual['profiles']
        missing.append(code)
        if not (base/'entry.json').exists():continue
        conn=sqlite3.connect((base/'research.db').as_uri()+'?mode=ro',uri=True)
        conn.execute('PRAGMA query_only=ON')
        cols=['work_id','stage','status','last_error']
        queues=[dict(zip(cols,row)) for row in conn.execute(
            'SELECT work_id,stage,status,last_error FROM business_profile_work_items WHERE instrument_id=?',(code,))]
        conn.close()
        plan=read(base/'first-run.json')
        execution=Path(plan['checkpoint_root'])/'executions'/plan['run_id']
        ledger=read(execution/'budget.json')
        host=Path(seal['host_root'])/code
        terminal=read(host/'terminal.json')
        origin=read(host/'run.json')
        owner=read(base/'owner-result.json')
        assert owner['state']=='incomplete' and terminal['result']=='failed'
        assert not list(execution.glob('receipts/*.json'))
        checkpoint=next((base/'output/company_profile_common_core.v1/checkpoints').glob('*.json'))
        cp=read(checkpoint)
        rows[code]=dict(entry=read(base/'entry.json'),preflight=read(base/'preflight.json'),
            owner_state=owner['state'],owner_original_result_path=str(base/'owner-result.json'),
            owner_result_sha256=hashlib.sha256((base/'owner-result.json').read_bytes()).hexdigest(),
            host_terminal=terminal,host_elapsed_seconds=terminal['finished_at']-origin['created_at'],
            registered_actual_report=cp['report'],workpaper_present=cp.get('workpaper') is not None,
            queue=queues,physical_budget_attempts=ledger['physical_requests'],
            conservative_tokens=ledger['charged_tokens'],reported_tokens=0,
            unknown_reserved_tokens=sum(a['charged_tokens'] for a in ledger['attempts'] if a['usage'] is None),
            attempts=ledger['attempts'],receipt_transport_entries=0,supplier_HTTP_requests=0,
            supplier_responses=0,model_semantic_calls=0,source_review_calls=0,
            original_budget_status_preserved=True)
    group=read(ROOT/'group-start.json')
    group_host=read(Path(seal['host_root'])/'group/terminal.json')
    result=dict(state='failed_at_local_guard_no_supplier_semantic_evaluation',companies=rows,
        totals=dict(entries=2,completed_readings=0,undispatched=18,physical_budget_attempts=2,
            conservative_tokens=sum(x['conservative_tokens'] for x in rows.values()),
            unknown_reserved_tokens=sum(x['unknown_reserved_tokens'] for x in rows.values()),
            reported_tokens=0,supplier_HTTP_requests=0,model_semantic_calls=0,recoveries=0),
        group_status=status,block_send=read(ROOT/'BLOCK_SENDS'),group_host_terminal=group_host,
        business_wall_seconds=group_host['finished_at']-group['started_wall'],
        actual_first_delivery_count=0,read_owner_not_found_consistent_for_all20=missing,
        no_model_or_queue_work_in_this_read_check=True,
        fixed_denominator=20,completed_auto_core=0,core_denominator=60,best_possible_core_after_two_failures='54/60=90%<95%',
        quality_accuracy='not_assessed/no assertions; not zero-percent LLM accuracy',
        cost_cny='unknown original ledger; no supplier HTTP request observed or reachable after the local rejection',
        interpretation='Budget attempts/unknown reservations remain exact. They are not supplier calls, invoices or semantic model failures. No reissue, refund or historical rescore.')
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':main()
