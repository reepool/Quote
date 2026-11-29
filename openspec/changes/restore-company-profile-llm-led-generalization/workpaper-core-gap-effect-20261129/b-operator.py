"""6.GC parameter-only TaskService adapter. prepare is offline; A alone runs run/publish."""
from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import asdict
from decimal import Decimal
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import ssl
import sys
import threading
import time
from types import SimpleNamespace
from urllib.parse import urlsplit

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
GA = HERE.parent / 'workpaper-complete-auto-prospective20-20261129'
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
BASELINE = ROOT / 'data/QuoteBak/company-profile-6gc-a-jfMoldgZ/baseline.json'
CARD = HERE.parent / 'company-profile-core-gap-effect-card.md'
PLAN = HERE / 'b-plan.json'
EXTRACT, REVIEW = 'semantic_extraction__deepseek', 'semantic_extraction__scorpio_grok'
STOCKS = ('600377.SH', '601818.SH', '300059.SZ')
TARGETS = {
    '601818.SH': [{'element': 'revenue_model', 'question': '请按本报告目录定位金融市场业务的完整经营条线，说明该条线提供什么产品或服务、如何经营并产生收入；保留原文限定及实际未获取范围，不追求可选数字齐全。'}],
    '300059.SZ': [{'element': 'revenue_model', 'question': '请按本报告目录定向查阅证券服务及相关收入附注，说明证券服务如何提供服务并产生收入，区分不同业务与会计科目；依据原文保留限定，不猜金额，不以基金或数据服务代替证券业务说明。'}],
}


def read(path):
    return json.loads(Path(path).read_text())


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def jd(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def save(path, value):
    from research.company_profile.task_entry import _save_result
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    _save_result(path, value)


def environment():
    assert sys.executable == '/home/python/miniconda3/envs/Quote/bin/python'
    assert os.path.ismount(ROOT / 'data/QuoteBak')
    assert all(os.environ.get(k) == str(ROOT / 'data/QuoteBak') for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))


def configuration():
    """Reuse the already exercised FN task-local profile binding, not shared edits."""
    from utils.llm import load_project_environment
    from utils.config_manager import UnifiedConfigManager
    from research.company_profile.operations import _resolve_shared_asset_access
    load_project_environment()
    path = HERE.parent / 'workpaper-current-version-acceptance-20261125/acceptance-operator-corrected.py'
    spec = importlib.util.spec_from_file_location('six_gc_original_config', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    research = UnifiedConfigManager('config').get_research_config()
    access = _resolve_shared_asset_access(SimpleNamespace(research_config=research))
    return research, module.bound_config(), access


def identity():
    from research.company_profile.workpaper import BUSINESS_ROLE_QUALITATIVE_CORE_POLICY
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, GROUPED_DECIMAL_METRIC_FORMAT_POLICY
    value = workpaper_processing_identity(real=True, review=True, review_profile=REVIEW,
        subject_scope_limits=True, business_role_review_policy=BUSINESS_ROLE_QUALITATIVE_CORE_POLICY)
    value.update(logical_request_timeout_seconds=2450.0, review_max_output_tokens=16384,
        repair_profile=EXTRACT, **{METRIC_FORMAT_FLAG: GROUPED_DECIMAL_METRIC_FORMAT_POLICY})
    return value


def protected():
    baseline = read(BASELINE)
    for name, expected in baseline['research_files'].items():
        assert digest(ROOT / name) == expected, 'research drift: ' + name
    assert len(baseline['research_files']) == 501
    assert {str(p.relative_to(ROOT)) for p in MAIN.rglob('*') if p.is_file()} == set(baseline['research_files'])
    for name, expected in baseline['ga_files'].items():
        assert digest(GA / name) == expected, 'GA drift: ' + name
    return dict(research_files=501, ga_files=len(baseline['ga_files']), changed=0, main_writes=0)


def source(row, item=None):
    """Load the exact full native cache; normal selector owns section boundaries."""
    from research.company_profile.operations import OfficialAnnualReportPageSource
    assert digest(row['pdf']) == row['document_version']
    assert digest(row['cache_path']) == row['cache_sha256']
    artifact = json.loads(gzip.decompress(Path(row['cache_path']).read_bytes()))
    assert artifact['source_content_hash'] == row['document_version'] and artifact['status'] == 'parsed'
    pages = [dict(page=int(p['page_number']), text=str(p['text'] or ''),
        readable=p['native_text_status'] == 'extracted' and bool(str(p['text'] or '').strip())) for p in artifact['pages']]
    report = row['report']
    asset = dict(source_asset_id=report['report_id'], content_hash=row['document_version'],
        published_at=report['published_at'], archive_path=row['pdf'])
    return OfficialAnnualReportPageSource(SimpleNamespace(checkpoint_root=Path(row['checkpoint'])))._source_result(
        asset, item or {**report, 'document_type': 'annual_report'}, pages)


def storage_for(row, directory, research, access):
    from research.storage import ResearchStorageManager
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    asset = access.get_effective_asset(row['instrument_id'], fiscal_year=2025, knowledge_cutoff='2026-11-29')
    assert asset and all(asset.get(k) == row[k] for k in ('instrument_id', 'report_period', 'source_announcement_id', 'published_at', 'content_hash'))
    config = deepcopy(research)
    directory.mkdir(parents=True, exist_ok=True)
    for name in ('db_path', 'financials_db_path', 'valuation_db_path', 'interests_db_path'):
        setattr(config.storage, name, str(directory / 'research.db'))
    config.storage.attach_quotes_db = False
    storage = ResearchStorageManager(config)
    storage.initialize()
    register_business_profile_shared_annual_report_asset(storage=storage, asset=asset)
    return storage


def prepare(private):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper_review import CURRENT_DRAFT_REVIEW_POLICY
    environment()
    assert private.parent == ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gc-b-') and private.is_dir()
    assert not (HERE/'b-started.json').exists(), 'do not reopen a consumed group'
    assert not (HERE/'a-execution-freeze.json').exists(), 'do not overwrite a frozen plan'
    research, config, access = configuration()
    main_reader = CompanyProfileReadService(MAIN)
    records = main_reader._validated_snapshot()[0]
    current = main_reader._latest_by_instrument(records=records)
    rows = []
    for raw in read(GA / 'b-plan.json')['sources']:
        stock = raw['instrument_id']
        if stock not in STOCKS:
            continue
        row = {k: raw[k] for k in ('instrument_id','document_version','pdf','cache_path','cache_sha256',
            'report_period','source','source_announcement_id','published_at','content_hash')}
        row.update(action='review_batch' if stock == STOCKS[0] else 'enrich',
            output=str(HERE / 'b-raw' / stock), checkpoint=str(HERE / 'b-execution' / stock))
        if row['action'] == 'review_batch':
            path = GA / 'raw20/company_profile_common_core.v1/bp-work-dd630fcef5b6ae9159e4e5c4.json'
            seed = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())
            assert seed.report.instrument_id == stock and seed.workpaper.quality_review is None and seed.workpaper.use_review is None
            copies = [(seed, path)]
        else:
            seed = current[stock]
            copies = [(r, MAIN / r.storage_namespace / (r.work_id + '.json')) for r in records if r.report == seed.report]
        row['report'] = seed.report.model_dump(mode='json')
        writer = CompanyProfileResearchWriter(row['output'])
        row['seed_files'] = []
        for record, path in copies:
            copied = writer.persist(record)
            assert copied.read_bytes() == path.read_bytes(), 'seed byte drift'
            row['seed_files'].append(dict(original_path=str(path), path=str(copied), sha256=digest(path)))
        reader = CompanyProfileReadService(row['output'])
        if row['action'] == 'review_batch':
            row['review_plans'] = [reader.plan_review_recovery(stock, request_id='6gc-' + stock,
                reading_work_id=seed.work_id, source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)]
            rebound, resume, receipts = reader._prepare_review_recovery(seed, source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)
            assert resume is None and rebound.quality_review is None and rebound.use_review is None
            assert {r['purpose'] for r in receipts} == {'select_profile_sections','extract_profile_workpaper'}
            row['rejection_notes'] = len(rebound.standardization_notes)
        else:
            row['enrichment_plan'] = reader.plan_enrichment(stock, request_id='6gc-' + stock,
                base_work_id=seed.work_id, targets=TARGETS[stock])['enrichment_plan']
        row['base_work_id'] = seed.work_id
        loaded = source(row)
        from research.company_profile.models import ReportIdentity
        assert ReportIdentity.model_validate(loaded['report']) == ReportIdentity.model_validate(row['report'])
        rows.append(row)
    assert set(r['instrument_id'] for r in rows) == set(STOCKS)
    dependencies = [ROOT / ('research/company_profile/' + p) for p in
        ('operations.py','reads.py','runtime.py','workpaper.py','workpaper_llm.py','workpaper_review.py','stage5_provider.py','task_entry.py','workpaper_enrichment.py')]
    dependencies += [ROOT/'config/13_llm.json',ROOT/'config/10_research.json',ROOT/'.env',Path(__file__),BASELINE]
    runtime = {str(p): digest(p) for p in dependencies}
    save(PLAN, dict(task='6.GC', state='prepared_waiting_A_freeze', cases=rows, private_root=str(private),
        identity=identity(), runtime_sha256=runtime, runtime_bundle_sha256=jd(runtime),
        profiles_sha256=jd({k:asdict(v) for k,v in config.profiles.items()}), protection=protected(),
        limits=dict(company_seconds=6000,company_tokens=1000000,company_physical=10,recoveries=3,per_logical=1,
            group_seconds=12600,group_tokens=3000000,group_physical=30,concurrency=3),
        sources_and_seeds_only=True, model_sends=0))
    print(json.dumps(dict(plan=str(PLAN),sha256=digest(PLAN),runtime_sha256=jd(runtime),cases=[(r['instrument_id'],r['action']) for r in rows])))


async def invoke(row, *, storage, access, provider, budget):
    """The sole business call; no copied selection/extraction/review loop."""
    from research.company_profile.operations import execute_published_task
    return await execute_published_task(action=row['action'], storage=storage, output_root=row['output'],
        checkpoint_root=row['checkpoint'], page_source=lambda item: source(row,item), shared_asset_access=access,
        provider=provider, processing_identity=identity(), execution_budget=budget, token_budget=1000000,
        instrument_ids=(row['instrument_id'],), knowledge_cutoff='2026-11-29', max_items=1,
        max_elapsed_seconds=budget.remaining_time(), reason='6.GC bounded source-core gap observation',
        review_plans=row.get('review_plans'), enrichment_plan=row.get('enrichment_plan'))


def changes(before, after):
    old = {f['fact_id']: f for f in before['facts'] if f.get('fact')}
    new = {f['fact_id']: f for f in after['facts'] if f.get('fact')}
    return [dict(fact_id=fid,before=old.get(fid),after=new.get(fid)) for fid in sorted(old.keys()|new.keys()) if old.get(fid)!=new.get(fid)]


def run(freeze_path):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.task_entry import _PlanProvider, _TaskReceiptTransport
    from utils.llm import LlmClient
    from utils.llm.budget import LlmRunBudget, LogicalRecoveryPolicy, DEVELOPMENT_UNPRICED_BILLING
    environment()
    plan, freeze = read(PLAN), read(freeze_path)
    assert freeze.get('authorized') is True and freeze['b_plan_sha256'] == digest(PLAN)
    assert freeze['card_sha256'] == digest(CARD)
    assert freeze['source_acceptance_sha256'] == digest(HERE/'a-source-acceptance.json')
    assert all(digest(p)==h for p,h in plan['runtime_sha256'].items())
    assert (HERE/'b-readiness.json').is_file() and read(HERE/'b-readiness.json')['ready'] is True
    assert not (HERE/'b-started.json').exists(), 'one group only; no reopened budgets'
    protected()
    research, config, access = configuration()
    assert jd({k:asdict(v) for k,v in config.profiles.items()}) == plan['profiles_sha256']
    # Same-environment read-only preflight immediately before the sole authorized run.
    for profile in config.profiles.values():
        assert os.environ.get(profile.api_key_env)
        host=urlsplit(profile.base_url).hostname
        socket.getaddrinfo(host,443,type=socket.SOCK_STREAM)
        with socket.create_connection((host,443),timeout=30) as raw:
            with ssl.create_default_context().wrap_socket(raw,server_hostname=host):
                pass
    save(HERE/'b-started.json',dict(plan_sha256=digest(PLAN),freeze_sha256=digest(freeze_path),started_at=time.time()))
    deadline=time.monotonic()+12600
    stopped=threading.Event()
    def company(row):
        stock=row['instrument_id']; checkpoint=Path(row['checkpoint']); client=None
        checkpoint.mkdir(parents=True,exist_ok=True)
        before=CompanyProfileReadService(row['output']).research_profile(stock)
        budget=LlmRunBudget(deadline=min(deadline,time.monotonic()+6000),prices={},max_tokens=1000000,max_requests=10,
            max_cost_cny=Decimal('10'),ledger_path=checkpoint/'budget.json',billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            recovery_policy=LogicalRecoveryPolicy(3,1),run_authorization='company_profile_workpaper_development.2026-11-11')
        async def execute():
            nonlocal client
            if stopped.is_set():
                raise RuntimeError('group_stopped_before_company_start')
            storage=storage_for(row,Path(plan['private_root'])/'run'/stock,research,access)
            client=LlmClient(config,physical_budget=budget)
            delegate=client.transport
            class Guarded:
                async def send(self,url,headers,payload,timeout_seconds):
                    if stopped.is_set() or time.monotonic()>=deadline:
                        raise RuntimeError('group_stopped_before_send')
                    assert digest(__file__)==plan['runtime_sha256'][str(Path(__file__))]
                    response=await delegate.send(url,headers,payload,timeout_seconds)
                    if response.status_code in (401,403): stopped.set()
                    return response
                async def close(self): await delegate.close()
            client.transport=_TaskReceiptTransport(Guarded(),checkpoint/'wires')
            provider=_PlanProvider(client=client,profile=EXTRACT,max_output_tokens=12000,timeout_seconds=2450,
                execution_authorization={'status':'authorized','approval_reference':freeze['approval_reference']})
            provider.document_versions={stock:row['document_version']}
            try:
                return await invoke(row,storage=storage,access=access,provider=provider,budget=budget)
            finally:
                await client.close()
        try:
            result=asyncio.run(execute())
            after=CompanyProfileReadService(row['output']).research_profile(stock)
            save(checkpoint/'profile.json',after)
            save(checkpoint/'changes.json',dict(instrument_id=stock,changes=changes(before,after)))
            return dict(instrument_id=stock,result=result,budget=budget.snapshot(),profile=str(checkpoint/'profile.json'),changes=str(checkpoint/'changes.json'))
        except Exception as exc:
            return dict(instrument_id=stock,state='failed',error_type=type(exc).__name__,error=str(exc)[:600],budget=budget.snapshot())
        finally:
            save(checkpoint/'budget.json',budget.snapshot())
    with ThreadPoolExecutor(max_workers=3) as pool:
        results=list(pool.map(company,plan['cases']))
    save(HERE/'b-result.json',dict(task='6.GC',cases=results,protection=protected(),cost='unknown',state='finished_pending_A_source_audit'))


def publish(approval_path):
    """Only exact A-approved complete runtime records; never create semantic decisions."""
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_review import ReviewRecoveryLink, workpaper_hash
    approval=read(approval_path)
    assert approval.get('authorized') is True and approval.get('source_review_complete') is True
    reader=CompanyProfileReadService(MAIN)
    rows=[]
    for target in approval['targets']:
        path=Path(target['record_path']); assert digest(path)==target['sha256']
        record=CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())
        stock=record.report.instrument_id; assert stock in STOCKS and record.workpaper.use_review is not None
        before=reader.research_profile(stock)
        assert before['latest_reading_work_id']==target['previous_reading_work_id']
        if stock==STOCKS[0]:
            link=ReviewRecoveryLink.model_validate(record.execution.input_identity.processing_identity['workpaper_review_recovery'])
            release=record.execution.input_identity.processing_identity['independent_research_release']
            assert release['previous_root_work_id']==before['base_work_id']
            assert release['previous_reading_work_id']==before['latest_reading_work_id']
            assert link.report==record.report
        else:
            assert record.execution.input_identity.processing_identity.get('workpaper_enrichment')
            assert 'independent_research_release' not in record.execution.input_identity.processing_identity
        # Require preservation of old visible content unless A explicitly approves that exact change.
        existing={f['fact_id']:f['fact'] for f in before['facts'] if f.get('fact')}
        from research.company_profile.workpaper import workpaper_elements
        authored={f.fact_id:f.model_dump(mode='json') for e in workpaper_elements(record.workpaper).values() for f in e.facts}
        if stock==STOCKS[0]:
            assert all(authored.get(fid)==fact or fid in target.get('approved_changed_fact_ids',[]) for fid,fact in existing.items()), 'approved safe full successor must preserve current correct content'
        writer=CompanyProfileResearchWriter(MAIN)
        assert not (writer.output_root/(record.work_id+'.json')).exists(), 'never overwrite published history'
        output=writer.persist(record)
        after=CompanyProfileReadService(MAIN).research_profile(stock)
        assert after['latest_reading_work_id']==record.work_id
        exported=CompanyProfileReadService(MAIN).export((stock,),export_directory=Path(approval['export_root'])/stock)
        fresh=CompanyProfileReadService(MAIN).query((stock,))['profiles'][0]
        assert exported['profiles'][0]==fresh
        rows.append(dict(instrument_id=stock,path=str(output),sha256=digest(output),profile_sha256=jd(after)))
    save(HERE/'b-publication.json',dict(targets=rows,approval_sha256=digest(approval_path),model_calls=0))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=('prepare','run','publish'))
    parser.add_argument('--private-root',type=Path)
    parser.add_argument('--freeze',type=Path)
    args=parser.parse_args()
    if args.mode=='prepare':
        if args.private_root is None: parser.error('prepare requires --private-root')
        prepare(args.private_root)
    elif args.mode=='run':
        if args.freeze is None: parser.error('run requires A --freeze')
        run(args.freeze)
    else:
        if args.freeze is None: parser.error('publish requires A source-reviewed target list --freeze')
        publish(args.freeze)
