"""6.GD one explicit original-owner enrich; no copied semantic business loop."""
import argparse
import asyncio
from dataclasses import asdict
from decimal import Decimal
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import ssl
import sys
import time
from urllib.parse import urlsplit

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
GC = PARENT / 'workpaper-core-gap-effect-20261129'
BASELINE = ROOT / 'data/QuoteBak/company-profile-6gd-a-pzQCUYkU/baseline.json'
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
STOCK = '600377.SH'
EXTRACT, REVIEW = 'semantic_extraction__deepseek', 'semantic_extraction__scorpio_grok'
POLICY = 'source_business_roles.v3.independent-narratives'


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def jd(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def save(name, value):
    from research.company_profile.task_entry import _save_result
    _save_result(HERE / name, value)


def helper():
    spec = importlib.util.spec_from_file_location('six_gd_gc_parameter_helpers', GC / 'b-operator.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def identity():
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, GROUPED_DECIMAL_METRIC_FORMAT_POLICY
    result = workpaper_processing_identity(real=True, review=True, review_profile=REVIEW,
        subject_scope_limits=True, business_role_review_policy=POLICY)
    result.update(logical_request_timeout_seconds=2450, review_max_output_tokens=16384,
        repair_profile=EXTRACT, **{METRIC_FORMAT_FLAG: GROUPED_DECIMAL_METRIC_FORMAT_POLICY})
    return result


def prepare(private):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    assert not (HERE / 'a-started.json').exists() and not (HERE / 'a-freeze.json').exists()
    assert private.parent == ROOT / 'data/QuoteBak' and private.is_dir()
    helpers = helper()
    helpers.environment()
    _, config, access = helpers.configuration()
    row = next(row for row in read(GC / 'b-plan.json')['cases'] if row['instrument_id'] == STOCK)
    row.update(action='enrich', output=str(HERE / 'raw'), checkpoint=str(HERE / 'execution'), private_root=str(private))
    for key in ('review_plans', 'seed_files', 'rejection_notes'):
        row.pop(key, None)
    # Only this exact report's two existing canonical records, not a79-company copy.
    files = ('bp-work-dd630fcef5b6ae9159e4e5c4', 'bp-work-f56c0fdb0615f84bb3274465')
    writer = CompanyProfileResearchWriter(row['output'])
    row['seeds'] = []
    for work_id in files:
        original = MAIN / writer.namespace / (work_id + '.json')
        record = CompanyProfileRuntimeRecordV3.model_validate_json(original.read_text())
        assert record.report.instrument_id == STOCK and record.report.document_version == row['document_version']
        copied = writer.persist(record)
        assert sha(copied) == sha(original)
        row['seeds'].append({'work_id': work_id, 'original': str(original), 'copied': str(copied), 'sha256': sha(original)})
    row['base_work_id'] = files[-1]
    reader = CompanyProfileReadService(row['output'])
    target = {'element': 'revenue_model', 'question': '请依据本报告目录定向说明主要业务的收入来源与经营角色，分清不同经营服务和报告列示的收入类别；先独立解释业务，金额仅作另条可选补充，不按行业常识补写。'}
    row['enrichment_plan'] = reader.plan_enrichment(STOCK, request_id='6gd-independent-core',
        base_work_id=files[-1], targets=[target])['enrichment_plan']
    from research.company_profile.models import ReportIdentity
    asset = access.get_effective_asset(STOCK, fiscal_year=2025, knowledge_cutoff='2026-11-29')
    assert asset and all(asset.get(key) == row[key] for key in (
        'instrument_id', 'report_period', 'source_announcement_id', 'published_at', 'content_hash'))
    assert ReportIdentity.model_validate(helpers.source(row)['report']) == ReportIdentity.model_validate(row['report'])
    before = reader.research_profile(STOCK)
    save('a-before-profile.json', before)
    paths = [*sorted((ROOT / 'research/company_profile').glob('*.py')), *sorted((ROOT / 'utils/llm').glob('*.py')),
        Path(__file__), GC / 'b-operator.py', PARENT / 'company-profile-independent-core-card.md',
        ROOT / 'config/13_llm.json', ROOT / 'config/10_research.json', ROOT / '.env', BASELINE]
    runtime = {str(path): sha(path) for path in paths}
    profiles = {name: asdict(profile) for name, profile in config.profiles.items()}
    save('a-plan.json', {'task': '6.GD', 'state': 'ready_for_freeze', 'row': row, 'identity': identity(),
        'runtime': runtime, 'runtime_sha256': jd(runtime), 'profiles_sha256': jd(profiles),
        'models': [{'profile': name, 'model': p.model, 'physical_seconds': p.attempt_timeout_seconds,
            'logical_seconds': p.timeout_seconds, 'reasoning_effort': p.reasoning_effort} for name, p in config.profiles.items()],
        'limits': {'seconds': 6000, 'tokens': 1000000, 'physical_requests': 10, 'recoveries': 3, 'per_logical_recovery': 1},
        'before_profile_sha256': jd(before), 'model_calls': 0})
    print(json.dumps({'state': 'prepared', 'plan_sha256': sha(HERE / 'a-plan.json')}))


async def run():
    from research.company_profile.operations import execute_published_task
    from research.company_profile.task_entry import _PlanProvider, _TaskReceiptTransport
    from research.company_profile.reads import CompanyProfileReadService
    from utils.llm import LlmClient
    from utils.llm.budget import LlmRunBudget, LogicalRecoveryPolicy, DEVELOPMENT_UNPRICED_BILLING
    plan, freeze = read(HERE / 'a-plan.json'), read(HERE / 'a-freeze.json')
    assert freeze['authorized'] and freeze['plan_sha256'] == sha(HERE / 'a-plan.json')
    assert all(sha(path) == value for path, value in plan['runtime'].items())
    assert not (HERE / 'a-started.json').exists(), 'no additional real window'
    helpers = helper()
    research, config, access = helpers.configuration()
    assert jd({name: asdict(p) for name, p in config.profiles.items()}) == plan['profiles_sha256']
    checks = []
    for name, profile in config.profiles.items():
        assert os.environ.get(profile.api_key_env)
        host = urlsplit(profile.base_url).hostname
        answers = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        with socket.create_connection((host, 443), timeout=20) as connection:
            with ssl.create_default_context().wrap_socket(connection, server_hostname=host) as tls:
                checks.append({'host': host, 'dns': len(answers), 'tls': tls.version()})
    save('a-network-preflight.json', {'checks': checks, 'model_calls': 0, 'environment': 'approved network execution'})
    started = time.monotonic()
    save('a-started.json', {'task': '6.GD', 'started_at': time.time(), 'plan_sha256': sha(HERE / 'a-plan.json')})
    budget = LlmRunBudget(deadline=started + 6000, prices={}, max_tokens=1000000, max_requests=10,
        max_cost_cny=Decimal('10'), billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        recovery_policy=LogicalRecoveryPolicy(3, 1), ledger_path=HERE / 'budget.json',
        run_authorization='company_profile_workpaper_development.2026-11-11')
    row = plan['row']
    storage = helpers.storage_for(row, Path(row['private_root']) / 'db', research, access)
    client = LlmClient(config, physical_budget=budget)
    client.transport = _TaskReceiptTransport(client.transport, HERE / 'wires')
    provider = _PlanProvider(client=client, profile=EXTRACT, max_output_tokens=12000, timeout_seconds=2450,
        execution_authorization={'status': 'authorized', 'approval_reference': freeze['approval_reference']})
    provider.document_versions = {STOCK: row['document_version']}
    try:
        result = await execute_published_task(action='enrich', storage=storage, output_root=row['output'],
            checkpoint_root=row['checkpoint'], page_source=lambda item: helpers.source(row, item),
            shared_asset_access=access, provider=provider, processing_identity=plan['identity'], execution_budget=budget,
            token_budget=1000000, instrument_ids=(STOCK,), knowledge_cutoff='2026-11-29', max_items=1,
            max_elapsed_seconds=budget.remaining_time(), reason='6.GD independent authored core',
            enrichment_plan=row['enrichment_plan'])
        profile = CompanyProfileReadService(row['output']).research_profile(STOCK)
        save('a-profile.json', profile)
        save('a-result.json', {'task': '6.GD', 'result': result, 'budget': budget.snapshot(),
            'elapsed_seconds': round(time.monotonic() - started, 3), 'profile_sha256': jd(profile),
            'state': 'finished_pending_independent_source_audit'})
    except Exception as exc:
        save('a-result.json', {'task': '6.GD', 'state': 'failed', 'error_type': type(exc).__name__,
            'error': str(exc), 'budget': budget.snapshot(), 'elapsed_seconds': round(time.monotonic() - started, 3)})
        raise
    finally:
        await client.close()


def publish():
    """Append the exact independently checked enrichment, never replace old data."""
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan
    from research.company_profile.workpaper_review import workpaper_hash
    approval = read(HERE / 'a-publication-approval.json')
    assert approval['authorized'] and approval['source_review_complete']
    assert approval['source_audit_sha256'] == sha(HERE / 'a-source-audit.json')
    plan = read(HERE / 'a-plan.json')
    baseline = read(BASELINE)['research']
    assert all(sha(ROOT / path) == value for path, value in baseline.items())
    original_paths = {str(path.relative_to(ROOT)) for path in MAIN.rglob('*') if path.is_file()}
    assert original_paths == set(baseline), 'concurrent research writes require a fresh publication decision'
    record_path = Path(approval['record_path'])
    assert sha(record_path) == approval['record_sha256']
    record = CompanyProfileRuntimeRecordV3.model_validate_json(record_path.read_text())
    link = WorkpaperEnrichmentPlan.model_validate(record.execution.input_identity.processing_identity['workpaper_enrichment'])
    parent = next(seed for seed in plan['row']['seeds'] if seed['work_id'] == link.base_work_id)
    original = CompanyProfileRuntimeRecordV3.model_validate_json(Path(parent['original']).read_text())
    assert link.report == original.report == record.report and link.base_workpaper_sha256 == workpaper_hash(original.workpaper)
    local = CompanyProfileReadService(plan['row']['output'])
    expected = local.research_profile(STOCK)
    old = read(HERE / 'a-before-profile.json')
    before = {(f['reading_work_id'], f['element'], f['fact_id']): f for f in old['facts']}
    after = {(f['reading_work_id'], f['element'], f['fact_id']): f for f in expected['facts']}
    assert all(after.get(key) == value for key, value in before.items()), 'old facts or restrictions changed'
    writer = CompanyProfileResearchWriter(MAIN)
    assert not (writer.output_root / record_path.name).exists()
    published = writer.persist(record)
    assert sha(published) == approval['record_sha256']
    from tempfile import TemporaryDirectory
    with TemporaryDirectory(prefix='company-profile-6gd-export-') as temporary:
        exported = local.export((STOCK,), export_directory=Path(temporary) / 'export')
        assert read(Path(exported['export_directory']) / 'annual_profiles.json')['profiles'] == [expected]
        assert exported['profiles'] == local.query((STOCK,))['profiles']
    assert CompanyProfileReadService(plan['row']['output']).research_profile(STOCK) == expected
    assert all(sha(ROOT / path) == value for path, value in baseline.items())
    save('a-publication.json', {'task': '6.GD', 'state': 'published', 'path': str(published),
        'record_sha256': sha(published), 'profile_sha256': jd(expected), 'old_research_files_unchanged': len(baseline),
        'old_facts_and_restrictions_unchanged': True, 'local_query_export_fresh_equal': True,
        'model_calls': 0, 'deployed_HTTP': 'pending separate approved-network check'})
    print(json.dumps({'state': 'published', 'profile_sha256': jd(expected)}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'run', 'publish'))
    parser.add_argument('--private-root', type=Path)
    args = parser.parse_args()
    if args.action == 'prepare':
        prepare(args.private_root)
    elif args.action == 'run':
        asyncio.run(run())
    else:
        publish()
