"""6.GC sidecar: read-only saved-plan checks and zero-network adapter proof.

Does not call prepare/run, copy business results, or edit the operator/plan.
The invoke spy proves adapter parameters, not a new TaskService semantic run.
The same-snapshot GB original-chain proof is explicitly reused for that layer.
"""
from __future__ import annotations

import asyncio
import ast
from dataclasses import asdict
from decimal import Decimal
import hashlib
import importlib.util
import inspect
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
OPERATOR = HERE / 'b-operator.py'
PLAN = HERE / 'b-plan.json'
RESULT = HERE / 'b-readiness.json'


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def denied(*args, **kwargs):
    raise AssertionError('6.GC sidecar forbids network')


def main():
    from pydantic import BaseModel, ConfigDict
    from research.company_profile import operations
    from research.company_profile.models import ReportIdentity
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.task_entry import _PlanProvider
    from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan
    from research.company_profile.workpaper_review import CURRENT_DRAFT_REVIEW_POLICY
    from utils.llm import LlmClient
    from utils.llm.budget import LlmRunBudget, LogicalRecoveryPolicy, DEVELOPMENT_UNPRICED_BILLING
    from utils.llm.testing import ScriptedTransport
    from tests.unit.test_utils.test_llm_gateway import _response

    plan_hash, operator_hash = sha(PLAN), sha(OPERATOR)
    spec = importlib.util.spec_from_file_location('six_gc_readiness_operator', OPERATOR)
    op = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(op)
    op.environment()
    plan = read(PLAN)
    assert all(sha(p) == h for p, h in plan['runtime_sha256'].items())
    assert plan['runtime_sha256'][str(OPERATOR)] == operator_hash
    assert op.jd(plan['runtime_sha256']) == plan['runtime_bundle_sha256']
    assert '_PlanProvider(' in inspect.getsource(op.run)
    run_tree = ast.parse(inspect.getsource(op.run))
    constructor = next(n for n in ast.walk(run_tree) if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Name) and n.func.id == 'LlmRunBudget')
    cost = next(k.value for k in constructor.keywords if k.arg == 'max_cost_cny')
    actual_cost = eval(compile(ast.Expression(cost), str(OPERATOR), 'eval'), vars(op))
    assert isinstance(actual_cost, Decimal), 'run max_cost_cny must be Decimal, not str'
    _, config, _ = op.configuration()
    assert op.jd({k: asdict(v) for k, v in config.profiles.items()}) == plan['profiles_sha256']
    assert plan['limits'] == dict(company_seconds=6000, company_tokens=1000000,
        company_physical=10, recoveries=3, per_logical=1, group_seconds=12600,
        group_tokens=3000000, group_physical=30, concurrency=3)
    assert config.profiles[op.EXTRACT].attempt_timeout_seconds == 600
    assert config.profiles[op.REVIEW].attempt_timeout_seconds == 1200
    assert config.profiles[op.REVIEW].reasoning_effort == 'high'
    assert all(p.timeout_seconds == 2450 for p in config.profiles.values())
    cases = []
    with TemporaryDirectory(prefix='company-profile-6gc-b-sidecar-') as directory:
        for row in plan['cases']:
            stock = row['instrument_id']
            assert json.loads(json.dumps(row, ensure_ascii=False)) == row
            for seed in row['seed_files']:
                assert sha(seed['original_path']) == sha(seed['path']) == seed['sha256']
            reader = CompanyProfileReadService(row['output'])
            if row['action'] == 'review_batch':
                assert stock == '600377.SH'
                assert row['base_work_id'] == 'bp-work-dd630fcef5b6ae9159e4e5c4'
                saved = row['review_plans'][0]
                assert reader.plan_review_recovery(stock, request_id=saved['request_id'],
                    reading_work_id=row['base_work_id'],
                    source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY) == saved
                record = CompanyProfileRuntimeRecordV3.model_validate_json(
                    Path(row['seed_files'][0]['path']).read_text())
                seed, resume, receipts = reader._prepare_review_recovery(record,
                    source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)
                assert resume is None and seed.quality_review is None and seed.use_review is None
                assert {r['purpose'] for r in receipts} == {'select_profile_sections', 'extract_profile_workpaper'}
                assert seed.standardization_notes
            else:
                assert row['action'] == 'enrich' and stock in {'601818.SH', '300059.SZ'}
                saved = row['enrichment_plan']
                assert WorkpaperEnrichmentPlan.model_validate_json(json.dumps(saved)).model_dump(mode='json') == saved
                assert reader.plan_enrichment(stock, request_id=saved['request_id'],
                    base_work_id=saved['base_work_id'], targets=saved['targets'])['enrichment_plan'] == saved

            budget = LlmRunBudget(deadline=time.monotonic()+6000, prices={}, max_tokens=1000000,
                max_requests=10, max_cost_cny=Decimal('10'), ledger_path=Path(directory)/(stock+'.json'),
                billing_mode=DEVELOPMENT_UNPRICED_BILLING,
                recovery_policy=LogicalRecoveryPolicy(3, 1),
                run_authorization='company_profile_workpaper_development.2026-11-11')
            deadline = budget.deadline
            storage, access, provider = object(), object(), object()
            seen = []
            async def capture(**kw):
                assert kw['action'] == row['action'] and kw['execution_budget'] is budget
                assert kw['storage'] is storage and kw['shared_asset_access'] is access
                assert kw['provider'] is provider and kw['instrument_ids'] == (stock,)
                assert kw['review_plans'] == row.get('review_plans')
                assert kw['enrichment_plan'] == row.get('enrichment_plan')
                assert kw['processing_identity'] == plan['identity'] == op.identity()
                assert kw['output_root'] == row['output'] and kw['checkpoint_root'] == row['checkpoint']
                assert kw['token_budget'] == 1000000 and kw['max_items'] == 1
                assert 5990 < kw['max_elapsed_seconds'] <= 6000
                assert kw['knowledge_cutoff'] == '2026-11-29' and callable(kw['page_source'])
                seen.append(True)
                return {'sidecar_adapter_only': True}
            with patch.object(operations, 'execute_published_task', capture):
                result = asyncio.run(op.invoke(row, storage=storage, access=access,
                    provider=provider, budget=budget))
            assert seen == [True] and result == {'sidecar_adapter_only': True}
            assert budget.deadline == deadline and budget.snapshot()['physical_requests'] == 0
            cases.append(dict(instrument_id=stock, action=row['action'], saved_plan_reloaded=True,
                invoke_parameters_passed=True, exact_budget_and_deadline_preserved=True))

        # Actual _PlanProvider -> gateway -> scripted transport, no business payload.
        class Reply(BaseModel):
            model_config = ConfigDict(extra='forbid')
            checked: bool
        budget = LlmRunBudget(deadline=time.monotonic()+6000, prices={}, max_tokens=1000000,
            max_requests=10, max_cost_cny=Decimal('10'), billing_mode=DEVELOPMENT_UNPRICED_BILLING,
            recovery_policy=LogicalRecoveryPolicy(3, 1),
            run_authorization='company_profile_workpaper_development.2026-11-11')
        transport = ScriptedTransport([_response({'checked': True}, usage={'total_tokens': 10})]*2)
        client = LlmClient(config, transport=transport, physical_budget=budget,
            environment={p.api_key_env: 'offline-sidecar-only' for p in config.profiles.values()})
        provider = _PlanProvider(client=client, profile=op.EXTRACT, max_output_tokens=12000,
            timeout_seconds=2450, execution_authorization={
                'status': 'authorized', 'approval_reference': 'CONTROLLED SIDECAR ONLY'})
        report = ReportIdentity.model_validate(plan['cases'][0]['report'])
        provider.document_versions = {report.instrument_id: report.document_version}
        args = dict(request_id='gc-sidecar-control', purpose='select_profile_sections', report=report,
            payload={'sidecar_only': True}, instructions='Controlled adapter proof, return checked=true.',
            response_model=Reply, max_output_tokens=100, timeout_seconds=2450)
        try:
            try:
                provider.workpaper_request(**{**args, 'report': report.model_copy(update={'document_version': 'wrong-version'})})
            except ValueError as exc:
                assert 'stock/report version' in str(exc)
            else:
                raise AssertionError('wrong report version was accepted')
            assert not transport.calls and budget.snapshot()['physical_requests'] == 0
            assert provider.workpaper_request(**args) == {'checked': True}
            assert provider.workpaper_request(**{**args, 'request_id': 'gc-sidecar-review',
                'purpose': 'review_profile_workpaper', 'profile_override': op.REVIEW}) == {'checked': True}
            assert provider.execution_authorization['document_version'] == report.document_version
            assert client.physical_budget is budget and budget.snapshot()['physical_requests'] == 2
            assert [c['payload']['model'] for c in transport.calls] == ['deepseek-flash', 'grok-4.7']
            for call, maximum in zip(transport.calls, (600, 1200)):
                assert 0 < call['timeout_seconds'] <= maximum
            assert transport.calls[-1]['payload']['reasoning_effort'] == 'high'
            wire = [dict(model=c['payload']['model'], physical_timeout_seconds=c['timeout_seconds']) for c in transport.calls]
        finally:
            asyncio.run(client.close())

    assert sha(OPERATOR) == operator_hash and sha(PLAN) == plan_hash
    gb = HERE.parent / 'workpaper-qualitative-core-policy-20261129'
    reused = {str(gb/name): sha(gb/name) for name in ('b-self-check.json', 'a-review-result.json')}
    assert all(sha(ROOT/path) == value for path, value in
        read(gb/'a-review-result.json')['source_test_hashes_verified'].items())
    proof = dict(task='6.GC', ready=True, state='offline_adapter_ready_pending_A_run',
        b_plan_sha256=plan_hash, operator_sha256=operator_hash,
        runtime_bundle_sha256=plan['runtime_bundle_sha256'], sidecar_sha256=sha(__file__),
        cases=cases, provider_version_boundary='wrong version rejected before transport; exact version bound',
        controlled_gateway_sends=2, real_model_calls=0, network_calls=0, wire=wire,
        reused_GB_original_chain_receipts=reused, GB31_rerun=False,
        limitations=['invoke parameter spy is not a new TaskService business run',
            'GB original-chain proof reused; no new semantic-effect measurement',
            'A freezes exact plan/runtime and alone executes real run'],
        main_operator_modified=False, prepare_executed=False, temporary_sidecar_root_removed=True)
    # This sole sidecar output is not part of the operator's frozen runtime bundle.
    RESULT.write_text(json.dumps(proof, ensure_ascii=False, indent=2)+'\n')
    print(json.dumps({'ready': True, 'receipt': str(RESULT), 'b_plan_sha256': plan_hash}))


if __name__ == '__main__':
    try:
        with patch('socket.getaddrinfo', denied), patch('socket.create_connection', denied), patch('socket.socket.connect', denied):
            main()
    except Exception as exc:
        RESULT.write_text(json.dumps(dict(task='6.GC', ready=False,
            state='offline_sidecar_failed', error_type=type(exc).__name__, error=str(exc),
            b_plan_sha256=sha(PLAN), operator_sha256=sha(OPERATOR), real_model_calls=0),
            ensure_ascii=False, indent=2)+'\n')
        raise
