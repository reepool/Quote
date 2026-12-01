"""6.GL relocated original dispatcher/company/phases with a v2 route adapter.

Run this file ONLY from the private snapshot with Python -I. No shared code or
configuration is imported; original TaskService owns all business phases.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent
TASK = ROOT.parent
assert ROOT.name == 'snapshot' and TASK.parent == Path('/home/python/Quote/data/QuoteBak')
sys.path.insert(0, str(ROOT))
os.chdir(ROOT)
EVIDENCE = Path('/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201')
LIMITS = dict(company_seconds=6000, company_tokens=1000000, company_physical=10,
    company_recoveries=3, per_logical_recovery=1, company_priced_cny='10',
    group_seconds=12600, group_tokens=6000000, group_physical=60, group_priced_cny='60', concurrency=4)


def read(p):
    return json.loads(Path(p).read_text())


def sha(p):
    with Path(p).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(p, value):
    p = Path(p)
    assert p.resolve().is_relative_to(TASK)
    p.parent.mkdir(parents=True, exist_ok=True)
    from research.company_profile.task_entry import _save_result
    _save_result(p, value)


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), ROOT / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@contextmanager
def offline():
    def denied(*args, **kwargs):
        raise RuntimeError('6.GL offline operation forbids networking')
    with patch.object(socket, 'getaddrinfo', denied), patch.object(socket.socket, 'connect', denied), patch.object(socket.socket, 'connect_ex', denied):
        yield


def configuration():
    from dotenv import dotenv_values
    from utils.config_manager import UnifiedConfigManager
    # Credentials always come from this snapshot, regardless of the launch shell.
    for key, value in dotenv_values(ROOT / '.env').items():
        os.environ[key] = value
    manager = UnifiedConfigManager(str(ROOT / 'config'))
    config = manager.get_llm_config()
    class FrozenAssets:
        def get_effective_asset(self, instrument_id, **kwargs):
            assert kwargs.get('fiscal_year', 2025) == 2025
            assert kwargs.get('knowledge_cutoff', '2026-11-25') == '2026-11-25'
            return read(TASK / 'b-assets.json').get(instrument_id)

        def exact_observation_handle(self, request, *, authorized):
            assert authorized
            asset = read(TASK / 'b-assets.json')[request.instrument_id]
            assert request.expected_content_hash == asset['content_hash']
            assert all(getattr(request, k) == asset[k] for k in
                ('source', 'source_announcement_id', 'attachment_id', 'observation_version'))
            p = Path(asset['archive_path'])
            assert sha(p) == asset['content_hash']
            return dict(path=p, content_length=p.stat().st_size, file_handle=p.open('rb'), content_hash=asset['content_hash'])
    return manager.get_research_config(), config, FrozenAssets()


def typed_plan(row):
    from research.company_profile.task_entry import CompanyProfileTaskPlan, logical_route_snapshot
    _, config, _ = configuration()
    return CompanyProfileTaskPlan.model_validate_json(json.dumps(dict(schema_version='company_profile_task_plan.v2',
        run_id='6gl-' + row['instrument_id'].replace('.', '-'), authorization_status='planned', action='first_read',
        instrument_ids=[row['instrument_id']], document_versions={row['instrument_id']: row['document_version']},
        knowledge_cutoff='2026-11-25', output_root=str(TASK / 'b-output'), checkpoint_root=str(TASK / 'b-execution' / row['instrument_id']),
        extract=logical_route_snapshot(config, 'semantic_extraction'), review=logical_route_snapshot(config, 'workpaper_review'),
        subject_scope_limits=True, budget=dict(seconds=6000, tokens=1000000, physical_requests=10, recoveries=3,
            logical_seconds=2450, priced_cost_cny='10', billing_mode='development_unpriced'))))


def identity():
    from research.company_profile.workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    from research.company_profile.workpaper_llm import workpaper_processing_identity, EARNING_FIRST_SECTION_GUIDE_VERSION, NESTED_NUMBERING_PREPROCESSING_VERSION
    from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, LOCAL_METRIC_PRESERVATION_POLICY
    value = workpaper_processing_identity(real=True, review=True, review_profile='workpaper_review',
        subject_scope_limits=True, business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY)
    plan = typed_plan(read(TASK / 'b-sources.json')[0])
    value.update(logical_request_timeout_seconds=2450, review_max_output_tokens=16384, repair_profile='semantic_extraction',
        section_guide_version=EARNING_FIRST_SECTION_GUIDE_VERSION, preprocessing_version=NESTED_NUMBERING_PREPROCESSING_VERSION,
        task_route_snapshots=[p.model_dump(mode='json') for p in (plan.extract, plan.review)],
        **{METRIC_FORMAT_FLAG: LOCAL_METRIC_PRESERVATION_POLICY})
    return value


def protected():
    original = read(TASK / 'b-protection.json')
    main = Path('/home/python/Quote/data/research/company_profile_research_v1_20261123')
    assert {str(p) for p in main.rglob('*') if p.is_file()} == set(original)
    assert len(original) == 555 and all(sha(p) == h for p, h in original.items())
    return dict(main_files_unchanged=555, main_companies=99, main_writes=0)


def integrity():
    assert all(sha(TASK / p) == h for p, h in read(TASK / 'b-integrity.json').items())
    for name, module in tuple(sys.modules.items()):
        filename = getattr(module, '__file__', None)
        if filename and Path(filename).resolve().is_relative_to('/home/python/Quote'):
            assert Path(filename).resolve().is_relative_to(ROOT), 'shared module imported: ' + name
    for row in read(TASK / 'b-sources.json'):
        assert sha(row['pdf']) == row['document_version']
        assert sha(row['cache_path']) == row['cache_sha256']


def runtime(config):
    from dataclasses import asdict
    from urllib.parse import urlsplit
    from research.company_profile.task_entry import logical_route_snapshot
    profiles = {p.name: p for role in ('semantic_extraction', 'workpaper_review') for p in config.concrete_profiles_for(role)}
    safe = []
    for p in profiles.values():
        safe.append(dict(name=p.name, model=p.model, host=urlsplit(p.base_url).hostname,
            provider_resource=config.resource_for_profile(p).name, source_label=p.source_label,
            timeout_seconds=p.timeout_seconds, attempt_timeout_seconds=p.attempt_timeout_seconds,
            queue_timeout_seconds=p.queue_timeout_seconds, min_output_tokens=p.min_output_tokens,
            reasoning_effort=p.reasoning_effort, disable_thinking=p.disable_thinking,
            max_output_tokens_field=p.max_output_tokens_field, stream=p.stream,
            structured_output_mode=p.structured_output_mode, max_retries=p.max_retries,
            max_schema_repair_attempts=p.max_schema_repair_attempts))
    payload = {k: asdict(p) for k, p in profiles.items()}
    return dict(profiles_sha256=hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest(),
        credential_present={k: bool(os.environ.get(p.api_key_env)) for k, p in profiles.items()},
        route_snapshots=[logical_route_snapshot(config, role) for role in ('semantic_extraction', 'workpaper_review')],
        members=safe, processing_identity=identity())


async def shared_phases(*, row, storage, config, access, checkpoint, evidence, budget, approval, admit_send,
    reject_auth=lambda: None):
    """Parameter bridge only; FN still owns both TaskService calls and saved-plan continuation."""
    from research.company_profile.task_entry import _PlanProvider, _TaskReceiptTransport, _validate_route_snapshot
    from utils.llm import LlmClient
    plan = typed_plan(row)
    for spec in (plan.extract, plan.review):
        _validate_route_snapshot(config, spec)
    client = LlmClient(config, physical_budget=budget)
    delegate = client.transport
    def before_send():
        admit_send()
        for spec in (plan.extract, plan.review):
            _validate_route_snapshot(client.config, spec)
    class GuardedTransport:
        async def send(self, url, headers, payload, timeout_seconds):
            response = await delegate.send(url, headers, payload, timeout_seconds)
            if response.status_code in (401, 403):
                reject_auth()
            return response
        async def close(self):
            await delegate.close()
    client.transport = _TaskReceiptTransport(GuardedTransport(), evidence / 'wires', before_send=before_send)
    provider = _PlanProvider(client=client, profile=plan.extract.name, max_output_tokens=12000,
        timeout_seconds=plan.budget.logical_seconds,
        execution_authorization={'status': 'authorized', 'approval_reference': approval})
    provider.document_versions = {row['instrument_id']: row['document_version']}
    provider.route_specs = (plan.extract, plan.review)
    deadline = budget.deadline
    try:
        result = await phase_owner.original_phases(row=row, storage=storage, provider=provider, client=client,
            budget=budget, identity=identity(), output_root=TASK / 'b-output', checkpoint_root=checkpoint,
            evidence_root=evidence, shared_asset_access=access)
        assert client.physical_budget is budget and budget.deadline == deadline
        result['execution_root_key'] = phase_owner.structured_execution_root(provider, TASK / 'b-output', row['instrument_id'])
        return result
    finally:
        save(evidence / 'budget.json', budget.snapshot())
        await client.close()


def guard(freeze):
    integrity()
    assert freeze['task'] == '6.GL' and freeze['authorized'] is True and freeze['approval_reference'].strip()
    assert freeze['plan_sha256'] == sha(TASK / 'b-plan.json')
    assert freeze['integrity_sha256'] == sha(TASK / 'b-integrity.json')
    assert freeze['limits'] == LIMITS
    assert freeze['runtime_stop_file'] == str(TASK / 'a-stop.json')
    assert sha(EVIDENCE / 'a-source-freeze.json') == freeze['source_freeze_sha256']
    assert sha(freeze['method']['path']) == freeze['method']['sha256']
    assert freeze['full_group_source_references_frozen'] is True
    # Hash A's references; never parse their contents or send them to a model.
    assert set(freeze['references']) == {r['instrument_id'] for r in read(TASK / 'b-sources.json')}
    for binding in freeze['references'].values():
        assert sha(binding['path']) == binding['sha256']


def labels(value):
    value = dict(value)
    if value.get('task') == '6.GA':
        value['task'] = '6.GL'
    if 'fixed_denominator' in value:
        value['fixed_denominator'] = 6
    if value.get('allowance') == 'one_new_fixed20_complete_automatic_cohort':
        value['allowance'] = 'one_seen6_dual_pool_ordinary_automatic_diagnostic'
    if value.get('allowance') == 'independent6.FY':
        value['allowance'] = 'independent6.GL'
    return value


def schedule():
    ga, fy, fn = load('b-stage-dispatch'), load('b-stage-company'), load('b-stage-phases')
    for module in (ga, fy):
        module.HERE, module.PLAN, module.MANIFEST = TASK, TASK / 'b-plan.json', TASK / 'b-manifest.json'
        module.OUTPUT, module.CHECKPOINT = TASK / 'b-output', TASK / 'b-execution'
        module.protected, module.guard, module.save = protected, guard, save
    ga.LIMITS = LIMITS
    # Only the inherited temp-root assertion needs the workspace mount owner.
    # Imports/configuration and both original phase functions stay in snapshot.
    ga.ROOT = Path('/home/python/Quote')
    from types import SimpleNamespace
    ga.save = lambda path, value: save(path, labels(value))
    ga.json = SimpleNamespace(loads=json.loads, dumps=json.dumps,
        dump=lambda value, *args, **kwargs: json.dump(labels(value), *args, **kwargs))
    fy.json = ga.json
    ga.adapter = lambda: fy
    ga.runtime_binding = fy.runtime_binding = runtime
    fy.original = lambda: fn
    fy.configuration, fy.typed_plan, fy.identity = configuration, typed_plan, identity
    fy.environment = lambda: integrity()
    fy.ready_reference = lambda row: current_freeze['references'][row['instrument_id']]
    fy.preflight = lambda: network_preflight()
    # Reload the exact saved review plan before the original second TaskService call.
    def phase_save(path, value):
        save(path, value)
        if Path(path).name == 'review-plan.json':
            restored = read(path)
            assert restored == value
            value.clear()
            value.update(restored)
            save(Path(path).with_name('b-review-plan-disk-read.json'), dict(path=str(path), sha256=sha(path), reloaded_before_review_batch=True))
    fn.save = phase_save
    fy.shared_phases = shared_phases
    global phase_owner
    phase_owner = fn
    return ga, fy, fn


def prepare():
    _, config, _ = configuration()
    binding = runtime(config)
    assert all(binding['credential_present'].values())
    sources = read(TASK / 'b-sources.json')
    for row in sources:
        path = TASK / 'b-plans' / (row['instrument_id'] + '.json')
        save(path, typed_plan(row).model_dump(mode='json'))
        row.update(plan_path=str(path), plan_sha256=sha(path))
    save(TASK / 'b-manifest.json', dict(companies=sources))
    save(TASK / 'b-runtime.json', binding)
    save(TASK / 'b-plan.json', dict(task='6.GL', state='offline_prepared_waiting_A_go', authorized=False,
        fixed_denominator=6, supplier_sends=0, limits=LIMITS, sources=sources, runtime=binding,
        roots=dict(temporary_db=str(TASK), output=str(TASK / 'b-output'), checkpoint=str(TASK / 'b-execution')),
        single_run_lock=str(TASK / 'b-run.lock'), knowledge_cutoff='2026-11-25', semantic_reuse=False,
        independent_references_are_model_input=False, production_authorized=False))
    print(json.dumps(dict(state='offline_prepared_waiting_A_go', plan_sha256=sha(TASK / 'b-plan.json'), routes=binding['route_snapshots'])))


def network_preflight():
    # A alone runs this command in its approved network, before consuming a marker.
    import ssl
    from urllib.parse import urlsplit
    _, config, _ = configuration()
    hosts = sorted({urlsplit(p.base_url).hostname for role in ('semantic_extraction', 'workpaper_review') for p in config.concrete_profiles_for(role)})
    observations = []
    for host in hosts:
        answers = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        with socket.create_connection((host, 443), timeout=30) as connection:
            with ssl.create_default_context().wrap_socket(connection, server_hostname=host) as tls:
                observations.append(dict(host=host, dns_answers=len(answers), tls=tls.version()))
    save(TASK / 'b-network-preflight.json', dict(observations=observations, supplier_sends=0))


current_freeze = {}
phase_owner = None


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('prepare', 'check', 'preflight', 'run'))
    parser.add_argument('--freeze', type=Path)
    args = parser.parse_args()
    if args.mode in ('prepare', 'check'):
        with offline():
            integrity()
            if args.mode == 'check':
                print(json.dumps(protected()))
            else:
                assert not (TASK / 'b-plan.json').exists()
                prepare()
    else:
        assert args.freeze, 'A --freeze is required for network and live run'
        current_freeze = read(args.freeze)
        guard(current_freeze)
        protected()
        if args.mode == 'preflight':
            network_preflight()
        else:
            schedule()[0].run(args.freeze)
