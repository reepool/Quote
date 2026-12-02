"""One unused 6.GO slot, isolated in its own process; original owner unchanged."""
import asyncio
import argparse
import hashlib
import json
from pathlib import Path
import time

import b3_go as op


async def execute(original_label):
    from research.company_profile.task_entry import CompanyProfileTaskPlan, execute_configured_task

    grant_path = op.CHANGE / 'workpaper-core-reading-and-review-20261203/a-corrective-freeze.json'
    grant = op.read(grant_path)
    op.integrity()
    op.require(grant['script_sha256'] == op.sha(Path(__file__)), 'corrective script differs')
    op.require(grant['seal_sha256'] == op.sha(op.ROOT / 'sealed.json'), 'sealed inputs differ')
    for relative, digest in op.read(op.ROOT / 'sealed.json')['files'].items():
        if not relative.startswith('snapshot/'):
            continue
        target = op.SNAPSHOT / relative.removeprefix('snapshot/')
        expected = grant['changed_source_hashes'].get(relative, digest)
        op.require(op.sha(target) == expected, 'corrective copy differs: ' + relative)
    stopped = op.read(op.ROOT / 'a-original-stopped.json')
    op.require(stopped['quote_system_affected'] is False, 'original stop receipt differs')
    op.require(original_label in grant['allowed_labels'], 'corrective stock not authorized')
    if original_label == 'G000750':
        previous = op.read(op.ROOT / 'stages/G000750-first_read/result.json')
        op.require(previous['state'] == 'incomplete', 'original G failure differs')
    op.require(not (op.ROOT / ('stages/'+original_label+'-review_batch/execution-plan.json')).exists(), 'review slot was used')
    original_start = op.read(op.ROOT / 'group-started.json')
    op.require(time.time() + 6000 <= original_start['deadline_unix'], 'original group wall time insufficient')
    op.require(op.read(op.ROOT / 'network-preflight.json')['context'] == op.network_context(), 'network environment differs')
    previous_target = op.ROOT / ('corrective-'+original_label[0])
    prior_plan = op.read(previous_target / 'execution-plan.json')
    prior_ledger = op.read(op.checkpoint(original_label+'-corrective') / 'executions' / prior_plan['run_id'] / 'budget.json')
    op.require(prior_ledger['physical_requests'] == 0 and prior_ledger['charged_tokens'] == 0,
               'zero-send dependency correction cannot replay a model request')
    op.require(op.read(previous_target / 'result.json')['state'] == 'failed', 'prior dependency failure differs')
    prior_elapsed = op.read(previous_target / 'closed.json')['elapsed_seconds']
    idle_target = op.ROOT / ('explicit-'+original_label[0])
    idle_plan = op.read(idle_target / 'execution-plan.json')
    idle_ledger = op.read(op.checkpoint(original_label+'-explicit') / 'executions' / idle_plan['run_id'] / 'budget.json')
    op.require(idle_ledger['physical_requests'] == 0 and idle_ledger['charged_tokens'] == 0,
               'idle-source correction must not replay any model request')
    op.require(op.read(idle_target / 'result.json')['state'] == 'idle', 'prior idle result differs')
    prior_elapsed += op.read(idle_target / 'closed.json')['elapsed_seconds']
    label = original_label + '-ready'
    op.STOCKS[label] = op.STOCKS[original_label]
    target = op.ROOT / ('ready-'+original_label[0])
    op.require(not (target / 'started.json').exists(), 'never reopen corrective slot')
    data = op.task_data(original_label, 'run', '6go-20261203-'+original_label[0]+'-ready-once',
                        authorized=True, approval=grant['approval_reference'])
    data['output_root'] = str(op.output(label))
    data['checkpoint_root'] = str(op.checkpoint(label))
    data['budget']['seconds'] -= prior_elapsed
    prep_started = time.monotonic()
    dep = op.dependencies(original_label)
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    asset = dep['shared_asset_access'].get_effective_asset(op.STOCKS[original_label], fiscal_year=2025, knowledge_cutoff='2026-11-25')
    register_business_profile_shared_annual_report_asset(storage=dep['storage'], asset=asset)
    plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(data))
    preview_file = target / 'preview-plan.json'
    op.save(preview_file, plan.model_dump(mode='json'), exclusive=True)
    preview = await execute_configured_task(action='preview', execution_plan_file=preview_file, **dep)
    op.save(target / 'zero-call-preview.json', preview)
    op.require(op.STOCKS[original_label] in preview.get('instrument_ids', []) and preview.get('eligible', 0) > 0
               and asset['content_hash'] == data['document_versions'][op.STOCKS[original_label]],
               'exact frozen report is absent from actual entry preview')
    data['budget']['seconds'] -= time.monotonic() - prep_started
    plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(data))
    plan_path = target / 'execution-plan.json'
    op.save(plan_path, plan.model_dump(mode='json'), exclusive=True)
    op.save(target / 'started.json', {'started_unix': time.time(), 'freeze_sha256': op.sha(grant_path)}, exclusive=True)
    started = time.monotonic()
    try:
        result = await execute_configured_task(action='run', execution_plan_file=plan_path, **dep)
    except Exception as exc:
        result = {'state': 'failed', 'error_type': type(exc).__name__}
    op.save(target / 'result.json', result)
    await op.collect_profiles(target / 'reader', labels=(label,))
    op.save(target / 'closed.json', {'state': result.get('state'), 'elapsed_seconds': time.monotonic()-started,
                                    'main': op.main_protection(), 'additional_attempts_allowed': False})
    print(json.dumps({'state': result.get('state'), 'elapsed_seconds': time.monotonic()-started}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--label', required=True, choices=['H601688', 'G000750'])
    args = parser.parse_args()
    op.initialize('execute')
    op.SNAPSHOT = op.ROOT / 'corrective-snapshot'
    op.bootstrap()
    asyncio.run(op.responsive(execute(args.label)))
