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
        expected = grant['corrective_task_entry_sha256'] if relative == 'snapshot/research/company_profile/task_entry.py' else digest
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
    label = original_label + '-corrective'
    op.STOCKS[label] = op.STOCKS[original_label]
    target = op.ROOT / ('corrective-'+original_label[0])
    op.require(not (target / 'started.json').exists(), 'never reopen corrective slot')
    data = op.task_data(original_label, 'run', '6go-20261203-'+original_label[0]+'-corrective-once',
                        authorized=True, approval=grant['approval_reference'])
    data['output_root'] = str(op.output(label))
    data['checkpoint_root'] = str(op.checkpoint(label))
    plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(data))
    plan_path = target / 'execution-plan.json'
    op.save(plan_path, plan.model_dump(mode='json'), exclusive=True)
    dep = op.dependencies(label)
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
