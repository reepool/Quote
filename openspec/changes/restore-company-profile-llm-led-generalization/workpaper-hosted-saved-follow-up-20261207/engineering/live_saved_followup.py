"""6.HB thin two-stock entry: seal code/plans, then execute one authorized successor.

Sealing is local and creates no supplier authority. A later explicit approval
must bind the exact authorized plan hashes in authority.json. The host runs
this sealed script; the original TaskService owns every business stage/budget.
"""
from __future__ import annotations

import argparse
import asyncio
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import time


REPO = Path('/home/python/Quote')
BAK = REPO / 'data/QuoteBak'
HERE = Path(__file__).resolve().parent
CODES = ('002020.SZ', '603040.SH')


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def private_root(path):
    root = path.resolve(strict=True)
    if root.parent != BAK or not root.name.startswith('company-profile-6hb-b1-'):
        raise ValueError('requires one immediate owned 6hb-b1 root in QuoteBak')
    if root.stat().st_mode & 0o077:
        raise ValueError('private root must have mode0700')
    return root


def seal(root):
    if (root / 'seal.json').exists():
        raise ValueError('seal already exists; never replace an execution identity')
    app = root / 'frozen_app'
    app.mkdir()
    sources = sorted({p for parent in ('research', 'utils') for p in (REPO/parent).rglob('*.py')})
    sources += [REPO/'config/13_llm.json']
    for source in sources:
        target = app / source.relative_to(REPO)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
    for name in ('prepare_saved_followup.py', 'live_saved_followup.py', 'hosted_execution.py'):
        target = app / 'engineering' / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(HERE/name, target)
    plans = {}
    for code in CODES:
        source = HERE / 'plans' / f'{code}.planned.json'
        plan = json.loads(source.read_text())
        if plan['authorization_status'] != 'planned' or plan['approval_reference']:
            raise ValueError('sealing accepts only unapproved templates')
        base = root / 'live' / code
        plan.update(output_root=str(base/'output'), checkpoint_root=str(base/'checkpoints'))
        target = root / 'planned' / f'{code}.json'
        save(target, plan)
        plans[code] = dict(path=str(target), sha256=sha(target),
            template_sha256=sha(source), budget=plan['budget'])
    files = {str(p.relative_to(app)):sha(p) for p in sorted(app.rglob('*')) if p.is_file()}
    result = dict(schema_version='company_profile_6hb_seal.v1', created_at=time.time(),
        root=str(root), frozen_app=str(app), files=files, plans=plans,
        authorization_status='planned', supplier_calls=0,
        scope='Two saved successors only; no controlled responses/reference answers or credentials copied')
    save(root/'seal.json', result)
    print(json.dumps(dict(state='sealed_not_authorized', root=str(root), files=len(files),
        seal_sha256=sha(root/'seal.json'), plans={c:p['sha256'] for c,p in plans.items()})))


def run(root, code):
    # The two approved companies are serial even when submitted by two callers.
    owner = (root/'live-worker.lock').open('a')
    fcntl.flock(owner,fcntl.LOCK_EX | fcntl.LOCK_NB)
    frozen = json.loads((root/'seal.json').read_text())
    app = Path(frozen['frozen_app'])
    if app != root/'frozen_app' or Path(__file__).resolve() != app/'engineering/live_saved_followup.py':
        raise ValueError('run must use this root sealed script')
    if any(sha(app/name) != digest for name,digest in frozen['files'].items()):
        raise ValueError('sealed application/config changed')
    authority = json.loads((root/'authority.json').read_text())
    if (authority.get('authorization_status') != 'authorized' or not authority.get('approval_reference')
        or authority.get('seal_sha256') != sha(root/'seal.json')
        or authority.get('stocks') != list(CODES)):
        raise ValueError('explicit new two-stock authority is absent or changed')
    plan_path = root/'authorized'/f'{code}.json'
    if authority.get('plan_sha256',{}).get(code) != sha(plan_path):
        raise ValueError('authorized plan is not hash-bound')
    actual = json.loads(plan_path.read_text())
    planned = json.loads(Path(frozen['plans'][code]['path']).read_text())
    if (sha(Path(frozen['plans'][code]['path'])) != frozen['plans'][code]['sha256']
        or actual.get('authorization_status') != 'authorized'
        or actual.get('approval_reference') != authority['approval_reference']
        or {**actual,'authorization_status':'planned','approval_reference':''} != planned):
        raise ValueError('authorized plan expanded the sealed proposal')
    group_marker = root/'group-start.json'
    if not group_marker.exists():
        if code != CODES[0]:
            raise ValueError('the group must start with the first saved successor')
        save(group_marker,dict(started_wall=time.time(),seconds=18000))
    group = json.loads(group_marker.read_text())
    group_deadline = group['started_wall'] + group['seconds']
    if group['seconds'] != 18000 or group_deadline - time.time() < actual['budget']['seconds'] + 30:
        raise TimeoutError('group has no full remaining company window; do not send')
    if code == CODES[1]:
        previous = json.loads((root/'results'/f'{CODES[0]}.json').read_text())
        if previous.get('state') != 'completed':
            raise ValueError('first successor did not complete; do not dispatch the second')
    spec = importlib.util.spec_from_file_location('saved_followup_inputs',app/'engineering/prepare_saved_followup.py')
    prep = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(prep)
    prep.REPO = app
    prep.GZ = REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207'
    prep.INDEX = prep.GZ/'execution/original-evidence-index.json'
    prep.check_environment()
    prep.bootstrap(root/'run-logs'/code)
    from utils.llm.config import load_project_environment
    from utils.llm.models import LlmConfig
    from research.company_profile import task_entry

    load_project_environment(REPO)  # Existing secrets in memory; never copied into the seal.
    config = LlmConfig.from_mapping(json.loads((app/'config/13_llm.json').read_text())['llm'])
    bundles = prep.load_originals()
    deps = prep.dependencies_for_one(root,code,bundles[code],purpose='live')
    original_send = task_entry._TaskReceiptTransport.send
    from urllib.parse import urlsplit

    members = {p['name'] for role in ('extract','review') for p in actual[role]['members']}
    profile_hosts = {urlsplit(config.profiles[name].base_url).hostname for name in members}
    import socket
    import ssl

    verified_hosts = []
    for hostname in sorted(profile_hosts):
        # Same host process/environment as the actual business call, before its
        # sole entry. TLS only: no model probe, credentials or request body.
        with socket.create_connection((hostname,443),timeout=10) as connection:
            with ssl.create_default_context().wrap_socket(connection,server_hostname=hostname):
                verified_hosts.append(hostname)
    save(root/'preflight'/f'{code}.json',dict(at=time.time(),dns_tls_hosts=verified_hosts,
        supplier_requests=0,environment='same finite hosted process as configured task'))

    async def public_scope_send(self,url,headers,payload,timeout_seconds):
        if group_deadline <= time.time():
            raise TimeoutError('fixed two-successor group deadline exhausted')
        if any(sha(app/name) != digest for name,digest in frozen['files'].items()):
            raise ValueError('sealed code drift before supplier send')
        body = prep.wire_body({'request':payload})
        if (urlsplit(url).hostname not in profile_hosts
            or body.get('report') != bundles[code]['record']['report']):
            raise ValueError('supplier request outside original public report scope')
        return await original_send(self,url,headers,payload,timeout_seconds)

    task_entry._TaskReceiptTransport.send = public_scope_send
    if group_deadline - time.time() < actual['budget']['seconds'] + 5:
        raise TimeoutError('preflight consumed the full-company group reserve; do not enter')
    result = asyncio.run(task_entry.execute_configured_task(action='review_batch',
        storage=deps['storage'], page_source=deps['page_source'],execution_plan_file=plan_path,llm_config=config))
    save(root/'results'/f'{code}.json',result)
    print(json.dumps(dict(stock=code,state=result.get('state'), result_file=str(root/'results'/f'{code}.json'))))
    if result.get('state') != 'completed':
        raise SystemExit(1)


def inspect(root):
    """Read-only code/plan binding proof plus disposable original-input loading."""
    frozen = json.loads((root/'seal.json').read_text())
    app = Path(frozen['frozen_app'])
    if Path(__file__).resolve() != app/'engineering/live_saved_followup.py':
        raise ValueError('inspect must use the sealed script')
    if any(sha(app/name) != digest for name,digest in frozen['files'].items()):
        raise ValueError('sealed code changed')
    spec = importlib.util.spec_from_file_location('saved_followup_inputs',app/'engineering/prepare_saved_followup.py')
    prep = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(prep)
    prep.REPO = app
    prep.GZ = REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207'
    prep.INDEX = prep.GZ/'execution/original-evidence-index.json'
    prep.check_environment()
    sys.addaudithook(prep.offline)
    prep.bootstrap(root/'inspection-logs')
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.task_entry import CompanyProfileTaskPlan, _validate_route_snapshot
    from utils.llm.models import LlmConfig

    config = LlmConfig.from_mapping(json.loads((app/'config/13_llm.json').read_text())['llm'])
    bundles = prep.load_originals()
    rows = {}
    try:
        for code in CODES:
            metadata = frozen['plans'][code]
            if sha(Path(metadata['path'])) != metadata['sha256']:
                raise ValueError('sealed planned file changed')
            plan = CompanyProfileTaskPlan.model_validate_json(Path(metadata['path']).read_text())
            for role in (plan.extract,plan.review):
                _validate_route_snapshot(config,role)
            deps = prep.dependencies_for_one(root,code,bundles[code],purpose='controlled')
            supplied = plan.review_plans[0]
            calculated = CompanyProfileReadService(deps['output_root']).plan_review_recovery(code,
                request_id=supplied['request_id'],reading_work_id=supplied['reading_work_id'],
                source_recheck_policy=supplied['source_recheck_policy'],saved_review_input=supplied['saved_review_input'])
            if calculated != supplied:
                raise ValueError('sealed saved-stage plan differs from the original owner')
            rows[code] = dict(remaining=calculated['review_follow_up']['max_new_logical_requests'],
                retained=len(calculated['review_follow_up']['retained_stages']),source_hash=plan.document_versions[code])
        result = dict(state='sealed_original_inputs_validated_without_supplier',files=len(frozen['files']),
            seal_sha256=sha(root/'seal.json'),stocks=rows,network_attempts=prep.NETWORK_ATTEMPTS,
            credentials_loaded=False,authorized_plans_present=(root/'authority.json').exists())
        if result['network_attempts'] or result['authorized_plans_present']:
            raise ValueError('inspection must stay offline and unapproved')
        save(root/'inspection.json',result)
        print(json.dumps(result))
    finally:
        # Only this mode owns this exact disposable tree; originals stay in raw/.
        if (root/'controlled').exists():
            shutil.rmtree(root/'controlled')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=('seal','inspect','run'))
    parser.add_argument('--root',type=Path,required=True)
    parser.add_argument('--stock',choices=CODES)
    args = parser.parse_args()
    root = private_root(args.root)
    if any(os.environ.get(k) != str(BAK) for k in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR')):
        raise ValueError('source quote_dev_env.sh first')
    if args.action == 'seal':
        seal(root)
    elif args.action == 'inspect':
        inspect(root)
    elif args.stock:
        run(root,args.stock)
    else:
        parser.error('run requires --stock')


if __name__ == '__main__':
    main()
