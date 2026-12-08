"""6.HC finite max-two host dispatch; each leaf invokes the original run once.

No grant creator is supplied. seal() only creates private planned inputs.
Actual start requires A's final freeze and a later exact scope-specific approval.
HB operator is imported unchanged; no threads, business loops or HTTP lock patch.
"""
from __future__ import annotations

import argparse
import asyncio
import fcntl
import json
import os
import shutil
import socket
import ssl
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import urlsplit

from prepare import (
    BAK,
    BUDGET,
    CARD,
    HERE,
    REPO,
    environment,
    identities,
    module,
    offline,
    read,
    sha,
)

GROUP_SECONDS = 180600
MAX_IN_FLIGHT = 2
REPAIR_SCOPE = 'repair_delivery_first_two_then_rest'
RESEARCH_SCOPE = 'original_eleven_research_delivery'
RESEARCH_ORDER = ['600787.SH', '600919.SH', '002797.SZ', '000686.SZ', '000027.SZ',
                  '000090.SZ', '600128.SH', '000301.SZ', '603197.SH', '002028.SZ', '920035.BJ']
SEMANTIC_SCOPE = 'semantic_policy_four_validation'
SEMANTIC_ACTIONS = {'002797.SZ':'review_batch', '603197.SH':'review_batch',
                    '600919.SH':'enrich', '000090.SZ':'enrich'}
SEMANTIC_POLICY = 'company_profile_semantic_boundary.v2'
FIRST_TWO = ['603181.SH', '920020.BJ']
HOSTS = {'scorpio.reepool.com', 'api.deepseek.com', 'open.bigmodel.cn'}
COMPLETE = {'completed', 'completed_with_open_findings'}
ENGINEERING_REL = Path('openspec/changes/restore-company-profile-llm-led-generalization/workpaper-hosted-prospective20-20261207/engineering')
GZ_REL = Path('openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/engineering')
HB_REL = Path('openspec/changes/restore-company-profile-llm-led-generalization/workpaper-hosted-saved-follow-up-20261207/engineering')
APP_ROOT = HERE.parents[4]


def group_budget(scope):
    if scope == SEMANTIC_SCOPE:
        return dict(companies=4, tokens=60000000, physical_requests=140, recoveries=32,
            seconds=36600, max_in_flight=2, successor_paid_entries=0,
            priced_portion_cny='40', unpriced_total='unknown')
    research = scope == RESEARCH_SCOPE
    return dict(companies=11 if research else 20, tokens=165000000 if research else 300000000,
        physical_requests=385 if research else 700, recoveries=88 if research else 160,
        seconds=108600 if research else GROUP_SECONDS, max_in_flight=2, successor_paid_entries=0,
        priced_portion_cny='110' if research else '200', unpriced_total='unknown')


def semantic_plan(code, plan):
    """HI envelope only; semantics, saved hashes and stages stay in original owners."""
    if (code not in SEMANTIC_ACTIONS or plan.get('action') != SEMANTIC_ACTIONS[code]
        or plan.get('workpaper_semantic_boundary_policy') != SEMANTIC_POLICY
        or plan.get('source_gap_follow_up', False) is not False or plan.get('saved_selection')
        or plan.get('budget') != BUDGET):
        raise ValueError('HI requires exact four actions/policy, source-gap off and original company budget')
    reviews = plan.get('review_plans') or []
    enrich = plan.get('enrichment_plan')
    if plan['action'] == 'review_batch':
        if (enrich or len(reviews) != 1 or reviews[0].get('instrument_id') != code
            or reviews[0].get('source_recheck_policy') != 'source_review_current_draft.v1'
            or reviews[0].get('saved_review_input') is not None):
            raise ValueError('HI review must freshly review the bound current draft, not retained old opinions')
    elif reviews or not enrich or enrich.get('report',{}).get('instrument_id') != code:
        raise ValueError('HI enrichment requires its one original bound enrichment plan')


def hb():
    return module('unchanged_hb_host', APP_ROOT/HB_REL/'hosted_execution.py')


def write(path, value, *, once=True):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    host = hb()
    if once:
        host._write_once(path, value)
    else:
        fd, name = tempfile.mkstemp(prefix='.status-', dir=path.parent)
        try:
            with os.fdopen(fd, 'w') as stream:
                json.dump(value, stream, ensure_ascii=False)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, path)
        finally:
            if os.path.exists(name):
                os.unlink(name)


def private_root(path):
    root = Path(path).resolve(strict=True)
    if root.parent != BAK or not root.name.startswith('company-profile-6hc-b2-') or root.stat().st_mode & 0o077:
        raise ValueError('requires immediate private 0700 QuoteBak/company-profile-6hc-b2-* root')
    return root


def seal_native(original, code, root, *, sealed_source=None):
    """Copy only B1's three new native packets, preserving compression suffix."""
    source=Path(original['artifact_path'])
    result=dict(original)
    if source.is_relative_to(BAK/'company-profile-6hc-b1-native-d27n7xm_'):
        target=root/'native'/(code+''.join(source.suffixes))
        target.parent.mkdir(mode=0o700,exist_ok=True)
        copy_source=source if source.exists() else Path(sealed_source)
        shutil.copyfile(copy_source,target)
        if sha(target)!=original['artifact_sha256']:
            raise ValueError('new native seal copy differs')
        result.update(artifact_path=str(target),sealed_path=str(target),
            original_artifact_path=str(source),original_artifact_sha256=original['artifact_sha256'])
    return result


def seal(root, *, native_seed_root=None, manifest_file=None):
    """One disposable application snapshot, no secrets or authorized plans."""
    if (root/'seal.json').exists():
        raise FileExistsError('seal is exclusive')
    lock = (root/'seal.lock').open('x')
    with lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        manifest_path = Path(manifest_file).resolve(strict=True) if manifest_file else HERE/'seal-manifest.json'
        manifest = read(manifest_path)
        research = manifest.get('scope') == RESEARCH_SCOPE
        semantic = manifest.get('scope') == SEMANTIC_SCOPE
        scoped = research or semantic
        order = list(SEMANTIC_ACTIONS) if semantic else RESEARCH_ORDER
        cohort_path = Path(manifest['cohort_file']) if scoped else CARD/'source/cohort.json'
        index_path = Path(manifest['plans_index_file']) if scoped else HERE/'plans-index.json'
        cache_path = Path(manifest['cache_index_file']) if scoped else CARD/'source/cache-index.json'
        reference_path = Path(manifest['reference_freeze_file']) if semantic else CARD/'reference-freeze.json'
        plan_base = index_path.parent if scoped else CARD
        if manifest['files'] != identities():
            raise ValueError('preparation identity drift; regenerate before A freeze')
        if manifest_file and (
            manifest.get('state') != 'proposed' or manifest.get('scope') not in {REPAIR_SCOPE, RESEARCH_SCOPE, SEMANTIC_SCOPE}
            or manifest.get('cohort_sha256') != sha(cohort_path)
            or manifest.get('plans_index_sha256') != sha(index_path)
            or manifest.get('reference_freeze_sha256') != sha(reference_path)):
            raise ValueError('prospective manifest must pin current cohort/index/references')
        index = read(index_path)
        cohort = read(cohort_path)
        cache = read(cache_path)
        input_files = index.get('input_files', {}) if scoped else {}
        if scoped:
            original = {c['instrument_id']:c for c in read(CARD/'source/cohort.json')['companies']}
            if (cohort['order'] != order or cohort['companies'] != [original[c] for c in order]
                or manifest.get('cache_index_sha256') != sha(cache_path)):
                raise ValueError('research successor must preserve the exact original eleven sources')
            for path, digest in input_files.items():
                if sha(path) != digest or not Path(path).resolve().is_relative_to(root):
                    raise ValueError('research saved input must be exact and inside the fresh root')
            for path, digest in manifest['operator_bindings'].items():
                if sha(path) != digest:
                    raise ValueError('research operator/reference metadata drift')
            if semantic:
                if not manifest.get('reference_files'):
                    raise ValueError('HI final seal requires A actual independent criteria file/hash bindings')
                for path, digest in manifest['reference_files'].items():
                    if sha(path) != digest:
                        raise ValueError('HI independent criteria binding drift')
        seed=verify(private_root(native_seed_root),authority=False) if native_seed_root else None
        if native_seed_root and (Path(native_seed_root)/'approval.json').exists():
            raise ValueError('cannot recycle an authorized seal')
        count = 4 if semantic else (11 if research else 20)
        if (len(index['plans']) != count or sha(cohort_path) != index['cohort_sha256']
            or (scoped and [p['instrument_id'] for p in index['plans']] != order)):
            raise ValueError('requires current metadata fixed20')
        if cache['input_cohort_sha256'] != index['cohort_sha256']:
            raise ValueError('native cache index must bind the same cohort')
        app = root/'app'
        for name, digest in manifest['files'].items():
            target = app/name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(REPO/name, target)
            if sha(target) != digest:
                raise ValueError('source changed during seal')
        plans = {}
        native = {}
        companies = {c['instrument_id']: c for c in cohort['companies']}
        for row in index['plans']:
            code = row['instrument_id']
            template = plan_base/row['path']
            plan = read(template)
            if sha(template) != row['sha256'] or plan['authorization_status'] != 'planned' or plan['approval_reference']:
                raise ValueError('only exact unapproved planned templates may be sealed')
            if research:
                expected_action = 'review_batch' if code == '600919.SH' else 'run'
                if (plan['action'] != expected_action or plan['budget'] != BUDGET
                    or bool(plan.get('saved_selection')) != (code == '600787.SH')
                    or bool(plan.get('review_plans')) != (code == '600919.SH')):
                    raise ValueError('research actions/saved stages/company budget differ')
            elif semantic:
                semantic_plan(code, plan)
            base = root/'companies'/code
            plan.update(output_root=str(base/'output'), checkpoint_root=str(base/'checkpoints'))
            target = root/'planned'/f'{code}.json'
            write(target, plan)
            plans[code] = dict(path=str(target), sha256=sha(target))
            c = companies[code]
            if sha(c['source_pdf']) != c['document_version']:
                raise ValueError('public PDF drift')
            native_source=cache['assets'][code]['artifact_path']
            if not Path(native_source).exists() and seed:
                native_source=seed['native'][code]['artifact_path']
            if sha(native_source) != cache['assets'][code]['artifact_sha256']:
                raise ValueError('native artifact drift')
            original=cache['assets'][code]
            native[code]=seal_native(original,code,root,sealed_source=native_source)
        result = dict(root=str(root), app=str(app), files=manifest['files'], plans=plans,
            order=cohort['order'], companies=cohort['companies'], native=native,
            source_bindings={str(cohort_path): index['cohort_sha256'], str(cache_path): sha(cache_path),
                             str(REPO/GZ_REL/'live_operator.py'):sha(REPO/GZ_REL/'live_operator.py'),
                             str(reference_path):sha(reference_path)},
            host_root=str(BAK/('company-profile-6hb-b2-6hc-'+root.name.removeprefix('company-profile-6hc-b2-'))),
            authorization_status='planned', supplier_calls=0, secrets_copied=False)
        if scoped:
            result.update(scope=manifest['scope'])
            result['source_bindings'].update({str(index_path):sha(index_path),
                str(CARD/'source/cohort.json'):sha(CARD/'source/cohort.json'), **input_files})
            for path in manifest['operator_bindings']:
                result['source_bindings'][path] = manifest['operator_bindings'][path]
            if semantic:
                result['reference_files'] = manifest['reference_files']
                result['source_bindings'].update(manifest['reference_files'])
        if manifest_file:
            result['source_bindings'][str(manifest_path)] = sha(manifest_path)
        write(root/'seal.json', result)
        return dict(state='sealed_planned_only', seal_sha256=sha(root/'seal.json'), plans=count)


def verify(root, *, authority=True):
    frozen = read(root/'seal.json')
    app = Path(frozen['app'])
    for name, digest in frozen['files'].items():
        if sha(app/name) != digest:
            raise ValueError('frozen source drift')
    for path, digest in frozen['source_bindings'].items():
        if sha(path) != digest:
            raise ValueError('source metadata drift')
    for row in frozen['plans'].values():
        if sha(row['path']) != row['sha256']:
            raise ValueError('sealed planned identity drift')
    for row in frozen.get('native',{}).values():
        if row.get('sealed_path') and sha(row['sealed_path'])!=row['artifact_sha256']:
            raise ValueError('sealed native artifact drift')
    semantic = frozen.get('scope') == SEMANTIC_SCOPE
    if semantic:
        if frozen['order'] != list(SEMANTIC_ACTIONS) or set(frozen['plans']) != set(SEMANTIC_ACTIONS):
            raise ValueError('HI four-stock scope drift')
        for code,row in frozen['plans'].items():
            semantic_plan(code, read(row['path']))
    if authority:
        approval = read(root/'approval.json')
        freeze = read(root/'a-final-freeze.json')
        research = frozen.get('scope') == RESEARCH_SCOPE
        if semantic:
            expected_references = frozen['reference_files']
        else:
            references=read(next(p for p in frozen['source_bindings'] if p.endswith('/reference-freeze.json')))
            expected_references={str(REPO/r['path']):r['sha256'] for c,r in references['references'].items()
                                 if not research or c in RESEARCH_ORDER}
        expected = group_budget(SEMANTIC_SCOPE if semantic else (RESEARCH_SCOPE if research else None))
        if (approval.get('authorization_status') != 'authorized' or not approval.get('approval_reference')
            or approval.get('seal_sha256') != sha(root/'seal.json') or approval.get('order') != frozen['order']
            or approval.get('budget') != expected
            or approval.get('scope') not in ({SEMANTIC_SCOPE} if semantic else ({RESEARCH_SCOPE} if research else {'ordinary_first_run_only', REPAIR_SCOPE}))
            or approval.get('a_final_freeze_sha256') != sha(root/'a-final-freeze.json')
            or freeze.get('seal_sha256') != sha(root/'seal.json')
            or freeze.get('control_count' if semantic else 'core_conditions') != (12 if semantic else (33 if research else 60))
            or freeze.get('company_count') != expected['companies']
            or freeze.get('human_references_excluded_from_model') is not True
            or freeze.get('reference_files')!=expected_references):
            raise ValueError('exact final A freeze and new scope-specific approval required')
        if research and frozen['order'] != RESEARCH_ORDER:
            raise ValueError('research cohort identity differs')
        if approval['scope'] == REPAIR_SCOPE and (
            frozen['order'][:2] != FIRST_TWO or len(set(frozen['order'])) != 20):
            raise ValueError('repair delivery requires the original fixed20 and first two')
        for path, digest in freeze['reference_files'].items():
            if sha(path) != digest:
                raise ValueError('independent reference freeze drift')
        frozen = {**frozen, 'dispatch_scope': approval['scope']}
    return frozen


def dns_tls(hosts):
    """Same leaf process only; DNS + TLS handshake, no HTTP/model/body/key."""
    result = {}
    for hostname in sorted(hosts):
        socket.getaddrinfo(hostname, 443, type=socket.SOCK_STREAM)
        with socket.create_connection((hostname, 443), timeout=10) as raw:
            with ssl.create_default_context().wrap_socket(raw, server_hostname=hostname) as tls:
                result[hostname] = dict(dns=True, tls=tls.version())
    return result


def wire_report(payload):
    decoder = json.JSONDecoder()
    body = {}
    for message in payload['messages']:
        if message['role'] != 'user':
            continue
        content = message['content']
        for i, char in enumerate(content):
            if char != '{':
                continue
            try:
                value, end = decoder.raw_decode(content[i:])
            except ValueError:
                continue
            if isinstance(value, dict) and not content[i+end:].strip():
                body.update(value)
                break
    return body.get('report')


def blocked(root, reason):
    try:
        write(root/'BLOCK_SENDS', dict(reason=reason, at=time.time()))
    except FileExistsError:
        pass


def expected_wire_report(company):
    """Use the registered asset identity, never the provider announcement number.

    The original source registration maps source.asset_id to source_asset_id;
    the same asset is then used by OfficialAnnualReportPageSource. This check
    stays exact and does not learn an arbitrary report identity from a request.
    """
    from research.company_profile.models import ReportIdentity

    source=company['source']
    asset_id=source['asset_id']
    if not isinstance(asset_id,str) or not asset_id.strip():
        raise ValueError('registered source asset identity is required')
    return ReportIdentity(instrument_id=company['instrument_id'],report_id=asset_id,
        document_version=company['document_version'],report_period=source['report_period'],
        published_at=source['published_at'],document_type='annual_report').model_dump(mode='json')


def send_guard(root, company, hosts, original):
    async def send(self, url, headers, payload, timeout_seconds):
        group = read(root/'group-start.json')
        report = wire_report(payload)
        if (root/'BLOCK_SENDS').exists():
            raise PermissionError('group sends sealed shut')
        if time.monotonic() >= group['deadline_monotonic']:
            raise TimeoutError('original group deadline reached')
        if (urlsplit(url).scheme != 'https' or urlsplit(url).hostname not in hosts
            or report != company['expected_wire_report']):
            blocked(root, 'public_host_or_exact_report_scope')
            raise PermissionError('actual wire outside the approved public report')
        try:
            verify(root)
        except Exception:
            blocked(root, 'unisolatable_frozen_identity_contamination')
            raise
        response = await original(self, url, headers, payload, timeout_seconds)
        if response.status_code in {401, 403}:
            blocked(root, 'authentication_or_permission')
        return response
    return send


def leaf(root, code):
    """One stock, one configured owner call; budgets and enrich remain inside it."""
    frozen = verify(root)
    if code not in frozen['order']:
        raise ValueError('outside fixed cohort')
    base = root/'companies'/code
    write(base/'entry.json', dict(at=time.time()))  # consumed even on preflight failure
    company = next(c for c in frozen['companies'] if c['instrument_id']==code)
    plan = read(frozen['plans'][code]['path'])
    app = Path(frozen['app'])
    if Path(__file__).resolve() != app/ENGINEERING_REL/'hosted_run.py':
        raise ValueError('leaf must use the sealed runner')
    helper = module('gz_dependencies_only', app/GZ_REL/'live_operator.py')
    helper.bootstrap(app, root)
    from research.company_profile import task_entry
    from utils.llm.config import load_project_environment
    from utils.llm.models import LlmConfig
    load_project_environment(REPO)  # in-memory secrets; never copied or printed
    config = LlmConfig.from_mapping(read(app/'config/13_llm.json')['llm'])
    company={**company, 'expected_wire_report':expected_wire_report(company)}
    hosts = {urlsplit(p.base_url).hostname for route in ('semantic_extraction', 'workpaper_review')
             for p in config.concrete_profiles_for(route) if p.enabled}
    if not hosts or not hosts <= HOSTS:
        blocked(root, 'configured_host_scope')
        raise ValueError('host not permitted')
    for route in (plan['extract'], plan['review']):
        for member in route['members']:
            p = config.profiles[member['name']]
            if not os.environ.get(p.api_key_env):
                blocked(root, 'missing_authentication')
                raise ValueError('credential missing')
    write(base/'preflight.json', dict(hosts=dns_tls(hosts), supplier_requests=0, same_process=True))
    group = read(root/'group-start.json')
    if time.monotonic()+18000+150 > group['deadline_monotonic']:
        raise TimeoutError('no full original company window after preflight')
    # Authority files are external inputs. The only local plan materialization
    # happens after the exact authority checks, never during preparation.
    approval = read(root/'approval.json')
    plan.update(authorization_status='authorized', approval_reference=approval['approval_reference'])
    path = base/'first-run.json'
    write(path, plan)
    task_entry._TaskReceiptTransport.send = send_guard(root, company, hosts, task_entry._TaskReceiptTransport.send)
    runtime = {**frozen, 'root':str(root)}
    deps = helper.dependencies(runtime, company, initialize=True)
    result = asyncio.run(task_entry.execute_configured_task(action=plan['action'], execution_plan_file=path,
                                                           llm_config=config, **deps))
    write(base/'owner-result.json', result)
    return finish_leaf_delivery(root,code,plan,result,helper,runtime)


def finish_leaf_delivery(root,code,plan,result,helper,runtime):
    """Preserve a failed original-owner result even when no reading was saved."""
    from research.company_profile.reads import CompanyProfileReadService

    base=root/'companies'/code
    reader = CompanyProfileReadService(Path(plan['output_root']))
    query = reader.query(instrument_ids=(code,))['profiles']
    summary_result = {**result, 'review_batch':result} if plan.get('action') == 'review_batch' else result
    summary = helper.terminal_summary(runtime, code, summary_result)
    if not query:
        summary.update(success=False,delivery_state='not_found',query_export_fresh_equal=None)
        write(base/'business-terminal.json',summary)
        return summary  # Not-found is not a successful equality or semantic result.
    profile = reader.research_profile(code)
    if plan.get('action') == 'enrich':
        from research.company_profile.reads import _record_processing_identity
        ids = result.get('enqueue', {}).get('work_ids') or []
        record = reader._latest_by_instrument(work_id=ids[0], include_enrichments=True).get(code) if len(ids)==1 else None
        quality = record.workpaper.quality_review if record and record.workpaper else None
        status = quality.status if quality else None
        bound = (_record_processing_identity(record).get('workpaper_enrichment') if record else None)
        success = (result.get('state') == 'completed' and status in COMPLETE
            and bound == plan.get('enrichment_plan') and bound is not None
            and record.report.model_dump(mode='json') == bound['report']
            and ids[0] in {r['work_id'] for r in profile['readings']})
        detail = None if success else (summary.get('failure_detail') or 'enrichment has no complete new bound reading')
        summary.update(success=success, item=dict(instrument_id=code, work_id=ids[0] if len(ids)==1 else None,
            review_status=status), failure_detail=detail,
            failure_key=json.dumps(detail,sort_keys=True,ensure_ascii=False) if detail else None)
    export = reader.export((code,), export_directory=base/'export')
    annual = next(Path(p) for p in export['files'] if Path(p).name=='annual_profiles.json')
    equality = (query == export['profiles'] and read(annual)['profiles']==[profile]
                and CompanyProfileReadService(Path(plan['output_root'])).research_profile(code)==profile)
    summary.update(query_export_fresh_equal=equality)
    if not equality:
        blocked(root, 'unisolatable_persistent_projection_mismatch')
        summary['success'] = False
    write(base/'business-terminal.json', summary)
    return summary


def should_stop(rows, pending_count, *, block=False, requested=False, research=False):
    """Fixed20 remains the denominator; open findings alone are not failures."""
    if block:
        return 'authentication_scope_or_contamination'
    if requested:
        return 'explicit_stop_dispatch'
    failures = [r for r in rows if not r['success'] and r.get('outcome')!='unknown']
    # Two complete-auto chain losses cap core at 54/60=90% <95%.
    if len(rows)>=2 and all(not r['success'] for r in rows[-2:]):
        key = rows[-1].get('failure_key')
        if key and key == rows[-2].get('failure_key'):
            return 'two_consecutive_same_technical_root_failures'
    if len(failures) >= 2 and not research:
        return 'necessary_core_best_case_below_95_percent'
    return None


def command(frozen, action, root, code=None):
    script = Path(frozen['app'])/ENGINEERING_REL/'hosted_run.py'
    return ['/bin/bash', str(Path(frozen['app'])/'scripts/quote_dev_env.sh'), sys.executable, str(script),
            action, '--root', str(root), *(['--stock', code] if code else [])]


def dispatch(root):
    frozen = verify(root)
    if frozen.get('dispatch_scope') == REPAIR_SCOPE:
        app = Path(frozen['app'])
        helper = module('sealed_phase2_reader_dependency', app/GZ_REL/'live_operator.py')
        helper.bootstrap(app, root)  # dispatcher is a fresh process, not a leaf
        from research.company_profile import reads
        if Path(reads.__file__).resolve() != app/'research/company_profile/reads.py':
            raise ValueError('phase2 reader must resolve inside this sealed application')
    with (root/'dispatch.lock').open('a') as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _dispatch(root,frozen)


def phase2_gate(root, frozen, rows):
    """Check A's private local input, not the truth of model/source assertions.

    A judges the current complete automatic draft's three core questions and
    unhandled bottom-line errors within the declared audited scope. No initial
    draft accuracy threshold, all-field completeness or model vote is inferred.
    """
    from research.company_profile.reads import CompanyProfileReadService

    def trusted(path):
        path = Path(path)
        if (path.is_symlink() or not path.resolve().is_relative_to(root.resolve())
            or not path.is_file() or path.stat().st_mode & 0o077
            or path.stat().st_uid != os.getuid()):
            raise ValueError('A input must be a private local operator file')
        return read(path)

    if len(rows) < 2 or {r['instrument_id'] for r in rows[:2]} != set(FIRST_TWO):
        raise ValueError('first two technical chains not complete')
    bindings = {}
    for code in FIRST_TWO:
        row = next(r for r in rows if r['instrument_id'] == code)
        base = root/'companies'/code
        terminal = read(base/'business-terminal.json')
        result = read(base/'owner-result.json')
        plan = read(frozen['plans'][code]['path'])
        ledger_path = Path(plan['checkpoint_root'])/'executions'/plan['run_id']/'budget.json'
        ledger = read(ledger_path)
        items = (result.get('review_batch') or {}).get('items') or []
        item = items[0] if len(items) == 1 else {}
        if (row.get('success') is not True or row.get('outcome') != 'completed'
            or row.get('host_terminal', {}).get('result') != 'normal'
            or terminal.get('instrument_id') != code
            or terminal.get('success') is not True or terminal.get('state') != 'completed'
            or terminal.get('query_export_fresh_equal') is not True
            or result.get('state') != 'completed' or terminal.get('item') != item
            or item.get('review_status') not in COMPLETE
            or (item.get('source_gap_follow_up') or {}).get('state') in {
                'failed', 'incomplete', 'paused', 'unknown', 'blocked', 'stopped'}
            or plan.get('budget') != BUDGET
            or ledger.get('stopped_reason')
            or not 0 < ledger['physical_requests'] <= 35
            or not 0 < ledger['charged_tokens'] <= 15000000
            or ledger['physical_requests'] != terminal.get('physical_requests')
            or ledger['charged_tokens'] != terminal.get('conservative_tokens')):
            raise ValueError('first two require complete original owner/read/ledger results')
        current = CompanyProfileReadService(Path(plan['output_root'])).research_profile(code)
        exported = read(base/'export'/'annual_profiles.json')['profiles']
        company = next(c for c in frozen['companies'] if c['instrument_id'] == code)
        if current['report'] != expected_wire_report(company) or exported != [current]:
            raise ValueError('current original reading/report differs from completed delivery')
        latest = current['latest_reading_work_id']
        reading = next(r for r in current['readings'] if r['work_id'] == latest)
        bindings[code] = dict(report=current['report'], source_sha256=company['document_version'],
            current_work_id=latest, workpaper_sha256=reading['workpaper_sha256'],
            business_terminal_sha256=sha(base/'business-terminal.json'),
            owner_result_sha256=sha(base/'owner-result.json'), ledger_sha256=sha(ledger_path))
    path = root/'phase2-release.json'
    if not path.exists():
        return None
    release = trusted(path)
    if (release.get('scope') != REPAIR_SCOPE or release.get('operator') != 'A'
        or release.get('decision') != 'release_remaining_original_eighteen'
        or release.get('seal_sha256') != sha(root/'seal.json')
        or release.get('group_start_sha256') != sha(root/'group-start.json')
        or release.get('approval_sha256') != sha(root/'approval.json')
        or release.get('bindings') != bindings or set(release.get('source_audits', {})) != set(FIRST_TWO)):
        raise ValueError('stale or unbound A phase2 release')
    for code, ref in release['source_audits'].items():
        audit_path = root/ref['path']
        audit = trusted(audit_path)
        if (sha(audit_path) != ref['sha256'] or audit.get('operator') != 'A'
            or audit.get('basis') != 'independent_original_source_review'
            or audit.get('binding') != bindings[code] or not audit.get('audited_scope')
            or audit.get('decision') != 'core_three_questions_supported_no_unhandled_bottom_line_in_audited_scope'):
            raise ValueError('A independent source audit does not bind this current draft')
    return sha(path)


def _dispatch(root,frozen):
    scope = frozen.get('dispatch_scope', frozen.get('scope'))
    budget = group_budget(scope)
    seconds = budget['seconds']
    start = time.monotonic()
    write(root/'group-start.json', dict(started_wall=time.time(), deadline_monotonic=start+seconds,
                                       business_seconds=seconds))
    host = hb()
    host_root = Path(frozen['host_root'])
    pending, active, rows, stop = list(frozen['order']), {}, [], None
    conditional = frozen.get('dispatch_scope') == REPAIR_SCOPE
    release_sha = None
    while pending or active:
        for code, admission in list(active.items()):
            path=Path(admission['path'])
            terminal = host.status(path)
            expired=time.monotonic()>=admission['terminal_bound_monotonic']
            if terminal['state'] != 'terminal' and not expired:
                continue
            business = root/'companies'/code/'business-terminal.json'
            row = read(business) if business.exists() else dict(instrument_id=code, success=False,
                 failure_key='host:'+terminal['result'])
            row['host_terminal'] = terminal
            row['outcome']='unknown' if terminal.get('result')=='unknown' else ('completed' if row['success'] else 'failed')
            if row['outcome']=='unknown':
                row.update(success=False, failure_key=None,
                           uncertainty='missing terminal; no resend or refund',
                           uncertain_reserved_tokens=15000000, uncertain_reserved_physical=35)
                stop=stop or 'host_terminal_unknown'
            if terminal['result'] != 'normal':
                row['success'] = False
            if not row['success']:
                plan=read(frozen['plans'][code]['path']) if 'plans' in frozen else None
                ledger=Path(plan['checkpoint_root'])/'executions'/plan['run_id']/'budget.json' if plan else None
                if ledger and ledger.exists():
                    charged=read(ledger)
                    row.update(physical_requests=charged['physical_requests'],
                               conservative_tokens=charged['charged_tokens'])
            rows.append(row)
            del active[code]
        stop = stop or should_stop(rows, len(pending), block=(root/'BLOCK_SENDS').exists(),
                                    requested=(root/'STOP_DISPATCH').exists(), research=scope in {RESEARCH_SCOPE, SEMANTIC_SCOPE})
        totals = dict(physical=sum(r.get('physical_requests', 0) for r in rows),
                      tokens=sum(r.get('conservative_tokens', 0) for r in rows))
        if totals['physical']>budget['physical_requests'] or totals['tokens']>budget['tokens']:
            blocked(root, 'unexpected_group_ledger_overrun')
            stop = 'unexpected_group_ledger_overrun'
        if time.monotonic()+18000+180 > start+seconds:
            stop = stop or 'no_remaining_full_company_window'
        if conditional and any(r['instrument_id'] in FIRST_TWO and not r['success'] for r in rows):
            stop = stop or 'first_phase_chain_failed'
        phase_ready = not conditional
        if conditional and len(rows) >= 2 and stop is None:
            try:
                current_release = phase2_gate(root, frozen, rows)
                if release_sha and current_release != release_sha:
                    raise ValueError('released A gate changed or disappeared')
                release_sha = current_release
                phase_ready = release_sha is not None
            except (ValueError, KeyError, OSError, StopIteration, TypeError):
                stop = 'invalid_first_two_or_a_phase2_release'
        while pending and len(active)<MAX_IN_FLIGHT and stop is None:
            if conditional and pending[0] not in FIRST_TWO and not phase_ready:
                break
            code = pending.pop(0)
            path = host_root/code
            verify(root)
            submitted=time.monotonic()
            submission=host.start(path, command(frozen, 'leaf', root, code), business_window_sec=18000,
                                  shutdown_margin_sec=90, stop_grace_sec=30)
            # HB's RuntimeMaxSec plus start/submission/stop/post bounds. A missing
            # terminal never turns into known failure, success or a retry grant.
            admission=dict(path=str(path), submission=submission,
                           terminal_bound_monotonic=submitted+20+15+18090+2*30)
            write(root/'admissions'/f'{code}.json',admission)
            active[code] = admission
            if submission.get('submission',{}).get('state')=='unknown':
                stop='host_submission_unknown'
                break
        waiting = conditional and len(rows) == 2 and not active and stop is None and not phase_ready
        status = dict(state='awaiting_a_phase2_release' if waiting else ('running' if active else 'terminal'),
                      results=rows, undispatched=pending,
                      in_flight=list(active), stop_reason=stop, fixed_denominator=budget['companies'],
                      max_in_flight=2, completed_ledger=totals,
                      inflight_reserved=dict(tokens=len(active)*15000000, physical=len(active)*35),
                      terminal_unknown_reserved=dict(tokens=sum(r.get('uncertain_reserved_tokens',0) for r in rows),
                           physical=sum(r.get('uncertain_reserved_physical',0) for r in rows)),
                      admissions={c:a['submission'] for c,a in active.items()})
        if conditional:
            status.update(scope=REPAIR_SCOPE, phase2_release_sha256=release_sha,
                          result_classification='same_cohort_repair_delivery_not_hc_first_run_or_unseen_s2')
        elif scope == RESEARCH_SCOPE:
            status.update(scope=scope, result_classification='original_eleven_research_successor_not_old_first_run')
        elif scope == SEMANTIC_SCOPE:
            status.update(scope=scope, result_classification='four_seen_reports_semantic_policy_effect_not_formal_cohort')
        write(root/'status.json', status, once=False)
        if not active and not waiting:
            write(root/'group-terminal.json', status)
            return status
        time.sleep(0.2)  # submitted workers are supervised independently by HB


def start(root):
    frozen = verify(root)
    path = Path(frozen['host_root'])
    path.mkdir(mode=0o700, exist_ok=False)  # irreversible group duplicate exclusion
    return hb().start(path/'group', command(frozen, 'dispatch', root),
                      business_window_sec=group_budget(frozen.get('dispatch_scope'))['seconds'],
                      shutdown_margin_sec=120, stop_grace_sec=30)


def inspect(root):
    """Load the real sealed leaf dependency, all typed plans and native pins offline."""
    sys.addaudithook(offline)
    frozen=verify(root,authority=False)
    if (root/'approval.json').exists():
        raise ValueError('planned inspection must have no send authority')
    app=Path(frozen['app'])
    if APP_ROOT!=app or Path(__file__).resolve()!=app/ENGINEERING_REL/'hosted_run.py':
        raise ValueError('inspect must execute the sealed runner itself')
    helper_path=app/GZ_REL/'live_operator.py'
    helper=module('sealed_gz_leaf_dependency',helper_path)
    helper.bootstrap(app,root)
    from research.company_profile.task_entry import (
        CompanyProfileTaskPlan,
        _validate_route_snapshot,
    )
    from utils.llm.models import LlmConfig

    config=LlmConfig.from_mapping(read(app/'config/13_llm.json')['llm'])
    actual_host=hb()
    argv=command(frozen,'leaf',root,frozen['order'][0])
    if (actual_host.SCRIPT!=app/HB_REL/'hosted_execution.py'
        or Path(argv[1])!=app/'scripts/quote_dev_env.sh'
        or Path(argv[3])!=app/ENGINEERING_REL/'hosted_run.py'):
        raise ValueError('sealed host/env/leaf dependency escaped the app root')
    rows={}
    companies={c['instrument_id']:c for c in frozen['companies']}
    for code in frozen['order']:
        plan=CompanyProfileTaskPlan.model_validate_json(Path(frozen['plans'][code]['path']).read_text())
        research = frozen.get('scope') == RESEARCH_SCOPE
        semantic = frozen.get('scope') == SEMANTIC_SCOPE
        expected_action = SEMANTIC_ACTIONS[code] if semantic else ('review_batch' if research and code == '600919.SH' else 'run')
        if (plan.action!=expected_action or plan.authorization_status!='planned' or plan.approval_reference
            or plan.document_versions!={code:companies[code]['document_version']}):
            raise ValueError('sealed ordinary planned identity differs')
        if semantic:
            semantic_plan(code, plan.model_dump(mode='json'))
            from research.company_profile.reads import CompanyProfileReadService
            reader = CompanyProfileReadService(plan.output_root)
            if plan.action == 'review_batch':
                saved = plan.review_plans[0]
                actual = reader.plan_review_recovery(code, request_id=saved['request_id'],
                    reading_work_id=saved['reading_work_id'], source_recheck_policy=saved['source_recheck_policy'])
                if actual != saved:
                    raise ValueError('HI current-draft binding differs from original reader')
            else:
                parent = reader._latest_by_instrument(work_id=plan.enrichment_plan.base_work_id,
                    include_enrichments=True).get(code)
                from research.company_profile.workpaper_review import workpaper_hash
                if (parent is None or parent.report != plan.enrichment_plan.report
                    or workpaper_hash(parent.workpaper) != plan.enrichment_plan.base_workpaper_sha256):
                    raise ValueError('HI enrichment parent report/hash differs')
        if research:
            if bool(plan.saved_selection) != (code == '600787.SH') or bool(plan.review_plans) != (code == '600919.SH'):
                raise ValueError('sealed research saved-stage roles differ')
            if code == '600787.SH':
                from research.company_profile.saved_draft_input import load_saved_selection_input
                load_saved_selection_input(plan, REPO)  # Pure saved-source validation, no client/authority.
            if code == '600919.SH':
                from research.company_profile.reads import CompanyProfileReadService
                reader = CompanyProfileReadService(plan.output_root)
                saved = plan.review_plans[0]
                if reader.plan_review_recovery(code, request_id=saved['request_id'],
                    reading_work_id=saved['reading_work_id']) != saved:
                    raise ValueError('saved pending review plan differs from original reader')
        for route in (plan.extract,plan.review):
            _validate_route_snapshot(config,route)
        cache=frozen['native'][code]
        if sha(cache['artifact_path'])!=cache['artifact_sha256']:
            raise ValueError('sealed or reused native cache drift')
        asset=helper.asset_for(companies[code])
        if asset['content_hash']!=plan.document_versions[code]:
            raise ValueError('sealed helper exact source projection differs')
        rows[code]=dict(typed=True,planned=True,native_sha256=cache['artifact_sha256'])
    result=dict(state='planned_sealed_leaf_dependencies_validated_no_authority',
        seal_sha256=sha(root/'seal.json'),root=str(root),files=len(frozen['files']),plans=len(rows),
        helper_path=str(helper_path),helper_sha256=sha(helper_path),dynamic_imported_from_seal=True,
        hb_operator_path=str(actual_host.SCRIPT),hb_operator_sha256=sha(actual_host.SCRIPT),
        frozen_environment_entry=argv[1],frozen_leaf_entry=argv[3],sealed_paths_verified=True,
        plan_native_checks=rows,credentials_loaded=False,network_attempts=[],
        copied_native={c:dict(path=r['sealed_path'],sha256=sha(r['sealed_path']))
                      for c,r in frozen['native'].items() if r.get('sealed_path')},
        authorized_bindings=0,supplier_calls=0)
    write(root/'inspection.json',result)
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('seal', 'inspect', 'start', 'dispatch', 'leaf', 'status', 'stop-dispatch', 'block-sends'))
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--stock')
    parser.add_argument('--native-seed-root',type=Path)
    parser.add_argument('--manifest',type=Path,help='seal only: explicit prospective current-identity manifest')
    args = parser.parse_args()
    if args.manifest is not None and args.action != 'seal':
        parser.error('--manifest is only valid for seal')
    environment()
    root = private_root(args.root)
    if args.action == 'seal':
        result = seal(root,native_seed_root=args.native_seed_root,manifest_file=args.manifest)
    elif args.action == 'inspect':
        result=inspect(root)
    elif args.action == 'start':
        result = start(root)
    elif args.action == 'dispatch':
        result = dispatch(root)
    elif args.action == 'leaf':
        result = leaf(root, args.stock)
    elif args.action == 'status':
        result = read(root/'status.json') if (root/'status.json').exists() else {'state':'not_started'}
    else:
        marker = 'STOP_DISPATCH' if args.action=='stop-dispatch' else 'BLOCK_SENDS'
        write(root/marker, dict(operator_request=True, at=time.time()))
        result = dict(state='requested', action=args.action)
    print(json.dumps(result, ensure_ascii=False))
