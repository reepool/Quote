"""6.HC metadata-only preparation. No authority, credentials, network or DB writes.

Run through scripts/quote_dev_env.sh. Rebuilding derived files writes only HERE.
Source/cohort.json and the final A freeze are external, read-only inputs.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

REPO = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
CARD = HERE.parent
CHANGE = CARD.parent
GZ = CHANGE / 'workpaper-v19-prospective20-20261207/engineering'
HB = CHANGE / 'workpaper-hosted-saved-follow-up-20261207/engineering'
BAK = REPO / 'data/QuoteBak'
BUDGET = dict(seconds=18000, tokens=15000000, physical_requests=35, recoveries=8,
              logical_seconds=2700, priced_cost_cny='10', billing_mode='development_unpriced',
              max_per_logical_request=1)
NETWORK = []


def offline(event, args):
    if event in {'socket.getaddrinfo', 'socket.connect', 'socket.connect_ex', 'socket.sendto'}:
        NETWORK.append(event)
        raise PermissionError('6.HC preparation forbids network')


def environment():
    if not os.path.ismount(BAK) or not os.access(BAK, os.W_OK):
        raise ValueError('QuoteBak must be mounted and writable')
    if any(os.environ.get(k) != str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR')):
        raise ValueError('source scripts/quote_dev_env.sh first')


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


def save(name, value):
    path = (HERE / name).resolve()
    if not path.is_relative_to(HERE):
        raise ValueError('outside engineering write set')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def identities():
    """Regenerable identity only; never embed source code or provider bodies."""
    files = sorted(p for folder in ('research', 'utils') for p in (REPO/folder).rglob('*.py'))
    files += [REPO/'config/13_llm.json', REPO/'scripts/quote_dev_env.sh', HB/'hosted_execution.py',
              GZ/'live_operator.py',
              HERE/'prepare.py', HERE/'hosted_run.py']
    return {str(p.relative_to(REPO)): sha(p) for p in files}


def protection():
    main = REPO/'data/research/company_profile_research_v1_20261123'
    files = {str(p.relative_to(main)): sha(p) for p in sorted(main.rglob('*')) if p.is_file()}
    digest = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
    protected = [REPO/'config/13_llm.json', REPO/'config/10_research.json']
    for folder in (GZ.parent, HB.parent):
        protected.extend(p for p in folder.rglob('*') if p.is_file())
    protected.extend(p for folder in ('research', 'utils') for p in (REPO/folder).rglob('*.py'))
    status = subprocess.check_output(['git', 'status', '--short', '--branch'], cwd=REPO).decode()
    return dict(main_root=str(main), main_file_count=len(files), main_tree_sha256=digest,
                main_companies=len({read(p)['report']['instrument_id'] for p in
                                    (main/'company_profile_common_core.v1').glob('*.json')}),
                protected={str(p.relative_to(REPO)): sha(p) for p in sorted(set(protected))},
                git_status=status, scope='read-only; parallel A documents/B1 source excluded from equality')


def prepare():
    environment()
    sys.addaudithook(offline)
    os.environ['QUOTE_DEV_LOG_DIR'] = str(BAK/'company-profile-6hc-b2-preparation-logs')
    sys.path.insert(0, str(GZ))
    old = module('gz_controlled', GZ/'controlled_verify.py')
    old.bootstrap()
    oldprep = module('gz_planning', GZ/'prepare_plans.py')
    from research.company_profile.task_entry import (
        CompanyProfileTaskPlan,
        logical_route_snapshot,
    )
    from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY
    from research.company_profile.workpaper_llm import (
        FOCUSED_REVIEW_SECTION_GUIDE_VERSION,
    )
    from utils.config_manager import UnifiedConfigManager

    config = UnifiedConfigManager(str(REPO/'config')).get_llm_config()
    estimate = oldprep.estimate(config)
    # Seven route member names represent five actual provider/model combinations.
    profiles = {}
    for row in estimate['profiles']:
        profile = config.profiles[row['name']]
        key = (profile.base_url, row['model'], row['reasoning_effort'])
        group = profiles.setdefault(key, dict(model=row['model'], reasoning_effort=row['reasoning_effort'],
            min_output_tokens=row['min_output_tokens'], cap=row['cap'],
            effective_selection=row['effective_selection'], effective_standard=row['effective_standard'],
            effective_long=row['effective_long'], route_members=[]))
        group['route_members'].append(dict(name=row['name'], logical_seconds=row['logical_seconds'],
                                           attempt_seconds=row['attempt_seconds']))
    hb = read(HB.parent/'execution/resources.json')
    estimate.update(card='6.HC', authorization='not_authorized', concrete_profiles=list(profiles.values()),
        observed_HB=dict(path=str(HB.parent/'execution/resources.json'), sha256=sha(HB.parent/'execution/resources.json'),
            physical=hb['totals']['new_physical'], tokens=hb['totals']['new_conservative_tokens'],
            seconds=hb['business_wall_seconds'], interpretation='two saved suffixes, not a whole-run timing prediction'),
        host_envelope=dict(company_business_seconds=18000, company_runtime_max_sec=18090,
            group_business_seconds=180600, group_runtime_max_sec=180720, stop_grace_sec=30,
            extra_host_start_bound_sec=15, terminal_graces=2, restart='no',
            max_in_flight=2, roots='separate process/storage/output/checkpoint per company; original HTTP lock unchanged'),
        old_grants_reused=False)
    estimate['authorization_split'] = dict(
        ordinary_first_run=dict(entries=20, proposed_only=True, tokens=300000000, physical=700,
                               recoveries=160, business_seconds=180600, max_in_flight=2),
        successor_framework=dict(max_common_offline_corrections=2, max_same_company_successors=1,
             paid_entries_authorized=0, reserved_additional_tokens=0, reserved_additional_physical=0,
             requires='later concrete approval must explicitly cover any paid successor; no automatic second20'))
    save('resource-proposal.json', estimate)

    cohort_path = CARD/'source/cohort.json'
    rows = []
    if cohort_path.exists():
        cohort_hash = sha(cohort_path)
        cohort = read(cohort_path)
        companies = {c['instrument_id']: c for c in cohort['companies']}
        order = cohort['order']
        if len(order) != 20 or len(set(order)) != 20 or set(order) != set(companies):
            raise ValueError('requires exact fixed20 cohort/order')
        reference = read(CARD/'reference-freeze.json')
        if reference['cohort_sha256'] != cohort_hash:
            raise ValueError('B1 cohort and A reference freeze differ; metadata reconciliation only')
        for code in order:
            company = companies[code]
            root = BAK/'company-profile-6hc-b2-planned'/code
            plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(dict(
                schema_version='company_profile_task_plan.v2', run_id='6hc-ordinary-'+code,
                authorization_status='planned', approval_reference='', action='run', instrument_ids=[code],
                document_versions={code: company['document_version']}, knowledge_cutoff='2026-12-07',
                output_root=str(root/'output'), checkpoint_root=str(root/'checkpoints'),
                extract=logical_route_snapshot(config, 'semantic_extraction', member_timeout_envelope=True),
                review=logical_route_snapshot(config, 'workpaper_review', member_timeout_envelope=True), budget=BUDGET,
                source_gap_follow_up=True, high_output_compact_mode=True, subject_scope_limits=True,
                section_guide_version=FOCUSED_REVIEW_SECTION_GUIDE_VERSION,
                workpaper_review_policy=WORKPAPER_FOCUSED_REVIEW_POLICY, focused_review_shard_size=10,
                review_owner_binding_policy='unique_existing_fact_id.v1')))
            value = plan.model_dump(mode='json')
            save('plans/'+code+'.planned.json', value)
            path = HERE/'plans'/f'{code}.planned.json'
            if CompanyProfileTaskPlan.model_validate_json(path.read_text()) != plan:
                raise ValueError('typed roundtrip failed')
            rows.append(dict(instrument_id=code, path=str(path.relative_to(CARD)), sha256=sha(path),
                             authorization_status='planned', approval_reference=''))
        if sha(cohort_path) != cohort_hash:
            raise ValueError('cohort changed during preparation')
    else:
        cohort_hash = None
    save('plans-index.json', dict(state='planned_not_authorized' if rows else 'awaiting_B1_cohort',
        cohort_sha256=cohort_hash, plans=rows, actual_run_entries=0, network_attempts=NETWORK,
        runtime_initialized=False, authorized_bindings_created=0))
    snapshot = read(GZ.parent/'execution/runtime.json')['source_files']
    direct = ['task_entry.py', 'operations.py', 'workpaper_llm.py', 'workpaper_review.py', 'reads.py',
              'workpaper.py', 'workpaper_delivery.py', 'http_tasks.py', 'workpaper_sections.py']
    paths = ['research/company_profile/'+n for n in direct] + ['utils/llm/client.py', 'utils/llm/budget.py']
    save('reuse.json', dict(current_vs_GZ={p: dict(current=sha(REPO/p), old=snapshot.get(p),
         equal=sha(REPO/p)==snapshot.get(p)) for p in paths},
         evidence=[dict(path=str(GZ/n), sha256=sha(GZ/n)) for n in
                   ('controlled-result.json', 'core-follow-up-v19_core.json')],
         note='Changed saved-follow-up owners are not declared same-hash. One current ordinary chain revalidates composition.'))
    save('seal-manifest.json', dict(state='metadata_only_not_final_A_freeze', files=identities(),
         cohort_sha256=cohort_hash, plans={r['instrument_id']: r['sha256'] for r in rows},
         credentials_copied=False, full_source_copies=0, approval_reference='', authorization_status='planned'))
    save('api-load-manifest.json', dict(state='projection_preparation_only', main_writes=0, restart=False,
        companies=[r['instrument_id'] for r in rows], source='future isolated output/common core records only',
        reader='research.company_profile.reads.CompanyProfileReadService',
        required=['query profiles == export profiles', 'annual_profiles.json == research_profile',
                  'fresh reader == research_profile', 'preserve all gaps/use limits and failed/pending status',
                  'hash all accepted JSON/Markdown; A-approved append through existing writer only'],
        loaded=False, production_authorization='not_authorized'))
    print(json.dumps(dict(state='metadata_prepared', planned=len(rows), supplier_calls=0, network_attempts=NETWORK)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'baseline', 'verify-protection'))
    args = parser.parse_args()
    environment()
    if args.action == 'prepare':
        prepare()
    elif args.action == 'baseline':
        if (HERE/'baseline.json').exists():
            raise ValueError('baseline already exists')
        save('baseline.json', protection())
    else:
        before, after = read(HERE/'baseline.json'), protection()
        changed = [p for p, digest in before['protected'].items() if after['protected'].get(p) != digest]
        result = dict(protected_changed=changed, main_unchanged=before['main_tree_sha256']==after['main_tree_sha256'],
                      main_file_count=after['main_file_count'], main_companies=after['main_companies'])
        save('protection-result.json', result)
        print(json.dumps(result))
        if changed or not result['main_unchanged']:
            raise SystemExit(1)
