"""HG-specific planned inputs; original writer/reader and hosted_run seal only.

No supplier client, credentials, authorization creator or business execution.
Only three native packets and the two required saved inputs are restored.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import sys
import tarfile
from pathlib import Path

REPO = Path('/home/python/Quote')
CHANGE = REPO/'openspec/changes/restore-company-profile-llm-led-generalization'
HC = CHANGE/'workpaper-hosted-prospective20-20261207'
HE = CHANGE/'workpaper-conditional-cohort-execution-20261208'
HERE = Path(__file__).resolve().parent
HG = HERE.parent
sys.path.insert(0, str(HC/'engineering'))
import hosted_run as run
from prepare import BUDGET, environment, identities, offline, read, sha


def put(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2)+'\n')
    path.chmod(0o600)
    return dict(path=str(path), sha256=sha(path))


def restore(archive, rows, member, target):
    row = next(r for r in rows if r['path'] == member)
    with tarfile.open(archive, 'r:gz') as bundle:
        item = bundle.getmember(member)
        if not item.isfile():
            raise ValueError('only exact regular archived evidence may be restored')
        data = bundle.extractfile(item).read()
    if hashlib.sha256(data).hexdigest() != row['sha256']:
        raise ValueError('archived evidence differs from its original index')
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if target.exists() and target.read_bytes() != data:
        raise ValueError('refuse replacing a different restored input')
    target.write_bytes(data)
    target.chmod(0o600)
    return dict(path=str(target), sha256=sha(target))


def bootstrap(root):
    path = REPO/run.GZ_REL/'live_operator.py'
    spec = importlib.util.spec_from_file_location('hg_original_bootstrap', path)
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    helper.bootstrap(REPO, root)
    return helper


def prepare(root):
    root = run.private_root(root)
    if any((root/name).exists() for name in ('seal.json', 'approval.json', 'group-start.json')):
        raise ValueError('prepare only a fresh, unsealed and unapproved research root')
    bootstrap(root)
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.task_entry import CompanyProfileTaskPlan, _validate_route_snapshot
    from utils.llm.models import LlmConfig

    old_cohort = read(HC/'source/cohort.json')
    companies = {c['instrument_id']:c for c in old_cohort['companies']}
    cohort = dict(order=run.RESEARCH_ORDER, companies=[companies[c] for c in run.RESEARCH_ORDER],
                  original_cohort_sha256=sha(HC/'source/cohort.json'), knowledge_cutoff='2026-12-07')
    cohort_ref = put(HERE/'cohort.json', cohort)
    base = read(HC/'execution/original-evidence-index.json')
    overlay = read(HE/'execution/original-evidence-index.json')
    cache = read(HC/'source/cache-index.json')
    assets = {c:dict(cache['assets'][c]) for c in run.RESEARCH_ORDER}
    for code in ('603197.SH', '002028.SZ', '920035.BJ'):
        ref = restore(HC/'execution/original-execution.tar.gz', base['files'],
            'native/'+code+'.json.gz', root/'native'/(code+'.json.gz'))
        if ref['sha256'] != assets[code]['artifact_sha256']:
            raise ValueError('restored native differs from original source cache index')
        assets[code].update(artifact_path=ref['path'], sealed_path=ref['path'])
    put(HERE/'cache-index.json', dict(input_cohort_sha256=cohort_ref['sha256'], assets=assets,
                                     original_cache_index_sha256=sha(HC/'source/cache-index.json')))
    inputs = {}
    def saved(code, suffix, member):
        ref = restore(HE/'execution/original-execution-overlay.tar.gz', overlay['original_sources'],
                      member, root/'inputs'/code/suffix)
        inputs[ref['path']] = ref['sha256']
        return ref
    code = '600787.SH'
    frozen_plan = saved(code, 'original-HE-author-plan.evidence.json', f'runtime/companies/{code}/first-run.json')
    selection = saved(code, 'selection-receipt.json', f'runtime/companies/{code}/execution/receipts/001.json')
    ledger = saved(code, 'original-ledger.json', f'runtime/companies/{code}/execution/budget.json')
    context = next(x for x in overlay['checkpoint_scope_projections'] if x['report']['instrument_id'] == code)
    context_ref = put(root/'inputs'/code/'original-input-context.json', context)
    inputs[context_ref['path']] = context_ref['sha256']
    descriptor = put(root/'inputs'/code/'source-descriptor.json', dict(
        schema_version='company_profile_saved_selection_source.v1',
        report=run.expected_wire_report(companies[code]), source_pdf_path=companies[code]['source_pdf'],
        native_cache=dict(path=assets[code]['artifact_path'], sha256=assets[code]['artifact_sha256']),
        frozen_plan=frozen_plan, source_context=context_ref))
    inputs[descriptor['path']] = descriptor['sha256']
    code = '600919.SH'
    pending = saved(code, 'original-pending-record.json',
        f'runtime/companies/{code}/output/company_profile_common_core.v1/bp-work-1288ff6c6229f158f1c63389.json')
    record = CompanyProfileRuntimeRecordV3.model_validate_json(Path(pending['path']).read_text())
    out = root/'companies'/code/'output'
    target = CompanyProfileResearchWriter(out).persist(record)
    if sha(target) != pending['sha256']:
        raise ValueError('original writer changed the saved pending record bytes')
    inputs[str(target)] = sha(target)
    Path(pending['path']).unlink()  # Same archived bytes now owned by the original writer, no duplicate seed.
    del inputs[pending['path']]
    reader = CompanyProfileReadService(out)
    review = reader.plan_review_recovery(code, request_id='6hg-source-review-600919.SH', reading_work_id=record.work_id)
    config = LlmConfig.from_mapping(read(REPO/'config/13_llm.json')['llm'])
    rows = []
    for code in run.RESEARCH_ORDER:
        plan = read(HC/'engineering/plans'/f'{code}.planned.json')
        plan.update(run_id='6hg-'+code, output_root=str(root/'companies'/code/'output'),
                    checkpoint_root=str(root/'companies'/code/'checkpoints'),
                    authorization_status='planned', approval_reference='', budget=BUDGET)
        if code == '600787.SH':
            plan['saved_selection'] = dict(source_descriptor=descriptor, selection_receipt=selection,
                                            ledger=ledger, selection_sequence=1)
        elif code == '600919.SH':
            plan.update(action='review_batch', review_plans=[review])
        typed = CompanyProfileTaskPlan.model_validate_json(json.dumps(plan))
        for route in (typed.extract, typed.review):
            _validate_route_snapshot(config, route)
        path = HERE/'plans'/f'{code}.planned.json'
        ref = put(path, typed.model_dump(mode='json'))
        rows.append(dict(instrument_id=code, path=str(path.relative_to(HERE)), sha256=ref['sha256']))
    put(HERE/'plans-index.json', dict(cohort_sha256=cohort_ref['sha256'], plans=rows, input_files=inputs,
        root=str(root), scope=run.RESEARCH_SCOPE, authorized_bindings_created=0))
    return dict(state='eleven_planned_inputs', root=str(root), plans=len(rows),
        native_restored=3, original_JS_work_id=record.work_id, supplier_calls=0,
        new_authorized_plans=0, historical_author_plan_evidence_only=frozen_plan['path'])


def freeze(root):
    root = run.private_root(root)
    if read(HERE/'plans-index.json')['root'] != str(root):
        raise ValueError('planned root differs')
    path = HERE/'prospective-manifest.json'
    put(path, dict(state='proposed', scope=run.RESEARCH_SCOPE, files=identities(),
        cohort_file=str(HERE/'cohort.json'), cohort_sha256=sha(HERE/'cohort.json'),
        plans_index_file=str(HERE/'plans-index.json'), plans_index_sha256=sha(HERE/'plans-index.json'),
        cache_index_file=str(HERE/'cache-index.json'), cache_index_sha256=sha(HERE/'cache-index.json'),
        reference_freeze_sha256=sha(HC/'reference-freeze.json'),
        operator_bindings={str(HG/name):sha(HG/name) for name in ('reference-reuse.json', 'human-scope-approval.json')}))
    return run.seal(root, manifest_file=path)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'freeze'))
    parser.add_argument('--root', type=Path, required=True)
    args = parser.parse_args()
    environment()
    sys.addaudithook(offline)
    print(json.dumps(prepare(args.root) if args.action == 'prepare' else freeze(args.root), ensure_ascii=False))
