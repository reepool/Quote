"""HI-only planned materialization and one original operator seal/inspect.

No authority, task/host/client start, probes, DB/PDF/full-native copies or main
writes. B1 templates are read-only; only paths in B2's own copies are replaced.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO = Path('/home/python/Quote')
CHANGE = REPO/'openspec/changes/restore-company-profile-llm-led-generalization'
HI = CHANGE/'workpaper-semantic-policy-four-validation-20261208'
B1 = HI/'engineering/b1'
HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(CHANGE/'workpaper-original-eleven-research-delivery-20261208/engineering'))
from prepare_research import bootstrap, put
import hosted_run as run
from prepare import environment, identities, offline, read, sha


def prepare(root):
    root = run.private_root(root)
    if any((root/name).exists() for name in ('seal.json','approval.json','group-start.json')):
        raise ValueError('HI preparation requires fresh unsealed/unapproved input root')
    bootstrap(root)
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.task_entry import CompanyProfileTaskPlan, _validate_route_snapshot
    from utils.llm.models import LlmConfig
    index, parents = read(B1/'plans-index.json'), read(B1/'parents-index.json')
    if index['order'] != list(run.SEMANTIC_ACTIONS):
        raise ValueError('B1 four-stock order differs')
    cohort = read(B1/'cohort.json')
    cohort_ref = put(HERE/'cohort.json',cohort)
    cache = read(B1/'cache-index.json')
    native = root/'native/603197.SH.json.gz'
    if sha(native) != cache['assets']['603197.SH']['artifact_sha256']:
        raise ValueError('unique private native differs from original cache hash')
    cache['assets']['603197.SH'].update(artifact_path=str(native),sealed_path=str(native))
    cache['input_cohort_sha256'] = cohort_ref['sha256']
    put(HERE/'cache-index.json',cache)
    inputs = {str(native):sha(native)}
    records = 0
    rows = []
    config = LlmConfig.from_mapping(read(REPO/'config/13_llm.json')['llm'])
    for item in index['plans']:
        code = item['instrument_id']
        writer = CompanyProfileResearchWriter(root/'companies'/code/'output')
        for record in parents['stocks'][code]['records']:
            source = Path(record['path'])
            if sha(source) != record['sha256']:
                raise ValueError('B1 saved lineage input changed')
            value = CompanyProfileRuntimeRecordV3.model_validate_json(source.read_text())
            if value.report.instrument_id != code:
                raise ValueError('saved record outside its exact stock')
            path = writer.persist(value)
            if sha(path) != record['sha256']:
                raise ValueError('original writer changed saved source bytes')
            inputs[str(path)] = sha(path)
            records += 1
        template = B1/item['path']
        if sha(template) != item['sha256']:
            raise ValueError('B1 typed plan hash changed')
        plan = read(template)
        plan.update(output_root=str(root/'companies'/code/'output'),
                    checkpoint_root=str(root/'companies'/code/'checkpoints'))
        typed = CompanyProfileTaskPlan.model_validate_json(json.dumps(plan))
        run.semantic_plan(code,typed.model_dump(mode='json'))
        if typed.authorization_status != 'planned' or typed.approval_reference:
            raise ValueError('only B1 planned templates are allowed')
        for route in (typed.extract,typed.review):_validate_route_snapshot(config,route)
        ref = put(HERE/'plans'/f'{code}.planned.json',typed.model_dump(mode='json'))
        rows.append(dict(instrument_id=code,path=str(Path(ref['path']).relative_to(HERE)),
                         sha256=ref['sha256'],B1_template_sha256=item['sha256']))
    put(HERE/'plans-index.json',dict(scope=run.SEMANTIC_SCOPE,root=str(root),
        cohort_sha256=cohort_ref['sha256'],plans=rows,input_files=inputs,authorized_bindings_created=0))
    return dict(state='four_planned_materialized',root=str(root),records=records,
                private_native_copies=1,new_authority=0,new_tasks=0)


def freeze(root):
    if read(HERE/'plans-index.json')['root'] != str(root):
        raise ValueError('planned root differs')
    reference = HI/'a-reference-freeze.json'
    parent_index = read(CHANGE/'workpaper-original-eleven-research-delivery-20261208/execution/original-evidence-index.json')
    archives = {parent_index['archive']:parent_index['sha256'],
                **{p['archive']:p['sha256'] for p in parent_index['source_parents']}}
    inherited = dict(parent_index['inherited_originals'])
    by_hash = {p['sha256']:dict(archive=parent_index['archive'],member=p['path'],sha256=p['sha256'])
               for p in parent_index['files']}
    by_hash.update({p['sha256']:p for p in inherited.values()})
    stocks = {}
    for code, stock in read(B1/'parents-index.json')['stocks'].items():
        records = []
        for record in stock['records']:
            if sha(root/record['runtime_relative_path']) != record['sha256']:
                raise ValueError('unique runtime parent differs from original hash')
            origin = dict(by_hash[record['sha256']])
            origin['archive_sha256'] = archives[origin['archive']]
            records.append(dict(work_id=record['work_id'],sha256=record['sha256'],
                runtime_relative_path=record['runtime_relative_path'],original=origin))
        stocks[code] = dict(reading_work_id=stock['reading_work_id'],records=records)
    recovery = put(HERE/'parents-recovery.json',dict(stocks=stocks,
        private_native=dict(runtime_relative_path='native/603197.SH.json.gz',
            sha256=sha(root/'native/603197.SH.json.gz'),
            archive=str(CHANGE/'workpaper-hosted-prospective20-20261207/execution/original-execution.tar.gz'),
            archive_sha256=archives[str(CHANGE/'workpaper-hosted-prospective20-20261207/execution/original-execution.tar.gz')],
            member='native/603197.SH.json.gz'),
        B1_metadata_hashes={name:sha(B1/name) for name in
            ('plans-index.json','parents-index.json','cache-index.json','cohort.json','verification.json')}))
    manifest = HERE/'prospective-manifest.json'
    put(manifest,dict(state='proposed',scope=run.SEMANTIC_SCOPE,files=identities(),
        cohort_file=str(HERE/'cohort.json'),cohort_sha256=sha(HERE/'cohort.json'),
        cache_index_file=str(HERE/'cache-index.json'),cache_index_sha256=sha(HERE/'cache-index.json'),
        plans_index_file=str(HERE/'plans-index.json'),plans_index_sha256=sha(HERE/'plans-index.json'),
        reference_freeze_file=str(reference),reference_freeze_sha256=sha(reference),
        reference_files={str(reference):sha(reference)},
        operator_bindings={recovery['path']:recovery['sha256']}))
    return run.seal(root,manifest_file=manifest)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=('prepare','freeze'))
    parser.add_argument('--root',type=Path,required=True)
    args=parser.parse_args();environment();sys.addaudithook(offline)
    print(json.dumps(prepare(args.root) if args.action=='prepare' else freeze(args.root),ensure_ascii=False))
