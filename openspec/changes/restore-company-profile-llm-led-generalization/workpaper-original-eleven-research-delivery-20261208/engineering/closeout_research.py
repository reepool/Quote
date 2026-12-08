"""HG-only terminal closeout, never a task runner or a cleanup command.

Default `plan` is read-only. A may explicitly run deliver/archive after terminal.
--sources-json is a plain stock -> independent source output-root mapping.
No source decision, UseReview edit, model/API/host call or original-output write.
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
HG = Path(__file__).resolve().parent.parent
HE = CHANGE/'workpaper-conditional-cohort-execution-20261208'
HC = CHANGE/'workpaper-hosted-prospective20-20261207'
ROOT = Path('/home/python/Quote/data/QuoteBak/company-profile-6hc-b2-6hg-seal-jAQucVom')
NAMESPACE = 'company_profile_common_core.v1'
SAFE9 = ('603181.SH','920020.BJ','920029.BJ','000428.SZ','000507.SZ',
         '603598.SH','600368.SH','002707.SZ','601229.SH')
NEW11 = ('600787.SH','600919.SH','002797.SZ','000686.SZ','000027.SZ','000090.SZ',
         '600128.SH','000301.SZ','603197.SH','002028.SZ','920035.BJ')


def read(path):
    return json.loads(path.read_text())


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_once(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def terminal():
    group = read(ROOT/'group-terminal.json')
    if group['in_flight']:
        raise ValueError('HG still has inflight work; no closeout')
    host = Path(read(ROOT/'seal.json')['host_root'])
    if read(host/'group/terminal.json')['state'] != 'terminal':
        raise ValueError('original group host has not ended')
    return group, host


def sources(overrides):
    result = {c:HE/'delivery' for c in SAFE9}
    result.update({c:ROOT/'companies'/c/'output' for c in NEW11})
    if (not isinstance(overrides,dict) or set(overrides)-set(result)
        or any(not isinstance(v,str) or not Path(v).is_absolute() for v in overrides.values())):
        raise ValueError('source overrides must be explicit original20 stock -> absolute output-root paths')
    result.update({c:Path(v).resolve() for c,v in overrides.items()})
    return result


def check_safe_lineage(code, original, chosen):
    """An A-safe copy may alter UseReview only, never remove a reading/parent."""
    original = {r.work_id:r for r in original if r.report.instrument_id==code}
    chosen = {r.work_id:r for r in chosen if r.report.instrument_id==code}
    if not original or set(original)!=set(chosen):
        raise ValueError('A-safe source must preserve the complete original stock reading set: '+code)
    for work_id, record in chosen.items():
        before, after = original[work_id].model_dump(mode='json'), record.model_dump(mode='json')
        before.get('workpaper',{}).pop('use_review',None)
        after.get('workpaper',{}).pop('use_review',None)
        if before!=after:
            raise ValueError('A-safe source changed fields other than UseReview: '+work_id)
        identity = after.get('execution',{}).get('input_identity',{}).get('processing_identity',{})
        for kind in ('workpaper_review_recovery','workpaper_enrichment','independent_research_release'):
            link = identity.get(kind) or {}
            for key in ('base_work_id','current_seed_work_id','previous_root_work_id'):
                if link.get(key) and link[key] not in chosen:
                    raise ValueError('A-safe source has a missing parent: '+str(link[key]))


def private_native_inheritance(seal, parents):
    """Reuse exact HC native members; do not duplicate private cache packets."""
    inherited = {}
    for code, pin in seal['native'].items():
        path = Path(pin['artifact_path'])
        if not path.is_relative_to(ROOT):
            continue
        digest = pin['artifact_sha256']
        if path.is_symlink() or sha(path)!=digest or digest not in parents:
            raise ValueError('private native has no exact verified parent archive: '+code)
        inherited['runtime/'+str(path.relative_to(ROOT))] = parents[digest]
    return inherited


def deliver(overrides):
    group, _ = terminal()
    output = HG/'delivery'
    if output.exists():
        raise FileExistsError('isolated delivery exists; never overwrite it')
    mapping = sources(overrides)
    if any(output.is_relative_to(p) or p.is_relative_to(output) for p in mapping.values()):
        raise ValueError('delivery must be separate from all original/safe source roots')
    app = ROOT/'app'
    path = app/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/engineering/live_operator.py'
    spec = importlib.util.spec_from_file_location('hg_closeout_original_bootstrap',path)
    helper = importlib.util.module_from_spec(spec); spec.loader.exec_module(helper)
    helper.bootstrap(app,output)
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    writer = CompanyProfileResearchWriter(output)
    snapshots, source_files, expected, rows = {}, {}, {}, {}
    for code, source in mapping.items():
        reader, records = snapshots.setdefault(source,(CompanyProfileReadService(source),None))
        if records is None:
            records = reader._validated_snapshot()[0]
            snapshots[source] = (reader,records)
        if code in overrides:
            original_reader = CompanyProfileReadService(sources({})[code])
            check_safe_lineage(code, original_reader._validated_snapshot()[0], records)
            original_ids = [r['work_id'] for r in original_reader.research_profile(code)['readings']]
            chosen_ids = [r['work_id'] for r in reader.research_profile(code)['readings']]
            if chosen_ids!=original_ids:
                raise ValueError('A-safe source lost a readable parent/hash-linked reading: '+code)
        query = reader.query((code,))['profiles']
        if not query:
            if code in SAFE9 or code in overrides:
                raise ValueError('required safe source missing: '+code)
            rows[code] = dict(source=str(source), readable=False, original_status='no_readable_current_record')
            continue
        expected[code] = reader.research_profile(code)
        for record in records:
            if record.report.instrument_id != code:
                continue  # Shared HE delivery contains10 stocks: never import its old JS seed.
            if not isinstance(record,CompanyProfileRuntimeRecordV3):
                raise ValueError('HG delivery accepts actual workpaper records only')
            original = source/NAMESPACE/(record.work_id+'.json')
            source_files[str(original)] = sha(original)
            writer.persist(record)
        rows[code] = dict(source=str(source), readable=True,
            origin='A_independent_safe_source' if code in overrides else ('unchanged_HE_safe9' if code in SAFE9 else 'actual_HG_lineage'),
            current_work_id=expected[code]['latest_reading_work_id'])
    codes = tuple(expected)
    reader = CompanyProfileReadService(output)
    query = reader.query(codes)['profiles']
    exported = reader.export(codes,output/'export')
    fresh = CompanyProfileReadService(output)
    if query != exported['profiles'] or query != fresh.query(codes)['profiles']:
        raise ValueError('query/export/fresh differs')
    if {c:reader.research_profile(c) for c in codes} != expected:
        raise ValueError('assembled current lineage differs from its chosen source')
    if {p['instrument_id']:p for p in read(output/'export/annual_profiles.json')['profiles']} != expected:
        raise ValueError('annual export differs from chosen current readings')
    if any(sha(Path(p))!=digest for p,digest in source_files.items()):
        raise ValueError('chosen source changed during isolated delivery')
    manifest = dict(state='isolated_research_delivery_only',stock_sources=rows,source_files=source_files,
        A_source_overrides=overrides,HE_safe9=list(SAFE9),HG11=list(NEW11),
        original_HG_terminal=group,query_export_fresh_equal=True,source_annual_equal=True,
        no_HE_JS_seed_imported=True,quality_pass_claim=False,main_writes=0,old_scores_unchanged=True)
    write_once(output/'delivery-manifest.json',manifest)
    return dict(delivered=len(codes),manifest=str(output/'delivery-manifest.json'))


def archive():
    group, host = terminal()
    delivery = read(HG/'delivery/delivery-manifest.json')
    if any(sha(Path(p))!=digest for p,digest in delivery['source_files'].items()):
        raise ValueError('chosen delivery source changed; retain the exact reviewed source until archive')
    seal = read(ROOT/'seal.json')
    parents = [(HC/'execution/original-execution.tar.gz',read(HC/'execution/original-evidence-index.json'),'files'),
               (HE/'execution/original-execution-overlay.tar.gz',read(HE/'execution/original-evidence-index.json'),'original_sources')]
    by_hash, effective = {}, {}
    for bundle,index,key in parents:
        if sha(bundle)!=index['sha256']:
            raise ValueError('parent archive hash differs from original index')
        for item in index[key]:
            ref=dict(archive=str(bundle),member=item['path'],sha256=item['sha256'])
            by_hash[item['sha256']]=ref; effective[item['path']]=ref
    files, inherited, missing, projections = {}, {}, [], []
    inherited.update(private_native_inheritance(seal,by_hash))
    def add(name,path,inherit=False):
        if not path.is_file():
            missing.append(name); return
        if path.is_symlink() or path.suffix in {'.db','.pdf','.log'}:
            raise ValueError('unsafe archive member: '+str(path))
        digest=sha(path)
        if inherit and digest in by_hash:
            inherited[name]=by_hash[digest]
        else:files[name]=path
    for name,digest in seal['files'].items():
        member='app/'+name
        if sha(ROOT/member)!=digest:raise ValueError('executed source no longer matches sealed identity: '+name)
        if effective.get(member,{}).get('sha256')==digest:
            inherited[member]=effective[member]
        else:add(member,ROOT/member)
    for name in ('seal.json','approval.json','a-final-freeze.json','inspection.json','group-start.json','status.json','group-terminal.json'):
        add('runtime/'+name,ROOT/name)
    for folder in ('planned','inputs','admissions'):
        for p in (ROOT/folder).rglob('*.json'):add('runtime/'+str(p.relative_to(ROOT)),p,inherit=folder=='inputs')
    for code in NEW11:
        base=ROOT/'companies'/code
        for p in base.glob('*.json'):add('runtime/companies/'+code+'/'+p.name,p)
        for p in (base/'checkpoints/executions').rglob('*.json'):
            if 'receipts' in p.parts and ('headers' in read(p) or 'headers' in read(p).get('request',{})):
                raise ValueError('unexpected credential headers in saved wire')
            add('runtime/'+str(p.relative_to(ROOT)),p)  # New raw requests/responses/budgets stay exact, even failures.
        for p in (base/'output'/NAMESPACE).glob('*.json'):add('runtime/'+str(p.relative_to(ROOT)),p,inherit=True)
        for p in (base/'output'/NAMESPACE/'checkpoints').glob('*.json'):
            c=read(p);projections.append(dict(path=str(p),sha256=sha(p),work_id=c['work_id'],report=c['report'],
                input_identity=c.get('execution',{}).get('input_identity'),saved_page_count=len(c.get('pages',[])),
                reading_scope=(c.get('workpaper_packet') or {}).get('reading_scope')))
    for code in ('group',*NEW11):
        if code!='group' and not (ROOT/'admissions'/(code+'.json')).exists():continue
        for name in ('run.json','submission.json','started.json','terminal.json','command.json'):
            add('host/'+code+'/'+name,host/code/name)
        for p in (host/code).glob('*stop*.json'):add('host/'+code+'/'+p.name,p)
    for code,source in delivery['A_source_overrides'].items():
        for p in (Path(source)/NAMESPACE).glob('*.json'):
            if read(p).get('report',{}).get('instrument_id')==code:add('A-safe/'+code+'/'+p.name,p,inherit=True)
    for p in ROOT.glob('*'):
        if p.is_file() and ('STOP' in p.name or p.name=='BLOCK_SENDS'):add('runtime/'+p.name,p)
    add('delivery/delivery-manifest.json',HG/'delivery/delivery-manifest.json')
    add('operator/closeout_research.py',Path(__file__).resolve())
    out=HG/'execution';bundle=out/'original-execution-overlay.tar.gz';index_path=out/'original-evidence-index.json'
    if bundle.exists() or index_path.exists():raise FileExistsError('one HG original archive only; never overwrite')
    entries=[dict(path=n,bytes=p.stat().st_size,sha256=sha(p)) for n,p in sorted(files.items())]
    out.mkdir(parents=True,exist_ok=True)
    with tarfile.open(bundle,'x:gz') as target:
        for item in entries:target.add(files[item['path']],arcname=item['path'],recursive=False)
    with tarfile.open(bundle,'r:gz') as check:
        for item in entries:
            if hashlib.sha256(check.extractfile(item['path']).read()).hexdigest()!=item['sha256'] or sha(files[item['path']])!=item['sha256']:
                raise ValueError('archive/source bytes changed')
    metadata=dict(archive=str(bundle),sha256=sha(bundle),files=entries,inherited_originals=inherited,
        source_parents=[dict(archive=str(p),sha256=sha(p)) for p,_,_ in parents],
        checkpoint_scope_projections=projections,missing_original_files=missing,
        external_source_pins=seal['source_bindings'],native_pins=seal['native'],
        raw_receipt_entries=sum('/receipts/' in x['path'] for x in entries),
        request_receipts_without_response=[n for n,p in files.items() if '/receipts/' in n and 'response' not in read(p)],
        omissions='No DB/PDF/log bulk/full native/full checkpoints/second302 snapshot. No missing responses fabricated.',cleanup_performed=False)
    write_once(index_path,metadata)
    return dict(archive=str(bundle),index=str(index_path),files=len(entries),inherited=len(inherited))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=('plan','deliver','archive'),nargs='?',default='plan')
    parser.add_argument('--sources-json',type=Path,help='A independent UseReview-safe stock -> output-root overrides')
    args=parser.parse_args()
    if args.action=='archive' and args.sources_json:
        parser.error('archive uses the chosen delivery manifest, not a new source override')
    overrides=read(args.sources_json) if args.sources_json else {}
    if args.action=='plan':
        result=dict(state='read_only_plan_no_execution',stock_sources={c:str(p) for c,p in sources(overrides).items()},
            delivery=str(HG/'delivery'),archive=str(HG/'execution/original-execution-overlay.tar.gz'),
            terminal_required_for_writes=True,no_models_hosts_cleanup=True)
    else:
        sys.addaudithook(lambda event,_args: (_ for _ in ()).throw(PermissionError('offline closeout'))
            if event in {'socket.getaddrinfo','socket.connect','socket.connect_ex','socket.sendto','subprocess.Popen','os.system','os.posix_spawn'} else None)
        result=deliver(overrides) if args.action=='deliver' else archive()
    print(json.dumps(result,ensure_ascii=False))
