"""Retain one exact HB execution archive and actual API/human handoff, no DB/PDF/secrets."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import tarfile


REPO=Path('/home/python/Quote')
ROOT=REPO/'data/QuoteBak/company-profile-6hb-b1-ready-dz5PQm'
HERE=Path(__file__).resolve().parent
HOSTS={
    '002020.SZ':REPO/'data/QuoteBak/company-profile-6hb-b2-live-002020-iPIh1T/run',
    '603040.SH':REPO/'data/QuoteBak/company-profile-6hb-b2-live-603040-tEWAOJ/run',
}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    archive=HERE/'original-execution.tar.gz'
    index_path=HERE/'original-evidence-index.json'
    if archive.exists() or index_path.exists():
        raise ValueError('authority archive already exists; never overwrite')
    inputs={}
    for p in (ROOT/'frozen_app').rglob('*'):
        if p.is_file(): inputs[str(p.relative_to(ROOT))]=p
    for name in ('seal.json','authority.json','group-start.json','inspection.json'):
        inputs[name]=ROOT/name
    for name in ('authorized','planned','results','preflight'):
        for p in (ROOT/name).rglob('*.json'):inputs[str(p.relative_to(ROOT))]=p
    original_records={}
    manifest=json.loads((HERE.parent/'engineering/seed-manifest.json').read_text())
    for code,host in HOSTS.items():
        terminal=json.loads((host/'terminal.json').read_text())
        assert terminal['state']=='terminal' and terminal['result']=='normal'
        for p in host.glob('*.json'):inputs[f'host/{code}/{p.name}']=p
        base=ROOT/'live'/code
        for p in (base/'checkpoints/executions').rglob('*.json'):inputs[str(p.relative_to(ROOT))]=p
        namespace=base/'output/company_profile_common_core.v1'
        old=manifest['records'][code]['original_work_id']
        original_records[code]=dict(archive='../../workpaper-v19-prospective20-20261207/execution/original-execution.tar.gz',
            member=manifest['records'][code]['record_member'],reason='Unchanged original seed remains in GZ authority; not copied again here.')
        for p in namespace.glob('*.json'):
            if p.stem!=old:inputs[str(p.relative_to(ROOT))]=p
    # Checkpoint source/seed and original author bytes remain hash-bound in GZ.
    # New successor record + exact new wire/ledger are sufficient to reproduce
    # the actual reading; repeated runtime checkpoint and DB are not retained.
    files=[]
    with tarfile.open(archive,'w:gz') as output:
        for name,p in sorted(inputs.items()):
            assert p.is_file() and not p.is_symlink() and p.suffix not in ('.db','.pdf')
            output.add(p,arcname=name,recursive=False)
            files.append(dict(path=name,bytes=p.stat().st_size,sha256=sha(p)))
    expected={f['path']:f['sha256'] for f in files}
    with tarfile.open(archive) as check:
        assert len(check.getmembers())==len(files)
        for member in check:
            assert hashlib.sha256(check.extractfile(member).read()).hexdigest()==expected[member.name]
    handoff={}
    for code in HOSTS:
        target=HERE/'research'/code
        target.mkdir(parents=True,exist_ok=False)
        source=ROOT/'read-verification'/code/'exports'
        for original,new in (('annual_profiles.json','annual-profile.json'),('annual_profiles.md','annual-profile.md')):
            shutil.copy2(source/original,target/new)
        handoff[code]={p.name:sha(p) for p in target.iterdir() if p.is_file()}
    index=dict(archive=archive.name,sha256=sha(archive),bytes=archive.stat().st_size,
        files=files,all_archived_hashes_verified=True,old_input_references=original_records,
        handoff=handoff,no_database_PDF_credentials_or_full_checkpoint_duplicates=True,
        policy='One new execution authority; unchanged originals remain in GZ. Native read projection proof is separately persisted. Handoff annual JSON/Markdown is exact actual read/export, not rewritten facts.')
    with index_path.open('x',encoding='utf-8') as stream:
        json.dump(index,stream,ensure_ascii=False,indent=2)
        stream.write('\n')
    print(json.dumps(dict(archive=str(archive),sha256=index['sha256'],files=len(files),bytes=index['bytes'],handoff=handoff)))


if __name__=='__main__':main()
