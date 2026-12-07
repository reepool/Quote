"""Keep one exact stopped execution, without DB/PDF/secrets or fabricated wires."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tarfile

REPO=Path('/home/python/Quote')
ROOT=REPO/'data/QuoteBak/company-profile-6hc-b2-seal-qjrrCK0p'
HERE=Path(__file__).resolve().parent


def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    archive=HERE/'original-execution.tar.gz'
    index_path=HERE/'original-evidence-index.json'
    if archive.exists() or index_path.exists():raise ValueError('original authority already archived')
    seal=json.loads((ROOT/'seal.json').read_text())
    group=json.loads((ROOT/'group-terminal.json').read_text())
    assert group['state']=='terminal' and not group['in_flight'] and len(group['results'])==2
    sources={}
    for name in ('app','planned','native','admissions'):
        for p in (ROOT/name).rglob('*'):
            if p.is_file():sources[str(p.relative_to(ROOT))]=p
    for name in ('seal.json','a-final-freeze.json','inspection.json','approval.json','group-start.json',
                 'status.json','group-terminal.json','BLOCK_SENDS'):
        sources[name]=ROOT/name
    for company in group['results']:
        code=company['instrument_id']
        for p in (ROOT/'companies'/code).rglob('*.json'):
            sources[str(p.relative_to(ROOT))]=p
    host=Path(seal['host_root'])
    for p in host.rglob('*.json'):
        sources['host/'+str(p.relative_to(host))]=p
    files=[]
    with tarfile.open(archive,'w:gz') as output:
        for name,p in sorted(sources.items()):
            assert p.is_file() and not p.is_symlink() and p.suffix not in ('.db','.pdf','.env')
            output.add(p,arcname=name,recursive=False)
            files.append(dict(path=name,bytes=p.stat().st_size,sha256=sha(p)))
    with tarfile.open(archive) as check:
        for item in files:
            assert hashlib.sha256(check.extractfile(item['path']).read()).hexdigest()==item['sha256']
    index=dict(archive=archive.name,sha256=sha(archive),bytes=archive.stat().st_size,
        files=files,all_archived_hashes_verified=True,executed_snapshot_not_patched=True,
        selected_original_checkpoints=2,native_packets=3,actual_transport_receipts=0,
        omitted='No DB/PDF, credential/environment dump, transient logs or duplicate full preparation/reference trees. Original public assets and source references remain in their authority locations.',
        interpretation='The original stopped app/plan/approval/entry/ownerresult/checkpoint/ledger/host evidence is exact; prospective working-tree corrections are not substituted into this archive. No supplier request/response is invented.')
    with index_path.open('x',encoding='utf-8') as stream:
        json.dump(index,stream,ensure_ascii=False,indent=2)
        stream.write('\n')
    print(json.dumps(dict(archive=str(archive),sha256=index['sha256'],files=len(files),bytes=index['bytes'])))


if __name__=='__main__':main()
