"""Keep one exact original execution set and indexes; no env, DB, cache or full app."""
from pathlib import Path
import gzip,hashlib,json,tarfile

REPO=Path('/home/python/Quote')
ROOT=Path(__file__).resolve().parent
RUN=REPO/'data/QuoteBak/company-profile-6gv-runtime-20261205'
PAIR=REPO/'data/QuoteBak/company-profile-6gv-pair-20261205'
LAST=REPO/'data/QuoteBak/company-profile-6gv-unused-controller-20261205'
B2=REPO/'data/QuoteBak/company-profile-6gv-b2-20261205'
OLD=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205'
OUT=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205/execution'


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(p):return json.loads(Path(p).read_text())
def save(p,d):
    with p.open('x') as f:json.dump(d,f,ensure_ascii=False,indent=2);f.write('\n')


assert (LAST/'receipts/dispatched.json').exists()
old_index=read(OLD/'execution/original-evidence-index.json')
old_record_hashes={Path(row['path']).name:row['sha256'] for row in old_index['files']
    if row['path'].startswith('output/company_profile_common_core.v1/') and '/checkpoints/' not in row['path']}
selected={}
def add(root,folder,prefix):
    path=root/folder
    for p in path.rglob('*') if path.is_dir() else [path]:
        if (not p.is_file() or p.is_symlink() or p.name.endswith('.lock')
            or any(mark in p.name for mark in ('.sqlite','.db','.wal','.shm'))):continue
        assert p.resolve().is_relative_to(root)
        name=prefix+'/'+str(p.relative_to(root))
        assert not any(x in name.split('/') for x in ('.env','db','cache','logs','tmp','app'))
        selected[name]=p
for folder in ['source','source-inputs','checkpoints/executions','checkpoints/http_tasks','output/company_profile_common_core.v1','receipts/http']:
    add(RUN,folder,'remaining13')
for filename in ['policy.json','contract.json','seal.json','runner.py','A-run-grant.json','A-card-clock.json','STOP',
    'receipts/network-preflight.json','receipts/run-started.json','receipts/stopped.json','receipts/dispatched.json','receipts/runtime-environment.json']:
    add(RUN,filename,'remaining13')
for folder in ['source','plans','upstream','receipts']:
    add(PAIR,folder,'pair')
for filename in ['seal.json','run_pair.py','A-card-clock.json','public-source-check.json']:
    add(PAIR,filename,'pair')
for name in ('jinhua','tielong'):
    root=B2/'plans'/name
    for folder in ('output/company_profile_common_core.v1','checkpoints/executions','checkpoints/workpaper'):
        add(root,folder,'saved-'+name)
    for filename in ('task-plan.planned.json','source-binding.json'):add(root,filename,'saved-'+name)
for filename in ['adapter.py','prepare.json','verify.json','checks.py','checks.json','result.md','result.json','A-run-grant.json','grant-request.json']:
    add(LAST,filename,'unused-five')
add(LAST,'receipts','unused-five')
reused=[]
for name,p in list(selected.items()):
    if '/output/company_profile_common_core.v1/' in name and '/checkpoints/' not in name and old_record_hashes.get(p.name)==sha(p):
        reused.append({'path':name,'sha256':sha(p),'authority':'prior GU original-execution.tar.gz/output/company_profile_common_core.v1/'+p.name})
        del selected[name]
archive=OUT/'original-execution.tar.gz'
index=[]
with archive.open('xb') as raw,gzip.GzipFile(fileobj=raw,mode='wb',mtime=0) as gz,tarfile.open(fileobj=gz,mode='w') as tar:
    for name,p in sorted(selected.items()):
        row={'path':name,'sha256':sha(p),'bytes':p.stat().st_size}
        index.append(row);tar.add(p,arcname=name,recursive=False)
with tarfile.open(archive,'r:gz') as tar:
    assert len(tar.getmembers())==len(index)
    for row in index:assert hashlib.sha256(tar.extractfile(row['path']).read()).hexdigest()==row['sha256']
save(OUT/'original-evidence-index.json',{'archive':archive.name,'sha256':sha(archive),'bytes':archive.stat().st_size,
    'files':index,'reused_prior_authority_records_not_duplicated':reused,
    'prior_authority':{'path':str(OLD/'execution'/old_index['archive']),'sha256':old_index['sha256']},
    'old_app_source_index':'remaining13/source/snapshot-files.json','new_app_only_delta':'engineering/fallback-fix/b4-only.patch',
    'excluded':'env/secrets/databases/cache/full PDF/full app/redundant intermediate exports and ordinary poll logs',
    'protected_failure_trace':'a-stop-source-binding.json and remaining-five/checks.json contain original exact terminal-error rows; no DB backup',
    'archived_files_hash_verified':True})
print(json.dumps({'authority_files':len(index),'reused_old_records':len(reused),'compressed_bytes':archive.stat().st_size}))
