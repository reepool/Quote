"""Prepare only public source bindings for the two saved-review continuations."""
from pathlib import Path
import hashlib,json,tarfile

REPO=Path('/home/python/Quote')
OLD=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205'
ROOT=REPO/'data/QuoteBak/company-profile-6gv-pair-20261205'
CODES=('920015.BJ','600125.SH')


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def save(p,value):
    p.parent.mkdir(parents=True,exist_ok=True)
    with p.open('x') as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')


index=json.loads((OLD/'execution/original-evidence-index.json').read_text())
archive=OLD/'execution'/index['archive']
assert sha(archive)==index['sha256']
with tarfile.open(archive,'r:gz') as tar:
    assets=json.load(tar.extractfile('source/assets.json'))
    cache=json.load(tar.extractfile('source/cache-index.json'))['assets']
for c in CODES:
    assert sha(assets[c]['path'])==assets[c]['content_hash']==cache[c]['content_hash']
    assert sha(cache[c]['artifact_path'])==cache[c]['artifact_sha256']
ROOT.mkdir()
save(ROOT/'source/assets.json',{c:assets[c] for c in CODES})
save(ROOT/'source/cache-index.json',{'assets':{c:cache[c] for c in CODES}})
save(ROOT/'source/cohort.json',{'order':list(CODES),'knowledge_cutoff':'2026-11-25'})
save(ROOT/'public-source-check.json',{'codes':list(CODES),'pdf_and_cache_hashes_verified':True,
    'original_archive_sha256':index['sha256'],'new_calls':0,'no_new_selection_extraction_or_initial_review':True})
print('pair official PDF/native bindings ready, no calls')
