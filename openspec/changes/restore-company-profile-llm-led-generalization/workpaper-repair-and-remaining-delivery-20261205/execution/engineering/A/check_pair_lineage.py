"""Check the original independent enrichment survives merged saved-review successors."""
from pathlib import Path
import hashlib,json,logging,os,shutil,sys,types

REPO=Path('/home/python/Quote')
ROOT=Path(__file__).resolve().parent
APP=REPO/'data/QuoteBak/company-profile-6gv-runtime-20261205/app'
OLD=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205/execution/delivery/records'
MERGED=ROOT/'pair-lineage-probe'
sys.dont_write_bytecode=True
def guard(event,args):
    if event in {'socket.connect','socket.getaddrinfo','sqlite3.connect','subprocess.Popen','os.system'}:
        raise PermissionError('local lineage check forbids network, DB and subprocess')
sys.addaudithook(guard)
for name in ('research','research.company_profile','utils'):
    m=types.ModuleType(name);m.__path__=[str(APP.joinpath(*name.split('.')))];sys.modules[name]=m
sys.modules['utils'].date_utils_logger=logging.getLogger('gv-lineage')
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import CompanyProfileResearchWriter,CompanyProfileRuntimeRecordV3


def read(p):return json.loads(p.read_text())
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
originals={}
writer=CompanyProfileResearchWriter(MERGED)
for path in OLD.glob('bp-work-*.json'):
    d=read(path)
    if d['report']['instrument_id'] in {'600125.SH','920015.BJ'}:
        originals[str(path)]=sha(path)
        writer.persist(CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text()))
before=CompanyProfileReadService(MERGED).research_profile('600125.SH')
visible=lambda p:{(x['reading_work_id'],x['fact_id']):x['fact'] for x in p['facts'] if x.get('fact')}
child='bp-work-d74e4b149933b7e7f87e792e'
old_child={k:v for k,v in visible(before).items() if k[0]==child}
assert old_child
for name in ('jinhua','tielong'):
    source=REPO/'data/QuoteBak/company-profile-6gv-b2-20261205/plans'/name/'output/company_profile_common_core.v1'
    for path in source.glob('bp-work-*.json'):
        if not (MERGED/'company_profile_common_core.v1'/path.name).exists():
            writer.persist(CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text()))
after=CompanyProfileReadService(MERGED).research_profile('600125.SH')
new_child={k:v for k,v in visible(after).items() if k[0]==child}
assert old_child==new_child,'independent original enrichment was lost or changed'
assert all(sha(Path(p))==h for p,h in originals.items())
out=dict(original_enrichment_work_id=child,original_visible_child_facts=len(old_child),
    after_visible_child_facts=len(new_child),unchanged=True,readings=len(after['readings']),
    total_current_visible=len(visible(after)),models_or_network=0,main_writes=0)
(ROOT/'pair-lineage.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(out))
