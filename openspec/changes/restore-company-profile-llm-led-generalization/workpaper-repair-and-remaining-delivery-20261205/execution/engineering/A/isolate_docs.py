"""Build only this card's doc deltas against the start baseline, not other edits."""
from pathlib import Path
import difflib,hashlib,json,subprocess

REPO=Path('/home/python/Quote')
ROOT=Path(__file__).resolve().parent
BASE=ROOT/'baseline'
mapping={
 'docs/development/company_profile_acceptance_program.md':'company_profile_acceptance_program.md',
 'docs/development/company_profile_delivery_plan.md':'company_profile_delivery_plan.md',
 'openspec/changes/restore-company-profile-llm-led-generalization/tasks.md':'tasks.md',
 'openspec/changes/restore-company-profile-llm-led-generalization/design.md':'design.md'}
patch=[];proof=[]
for name,base in mapping.items():
    before=(BASE/base).read_text();after=(REPO/name).read_text()
    # Own changes all precede the original GU task/status/context. Other team's
    # pre-existing lower hunks must remain byte-identical to the start baseline.
    markers={
        'company_profile_acceptance_program.md':'2026-12-05 [6.GU按预设止损完成评估',
        'company_profile_delivery_plan.md':'2026-12-05 [6.GU执行及收口已完成',
        'tasks.md':'### 6.GU 高输出通用版本',
        'design.md':'### 6.GU unique existing fact identity'}
    marker=markers[base]
    assert marker in before and marker in after
    assert before[before.index(marker):]==after[after.index(marker):],name
    diff=''.join(difflib.unified_diff(before.splitlines(True),after.splitlines(True),fromfile='a/'+name,tofile='b/'+name))
    assert diff.count('\n@@ ')==1,(name,'unexpected lower hunk')
    patch.append(diff);proof.append({'path':name,'baseline_sha256':hashlib.sha256(before.encode()).hexdigest(),
        'unrelated_lower_baseline_preserved':True,'own_hunks':1})
(ROOT/'own-docs.patch').write_text(''.join(patch))
(ROOT/'doc-isolation.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2)+'\n')
print('four owned current-prefix hunks isolated from existing dirty lower changes')
