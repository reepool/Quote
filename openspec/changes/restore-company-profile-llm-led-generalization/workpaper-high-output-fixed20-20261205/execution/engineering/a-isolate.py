"""Create this task's doc patch without staging any pre-existing dirty hunk."""
from pathlib import Path
import difflib
import hashlib
import json
import re
import subprocess

REPO=Path('/home/python/Quote')
ROOT=Path(__file__).resolve().parent
BASE=ROOT/'baseline'
raw=(BASE/'existing.diff').read_text()
sections={}
for part in raw.split('diff --git ')[1:]:
    heading,body=part.split('\n',1)
    sections[heading.split(' b/',1)[1]]=body


def original(path):
    lines=subprocess.check_output(['git','show','HEAD:'+path],cwd=REPO).decode().splitlines(True)
    patch=sections.get(path)
    if patch is None:return ''.join(lines)
    output=[]
    cursor=0
    chunk=patch.splitlines(True)
    i=0
    while i<len(chunk):
        match=re.match(r'@@ -(\d+)(?:,\d+)? \+\d+(?:,\d+)? @@',chunk[i])
        if not match:
            i+=1
            continue
        start=int(match[1])-1
        output.extend(lines[cursor:start])
        cursor=start
        i+=1
        while i<len(chunk) and not chunk[i].startswith('@@ '):
            line=chunk[i]
            if line.startswith((' ','-')):
                assert lines[cursor]==line[1:],(path,cursor)
                cursor+=1
            if line.startswith((' ','+')):output.append(line[1:])
            i+=1
    output.extend(lines[cursor:])
    return ''.join(output)


paths=['docs/development/company_profile_acceptance_program.md',
       'docs/development/company_profile_delivery_plan.md',
       'openspec/changes/restore-company-profile-llm-led-generalization/tasks.md',
       'openspec/changes/restore-company-profile-llm-led-generalization/proposal.md',
       'openspec/changes/restore-company-profile-llm-led-generalization/design.md']
patch=[]
proof=[]
for path in paths:
    before=original(path)
    saved=BASE/Path(path).name
    if path.endswith(('acceptance_program.md','delivery_plan.md','tasks.md')):
        assert before==saved.read_text(),path
    current=(REPO/path).read_text()
    # Proposal's existing first paragraph is dirty, so stage only our insertion
    # at the unchanged heading rather than depending on that paragraph as context.
    context=0 if path.endswith('/proposal.md') else 3
    diff=''.join(difflib.unified_diff(before.splitlines(True),current.splitlines(True),fromfile='a/'+path,tofile='b/'+path,n=context))
    if path.endswith('/proposal.md'):
        head=subprocess.check_output(['git','show','HEAD:'+path],cwd=REPO).decode()
        assert before.startswith('## Why\n\n'+head.split('\n\n',1)[0])
        own=current[len('## Why\n\n'):].removesuffix(before[len('## Why\n\n'):])
        assert own.startswith('2026-12-05 6.GU') and own.endswith('\n\n')
        # The existing dirty heading adds two lines absent from HEAD. Apply our
        # insertion at HEAD's actual beginning, leaving that heading unstaged.
        diff=''.join(difflib.unified_diff(head.splitlines(True),(own+head).splitlines(True),fromfile='a/'+path,tofile='b/'+path,n=0))
    assert diff.count('\n@@ ')==1,(path,'only this task current prefix may differ')
    patch.append(diff)
    proof.append({'path':path,'original_dirty_bytes_preserved_except_own_prefix':True,
                  'baseline_sha256':hashlib.sha256(before.encode()).hexdigest(),
                  'own_hunks':1})
(ROOT/'own-docs.patch').write_text(''.join(patch))
(ROOT/'isolation.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2)+'\n')
print('isolated',len(paths),'doc prefixes; pre-existing lower hunks excluded')
