"""920015.BJ saved-response binding diagnosis only; never calls a task/provider.

Execute the frozen binding statements through contract status, before `if targets`.
Import only the frozen pure models/workpaper/source-request modules under a private
package; no application initializer, writer, database, runtime or gateway is run.
The candidate branch exists only in the compiled AST in this diagnostic process.
"""
from __future__ import annotations

import ast
import copy
import hashlib
import importlib.util
import json
import os
import sys
import types
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent
EXPECTED_ROOT = Path('/home/python/Quote/data/QuoteBak/company-profile-6gu-live-b-diagnosis-20261205')
RUNTIME = Path('/home/python/Quote/data/QuoteBak/company-profile-6gu-b2-runtime-20261205')
TASK_ID = 'profile-http-889d13e9688765a41cb2e69a428322b5'
SEED_ID = 'bp-work-d006c662cf17d2b7ce1fee11'
REVIEW_ID = 'bp-work-7a247da9ea5b29709a7afa4f'
MODULES = RUNTIME / 'app/research/company_profile'
EXECUTION = RUNTIME / 'checkpoints/executions' / TASK_ID
OUTPUT = RUNTIME / 'output/company_profile_common_core.v1'
assert ROOT == EXPECTED_ROOT
assert all(os.environ.get(k) == '/home/python/Quote/data/QuoteBak'
           for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
sys.dont_write_bytecode = True


def forbid_external_side_effects(event, args):
    """Enforce this one read-only experiment's write/network/process boundary."""
    if event in {'socket.connect', 'socket.connect_ex', 'socket.getaddrinfo',
                 'subprocess.Popen', 'os.system', 'os.fork', 'os.posix_spawn'}:
        raise RuntimeError(f'offline diagnostic forbids {event}')
    if event == 'open':
        path, mode, flags = args
        writing = (isinstance(mode, str) and any(c in mode for c in 'wax+')) or (
            isinstance(flags, int) and flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC))
        if writing and (not isinstance(path, (str, bytes, os.PathLike))
                        or not Path(os.fsdecode(path)).resolve().is_relative_to(ROOT)):
            raise RuntimeError(f'diagnostic write outside root: {path}')


sys.addaudithook(forbid_external_side_effects)


def read_json(path):
    return json.loads(path.read_text())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


protected = [MODULES / (n + '.py') for n in
             ('models', 'workpaper', 'workpaper_review', 'workpaper_source_requests', 'workpaper_llm')]
protected += [OUTPUT / (SEED_ID + '.json'), OUTPUT / (REVIEW_ID + '.json'),
              OUTPUT / 'checkpoints' / (REVIEW_ID + '.json'),
              EXECUTION / 'budget.json', EXECUTION / 'result.json']
protected += [EXECUTION / 'receipts' / f'{n:03}.json' for n in (1, 2, 3)]
before = {str(p): digest(p) for p in protected}

pkg = types.ModuleType('offline_6gu_diagnosis')
pkg.__path__ = [str(MODULES)]
sys.modules[pkg.__name__] = pkg
loaded = {}
for module_name in ('models', 'workpaper', 'workpaper_source_requests'):
    spec = importlib.util.spec_from_file_location(pkg.__name__ + '.' + module_name,
                                                MODULES / (module_name + '.py'))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    loaded[module_name] = module
wp = loaded['workpaper']
Response = loaded['workpaper_source_requests'].source_response_type(wp.WorkpaperSubjectReviewResponse)

seed_record = read_json(OUTPUT / (SEED_ID + '.json'))
review_record = read_json(OUTPUT / (REVIEW_ID + '.json'))
checkpoint = read_json(OUTPUT / 'checkpoints' / (REVIEW_ID + '.json'))
seed = checkpoint['review_seed']
assert seed == seed_record['workpaper']
assert seed['report']['instrument_id'] == '920015.BJ'
paper = wp.CompanyProfileWorkpaper.model_validate(seed)
wire = read_json(EXECUTION / 'receipts/003.json')
raw_content = wire['response']['choices'][0]['message']['content']
response = json.loads(raw_content)
Response.model_validate(response)
supplied_request = json.loads(next(m['content'] for m in wire['request']['messages'] if m['role'] == 'user'))
assert supplied_request['draft']['supply_chain']['position']['facts'][0]['fact_id'] == 'scp-f1'
assert supplied_request['draft']['supply_chain']['position']['facts'][0] == seed['supply_chain']['position']['facts'][0]
saved_quality = review_record['workpaper']['quality_review']
saved_findings = {f['finding_id']: f for f in saved_quality['findings']}
assert hashlib.sha256(raw_content.encode()).hexdigest() == saved_quality['calls'][0]['response_hash']
assert response['source_requests'] is None and response['source_request_outcomes'] is None

review_source = (MODULES / 'workpaper_review.py').read_text()
tree = ast.parse(review_source)
fact_map = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_fact_map')
review_fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'review_workpaper')
review_try = next(n for n in ast.walk(review_fn) if isinstance(n, ast.Try) and any(
    isinstance(a, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'counts' for t in a.targets)
    for a in n.body))
start = next(i for i, n in enumerate(review_try.body) if isinstance(n, ast.Assign)
             and any(isinstance(t, ast.Name) and t.id == 'counts' for t in n.targets))
stop = next(i for i, n in enumerate(review_try.body) if isinstance(n, ast.If)
            and isinstance(n.test, ast.Name) and n.test.id == 'targets')
binding_body = review_try.body[start:stop]
hint_if_line = next(n.lineno for n in ast.walk(review_fn) if isinstance(n, ast.If)
                    and 'finding.element in {' in ast.get_source_segment(review_source, n.test)
                    and 'compact_core' in ast.get_source_segment(review_source, n.test))

# Proposed narrow rule, OFF by default. No generic alias/misspelling mapping.
CANDIDATE = '''
if (normalize_supply_parent and compact_core and paper.supply_chain is not None
    and finding.element == "supply_chain"
    and finding.affected_fact_id in facts
    and facts[finding.affected_fact_id][0] in SUPPLY_CHAIN_LABELS):
    canonical_owner, existing_fact = facts[finding.affected_fact_id]
    target_notes.append(f"离线候选父级hint归一化：{finding.finding_id}/{existing_fact.fact_id}: supply_chain -> {canonical_owner}；原响应未改。")
    finding = finding.model_copy(update={"element": canonical_owner})
'''
candidate_body = copy.deepcopy(binding_body)
finding_loop = next(n for n in candidate_body if isinstance(n, ast.For)
                    and isinstance(n.target, ast.Name) and n.target.id == 'finding')
insert_at = next(i for i, n in enumerate(finding_loop.body) if n.lineno == hint_if_line)
finding_loop.body[insert_at:insert_at] = ast.parse(CANDIDATE).body


def compiled(body):
    return compile(ast.fix_missing_locations(ast.Module(body=copy.deepcopy(body), type_ignores=[])),
                   '<frozen-review-binding-offline-only>', 'exec')


baseline_code = compiled(binding_body)
candidate_code = compiled(candidate_body)
map_ns = {'workpaper_elements': wp.workpaper_elements}
exec(compiled([fact_map]), map_ns)
get_facts = map_ns['_fact_map']
saved_original_hash = saved_quality['original_draft_hash']
assert hashlib.sha256(paper.model_dump_json().encode()).hexdigest() == saved_original_hash


def bind(raw, *, proposed=False, current_paper=paper, compact=True):
    # Real frozen typed response/seed models, hashes and review-finding class.
    facts = get_facts(current_paper)
    assert len(facts) == sum(len(e.facts) for e in wp.workpaper_elements(current_paper).values())
    ns = dict(Counter=Counter, initial=Response.model_validate(raw), facts=facts,
              sources={e.evidence_id: e for e in current_paper.evidence}, paper=current_paper,
              supplied_limitations=(), evidence_review=True, compact_core=compact,
              metric_limits_enabled=True, subject_limits_enabled=True, context_evidence=True,
              source_enabled=True, source_phases=[], prior_by_purpose={}, resume=None,
              review_id=REVIEW_ID + ':workpaper:review', target_notes=[], scope_note_ids=set(),
              scope_limitations={}, WorkpaperReviewFinding=wp.WorkpaperReviewFinding,
              workpaper_fact_hash=wp.workpaper_fact_hash, ELEMENT_LABELS=wp.ELEMENT_LABELS,
              SUPPLY_CHAIN_LABELS=wp.SUPPLY_CHAIN_LABELS, FEATURE_ELEMENT=wp.FEATURE_ELEMENT,
              WORKPAPER_CONTEXT_EVIDENCE_POLICY=wp.WORKPAPER_CONTEXT_EVIDENCE_POLICY,
              normalize_supply_parent=proposed)
    exec(candidate_code if proposed else baseline_code, ns)
    return ns


def public(ns):
    return {'binding_contract_status': ns['status'], 'error': ns['error'],
            'checked_fact_count': len(ns['checked']),
            'bound_finding_ids': [f.finding_id for f in ns['initial'].findings],
            'findings': [{'finding_id': f.finding_id, 'element': f.element, 'resolution': f.resolution}
                         for f in ns['findings']],
            'repair_target_ids': list(ns['targets']), 'notes': ns['target_notes']}


def brief(ns):
    return {'binding_contract_status': ns['status'], 'error': ns['error'],
            'checked_fact_count': len(ns['checked']), 'bound_finding_count': len(ns['initial'].findings),
            'resolutions': dict(Counter(f.resolution for f in ns['findings'])),
            'repair_target_ids': list(ns['targets']), 'notes': ns['target_notes']}


baseline = bind(response)
assert baseline['error'] == saved_quality['error']
assert baseline['status'] == 'incomplete' and not baseline['targets']
assert [f.model_dump(mode='json') for f in baseline['findings']] == saved_quality['findings']
candidate = bind(response, proposed=True)
assert candidate['status'] == 'completed' and candidate['error'] is None
assert list(candidate['targets']) == ['scp-f1']
assert len(candidate['initial'].findings) == 11
other_ids = set(saved_findings) - {'f-scp-f1-citation'}
for f in candidate['findings']:
    if f.finding_id in other_ids:
        assert f.model_dump(mode='json') == saved_findings[f.finding_id]
original_wire_finding = response['findings'][-1]
bound = candidate['targets']['scp-f1'][0].model_dump(mode='json')
assert bound == {**original_wire_finding, 'element': 'position'}
assert candidate['findings'][-1].resolution == 'quarantined'
assert candidate['checked'] == baseline['checked']
assert get_facts(paper)['scp-f1'][1].evidence_ids == ('source-0036', 'source-0008')

cases = [{'name': 'saved_original_exact_failure', 'passed': True},
         {'name': 'opt_in_parent_owner_binding_only', 'passed': True},
         {'name': 'all_other_10_findings_exactly_preserved', 'passed': True},
         {'name': 'only_element_changes_no_fact_evidence_action_hash_or_numbers', 'passed': True}]


def changed_case(name, mutate, expected_fragment, *, check_parent_target_absent=True):
    raw = copy.deepcopy(response)
    mutate(raw)
    result = bind(raw, proposed=True)
    assert result['status'] == 'incomplete', name
    assert expected_fragment in result['error'], (name, result['error'])
    if check_parent_target_absent:
        assert not result['targets'], name
    cases.append({'name': name, 'passed': True, 'rejection': result['error']})


changed_case('unknown_evidence_stays_rejected',
             lambda r: r['findings'][-1]['evidence_ids'].append('source-999999'), 'identity/evidence')
changed_case('unknown_fact_id_not_mapped',
             lambda r: r['findings'][-1].update(affected_fact_id='scp-does-not-exist'), 'unknown element')
changed_case('no_id_omission_cannot_create_child_fact',
             lambda r: r['findings'][-1].update(affected_fact_id=None, action='possible_omission',
                                                severity='material'), 'unknown element')
changed_case('misspelled_parent_not_mapped',
             lambda r: r['findings'][-1].update(element='supply_chian'), 'unknown element')
changed_case('parent_cannot_map_non_supply_owner',
             lambda r: r['findings'][-1].update(affected_fact_id='bs-f1'), 'unknown element')
changed_case('stale_metric_hash_stays_rejected',
             lambda r: r['findings'][0]['metric_limit'].update(fact_sha256='0' * 64),
             'stale fact hash', check_parent_target_absent=False)
changed_case('wrong_metric_position_stays_rejected',
             lambda r: r['findings'][0]['metric_limit'].update(metric_indices=[999]),
             'unknown/duplicate positions', check_parent_target_absent=False)
changed_case('stale_subject_hash_stays_rejected',
             lambda r: next(f for f in r['findings'] if f['finding_id']=='f-cm-f1-limit-subject')
             ['subject_scope_limit'].update(fact_sha256='0' * 64),
             'stale hash', check_parent_target_absent=False)
changed_case('known_but_incomplete_subject_evidence_stays_rejected',
             lambda r: next(f for f in r['findings'] if f['finding_id']=='f-cm-f2-limit-subject')
             .update(evidence_ids=['source-0001']), 'incomplete evidence', check_parent_target_absent=False)
changed_case('duplicate_finding_id_stays_rejected',
             lambda r: r['findings'].append(copy.deepcopy(r['findings'][-1])), 'identity/evidence')

canonical = copy.deepcopy(response)
canonical['findings'][-1]['element'] = 'position'
assert public(bind(canonical)) == public(bind(canonical, proposed=True))
cases.append({'name': 'canonical_child_behavior_unchanged', 'passed': True})
legacy = bind(response, proposed=True, compact=False)
assert legacy['status'] == 'incomplete' and 'unknown element' in legacy['error']
assert not legacy['targets']
cases.append({'name': 'non_compact_identity_not_opted_in', 'passed': True})

for child, fact_id in [('upstream_inputs', 'scu-f1'), ('downstream_customers', 'scd-f1')]:
    structural = copy.deepcopy(response)
    structural['findings'][-1]['affected_fact_id'] = fact_id
    result = bind(structural, proposed=True)
    assert result['targets'][fact_id][0].element == child
    cases.append({'name': f'parent_owner_{child}_structural_only', 'passed': True})

no_supply = copy.deepcopy(seed)
no_supply['supply_chain'] = None
no_supply_paper = wp.CompanyProfileWorkpaper.model_validate(no_supply)
no_supply_response = copy.deepcopy(response)
no_supply_response['reviewed_fact_ids'] = list(get_facts(no_supply_paper))
absent = bind(no_supply_response, proposed=True, current_paper=no_supply_paper)
assert absent['status'] == 'incomplete' and not absent['targets']
assert 'unknown element' in absent['error']
cases.append({'name': 'absent_optional_supply_chain_not_invented', 'passed': True})

duplicate = copy.deepcopy(seed)
duplicate['supply_chain']['upstream_inputs']['facts'].append(
    copy.deepcopy(seed['supply_chain']['position']['facts'][0]))
try:
    wp.CompanyProfileWorkpaper.model_validate(duplicate)
except ValueError as exc:
    assert 'duplicate fact identity' in str(exc)
else:
    raise AssertionError('duplicate IDs reached the fact map')
cases.append({'name': 'duplicate_fact_id_rejected_by_real_seed_model_before_fact_map', 'passed': True})

after = {str(p): digest(p) for p in protected}
assert before == after
budget = read_json(EXECUTION / 'budget.json')
assert budget['physical_requests'] == 3 and budget['charged_tokens'] == 195891
assert [x['purpose'] for x in review_record['workpaper_receipts']] == [
    'select_profile_sections', 'extract_profile_workpaper', 'review_profile_workpaper']

report = {
    'scope': '920015.BJ 锦华；仅已结束task的保存响应离线绑定诊断，非真实修订/终核/新20预演',
    'task_id': TASK_ID, 'seed_work_id': SEED_ID, 'review_work_id': REVIEW_ID,
    'runtime_read_only': str(RUNTIME), 'output_root': str(ROOT),
    'method': {'typed_frozen_modules': list(loaded),
               'exact_frozen_binding_lines': [binding_body[0].lineno, binding_body[-1].end_lineno],
               'boundary': 'Stop before if targets / repair request. No TaskService, gateway, writer, database or entrypoint.',
               'candidate': 'reproduce.py:CANDIDATE (in-memory AST only)',
               'default': 'off; diagnostic-only explicit opt-in',
               'provider_transport': 'not imported or constructed',
               'model_calls': 0, 'new_tasks': 0},
    'original': {'state': 'incomplete', 'physical_requests': 3, 'charged_tokens': 195891,
                 'cost_status': budget['cost_status'], 'phases': [x['purpose'] for x in review_record['workpaper_receipts']],
                 'facts': 59, 'review_findings': 11, 'other_findings_preserved': 10,
                 'raw_response_sha256': hashlib.sha256(raw_content.encode()).hexdigest(),
                 'original_draft_hash': saved_original_hash, 'binding': brief(baseline)},
    'candidate_offline_only': brief(candidate),
    'citation_semantics': {'fact_id': 'scp-f1', 'canonical_owner': 'position',
                           'currently_bound': ['source-0036', 'source-0008'],
                           'reviewer_also_cites': 'source-0039',
                           'physical_pages': {'source-0008': [12], 'source-0036': [48], 'source-0039': [51]},
                           'parent_and_fact_really_supplied_in_003_request': True,
                           'finding_has_basis': '原绑12/48页能源电力为下游用途，51页另有蒸汽/电采购；仅归一hint不能修补事实引用。',
                           'no_evidence_or_fact_changed': True},
    'cases': cases, 'passed': len(cases), 'failed': 0,
    'recommendation': {'modify_fact_map': False,
                       'code_point': 'workpaper_review.py:1414 before known-hint normalization; keep unknown-element rejection at 1426-1429',
                       'condition': 'explicit new consumption policy AND compact_core AND exact supplied supply_chain parent hint AND unique existing affected_fact_id AND actual owner in supplied supply-chain children',
                       'version_required': True,
                       'version_scope': '新显式消费策略/处理身份，纳入identity/hash及产物记录；旧默认与冻结v24/v18不变。未来原owner workpaper_processing_identity/task-plan接线另卡处理。',
                       'do_not_add_parent_to_global_known_set': True,
                       'do_not_guess': 'No content inference, fuzzy aliases, no-ID additions, hash/evidence/action/numeric edits.',
                       'future_validation': '先复用本保存响应和上述正反例，再验证显式身份隔离及原owner修订/候选自身终核硬约束；真实修订/终核仅在另获范围/预算授权后验证。'},
    'limits': ['Binding contract completed is only the pre-repair local boundary; whole task remains incomplete.',
               'No real repair, final verification, quality improvement, changed batch score or resumed budget.',
               'No A reference/answer/audit read; no other company receipt/response read.',
               'Frozen code and original evidence unchanged; hashes cover only listed immutable inputs, not live runtime as a whole.'],
    'protected_inputs_sha256_before_equals_after': {str(Path(p).relative_to(RUNTIME)): h for p, h in before.items()},
    'cleanup': {'baseline_diagnostic_root': 'empty', 'deleted': [], 'released_bytes': 0,
                'retained': 'reproduce.py, diagnosis.json, diagnosis.md only; needed for A review; removable after acceptance',
                'other_task_artifacts': 'ownership out of scope; untouched'},
    'git': 'No Git operation, repository patch, commit or push; this task explicitly prohibits them.',
}
(ROOT / 'diagnosis.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({'scope': TASK_ID, 'offline_checks_passed': len(cases), 'failed': 0,
                  'baseline': baseline['status'], 'candidate_binding_only': candidate['status'],
                  'repair_targets_prepared_not_executed': list(candidate['targets']),
                  'protected_input_hashes_unchanged': len(before), 'model_calls': 0}, ensure_ascii=False))
