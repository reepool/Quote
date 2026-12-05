#!/usr/bin/env python3
"""6.GV local reading helper. No task/provider/database construction."""
import sys
import os

# This file must not shadow the standard library's inspect module.
_HERE = os.path.dirname(os.path.realpath(__file__))
sys.path[:] = [p for p in sys.path if os.path.realpath(p or os.getcwd()) != _HERE]
sys.dont_write_bytecode = True

from pathlib import Path

REPO = Path('/home/python/Quote')
BAK = REPO / 'data/QuoteBak'
HOME_ROOT = BAK / 'company-profile-6gv-inspect-20261205'
RUNTIME = BAK / 'company-profile-6gv-runtime-20261205'
APP = RUNTIME / 'app'
B2 = BAK / 'company-profile-6gv-b2-20261205/plans'
PAIR = BAK / 'company-profile-6gv-pair-20261205'
GU = REPO / ('openspec/changes/restore-company-profile-llm-led-generalization/'
             'workpaper-high-output-fixed20-20261205/execution/delivery')
ROOTS = (RUNTIME / 'output', B2 / 'jinhua/output', B2 / 'tielong/output', GU)


def guard(event, args):
    """Deny network, SQLite, child processes and writes outside this helper."""
    if (event.startswith(('socket.', 'sqlite3.', 'subprocess.', 'pty.'))
        or event in {'os.system', 'os.fork', 'os.forkpty', 'os.posix_spawn',
                     'os.posix_spawnp', 'os.exec', 'os.spawn', '_posixsubprocess.fork_exec'}):
        raise PermissionError('6gv inspect denies ' + event)
    paths = []
    if event == 'open':
        flags = args[2] or 0
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            paths = [args[0]]
    elif event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.chown',
                   'os.truncate', 'os.utime', 'os.mknod', 'os.mkfifo', 'os.setxattr',
                   'os.removexattr'}:
        paths = [args[0]]
    elif event in {'os.rename', 'os.link', 'os.symlink'}:
        # The helper never needs links or renames (including dir_fd variants).
        raise PermissionError('6gv inspect denies ' + event)
    for value in paths:
        if not isinstance(value, (str, bytes, os.PathLike)):
            raise PermissionError('6gv inspect denies writable file descriptors')
        target = Path(os.fsdecode(value)).resolve()
        if not target.is_relative_to(HOME_ROOT):
            raise PermissionError('6gv inspect write boundary: ' + str(target))


sys.addaudithook(guard)
for _name in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'):
    if os.environ.get(_name) != str(BAK):
        raise SystemExit('source /home/python/Quote/scripts/quote_dev_env.sh first')
if not os.path.ismount(BAK) or not os.access(BAK, os.W_OK):
    raise SystemExit('QuoteBak must be mounted and writable')

import argparse
import hashlib
import json
import logging
import re
import types
from collections import Counter
from datetime import datetime, timezone


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def load(path, manifests, issues):
    """Hash the exact bytes parsed; an incomplete file is never an empty object."""
    path = Path(path)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        issues.append({'path': str(path), 'state': 'missing'})
        return None
    manifests[str(path)] = sha(raw)
    try:
        return json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        issues.append({'path': str(path), 'state': 'inflight_or_invalid_json',
                       'error': str(exc)})
        return None


def output_root(value):
    path = Path(value).resolve()
    # records/ itself is accepted for the old safe delivery.
    if path == GU / 'records':
        path = GU
    if path not in ROOTS:
        raise ValueError('root must be one of the four documented output roots')
    return path


def read_service(root):
    # Only package path stubs; all actual read/projection/model code is frozen.
    for name in ('research', 'research.company_profile', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(APP.joinpath(*name.split('.')))]
        sys.modules[name] = module
    sys.modules['utils'].date_utils_logger = logging.getLogger('6gv.inspect.date_utils')
    from research.company_profile.reads import CompanyProfileReadService

    reader = CompanyProfileReadService(root)
    if root == GU:
        reader.namespace_root = root / 'records'
    return reader


def stock(code, root, fact_ids=(), work_id=None):
    manifests, issues = {}, []
    reader = read_service(root)
    from research.company_profile.workpaper import workpaper_element_payloads
    records = {}
    for path in sorted(reader.namespace_root.glob('*.json')):
        row = load(path, manifests, issues)
        if isinstance(row, dict) and row.get('report', {}).get('instrument_id') == code:
            wid = row.get('work_id')
            if wid in records:
                raise ValueError('duplicate reading_work_id in namespace: ' + str(wid))
            records[wid] = (path, row)
    try:
        profile = reader.research_profile(code)
    except FileNotFoundError:
        return dict(state='missing', instrument_id=code, root=str(root),
                    reason='no_current_profile_in_frozen_read_service',
                    input_sha256=manifests, issues=issues)
    # Do not combine a changing read projection with a different raw source.
    for path, digest in manifests.items():
        if not Path(path).exists() or sha(Path(path).read_bytes()) != digest:
            return dict(state='inflight', instrument_id=code, root=str(root),
                        reason='record_changed_during_read', input_sha256=manifests)
    visible = [e for e in profile['facts'] if e['fact'] is not None]
    selected = [e for e in visible if (not fact_ids or e['fact_id'] in fact_ids)
                and (not work_id or e['reading_work_id'] == work_id)]
    sources, source_keys, objects = [], {}, []
    for entry in selected:
        wid, fid = entry['reading_work_id'], entry['fact_id']
        if wid not in records:
            raise ValueError('current reading has no exact local record: ' + wid)
        path, record = records[wid]
        paper = record['workpaper']
        groups = workpaper_element_payloads(paper)
        raw_facts = [f for g in groups.values() for f in g.get('facts', []) if f['fact_id'] == fid]
        if len(raw_facts) != 1:
            raise ValueError('ambiguous/missing original fact: ' + wid + '/' + fid)
        original = raw_facts[0]
        evidence = {}
        for e in paper['evidence']:
            if e['evidence_id'] in evidence:
                raise ValueError('duplicate evidence_id inside reading ' + wid)
            evidence[e['evidence_id']] = e
        ids = list(dict.fromkeys([*entry.get('evidence_ids', []),
            *(eid for m in original.get('metrics', []) for eid in m.get('evidence_ids', []))]))
        citations = []
        for eid in ids:
            e = evidence.get(eid)
            if e is None:
                citations.append(dict(reading_work_id=wid, evidence_id=eid, state='missing'))
                continue
            refs = []
            for span in e.get('source_spans', []):
                identity = json.dumps([e['document_version'], span], ensure_ascii=False, sort_keys=True)
                if identity not in source_keys:
                    ref = 'span-' + str(len(sources) + 1).zfill(4)
                    source_keys[identity] = ref
                    sources.append(dict(source_ref=ref, document_version=e['document_version'],
                                        source_span=span))
                refs.append(source_keys[identity])
            citations.append(dict(reading_work_id=wid, evidence_id=eid,
                document_version=e['document_version'], section_path=e['section_path'],
                physical_pages=e['physical_pages'], source_refs=refs,
                state='bound' if refs else 'missing_source_spans'))
        objects.append({**entry, 'record_path': str(path), 'record_sha256': manifests[str(path)],
                        'original_metrics_for_context_only': original.get('metrics', []),
                        'original_subject_scope': original.get('subject_scope'),
                        'original_period': original.get('period'),
                        'original_uncertainty_reason': original.get('uncertainty_reason'),
                        'citations': citations})
    chosen = {(e['reading_work_id'], e['fact_id']) for e in selected}
    chosen_elements = {(e['reading_work_id'], e['element']) for e in selected}
    def relevant(item):
        return (not fact_ids and not work_id or
                (item['reading_work_id'], item.get('fact_id')) in chosen or
                not item.get('fact_id') and (item['reading_work_id'], item.get('element')) in chosen_elements)
    reading_keys = {'work_id', 'workpaper_sha256', 'origin', 'reading_scope', 'limitations',
                    'review_status', 'review_follow_up', 'review_execution',
                    'review_execution_failure', 'superseded_by_review_work_id'}
    return dict(state='found', instrument_id=code, root=str(root), report=profile['report'],
        base_work_id=profile['base_work_id'], latest_reading_work_id=profile['latest_reading_work_id'],
        current_visible_fact_count=len(visible), selected_fact_count=len(objects),
        excluded_fact_count=len(profile['facts']) - len(visible), facts=objects, sources=sources,
        readings=[{k: v for k, v in reading.items() if k in reading_keys} for reading in profile['readings']
                  if not (fact_ids or work_id) or any(w == reading['work_id'] for w, _ in chosen)],
        information_gaps=[g for g in profile['information_gaps'] if relevant(g)],
        suggested_acquisitions=[g for g in profile['suggested_acquisitions'] if relevant(g)],
        unmatched_fact_ids=sorted(set(fact_ids) - {x['fact_id'] for x in selected}),
        input_sha256=manifests, issues=issues,
        limitations=['current visibility follows frozen research_profile; labels are inherited',
                     'no source-support verdict, economic deduplication or quality conclusion',
                     'original metrics are context only; fact.metrics are the surviving metrics',
                     'selected reading scope only; full-report completeness not assessed'])


def integer(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def sum_known(values):
    values = list(values)
    return sum(values) if values and all(integer(v) for v in values) else None


def resources(roots, code=None):
    manifests, issues, rows = {}, [], []
    for root in roots:
        if root == GU:
            rows.append(dict(root=str(root), state='missing', instrument_ids=[], task_id=None,
                reason='old_safe_records_have_no_adjacent_live_execution_ledger; no retained calls counted'))
            continue
        parent = root.parent
        candidates = [parent / 'task-plan.planned.json', parent / 'receipts/prepared.json']
        candidates.extend(sorted((parent / 'plans').glob('*.json')))
        if parent.name in ('jinhua', 'tielong'):
            candidates.append(PAIR / 'plans' / (parent.name + '.authorized.json'))
        plans = {}
        for path in candidates:
            if not path.exists():
                continue
            data = load(path, manifests, issues)
            if not isinstance(data, dict):
                continue
            values = data.get('plans', {}).values() if isinstance(data.get('plans'), dict) else [data]
            for plan in values:
                if not isinstance(plan, dict) or not plan.get('run_id'):
                    continue
                if Path(plan.get('output_root', '/')).resolve() != root:
                    continue
                if Path(plan.get('checkpoint_root', '/')).resolve() != parent / 'checkpoints':
                    issues.append(dict(path=str(path), state='checkpoint_root_mismatch'))
                    continue
                task = plan['run_id']
                ids = plan.get('instrument_ids')
                if not isinstance(ids, list) or not ids:
                    continue
                if task in plans and plans[task]['instrument_ids'] != ids:
                    raise ValueError('conflicting task/stock ownership: ' + task)
                plans[task] = dict(instrument_ids=ids, plan_path=str(path),
                                   authorization_status=plan.get('authorization_status'))
        execution = parent / 'checkpoints/executions'
        dirs = {p.name: p for p in execution.glob('*') if p.is_dir()}
        for task in sorted(set(plans) | set(dirs)):
            binding = plans.get(task, {})
            ids = binding.get('instrument_ids', [])
            if code and ids and code not in ids:
                continue
            if Path(task).name != task or task in {'.', '..'}:
                raise ValueError('invalid task directory name')
            folder = execution / task
            before = dict(manifests)
            ledger = load(folder / 'budget.json', manifests, issues)
            result = load(folder / 'result.json', manifests, issues) if (folder / 'result.json').exists() else None
            wire_rows = []
            for path in sorted((folder / 'receipts').glob('*.json')):
                wire = load(path, manifests, issues)
                if not isinstance(wire, dict):
                    wire_rows.append(dict(path=str(path), state='inflight_or_invalid_json'))
                    continue
                response = wire.get('response') or {}
                if not isinstance(response, dict):
                    response = {}
                wire_rows.append(dict(path=str(path), sha256=manifests[str(path)],
                    state='finished' if ('response' in wire or 'error_type' in wire) else 'inflight',
                    request_model=(wire.get('request') or {}).get('model'),
                    response_model=response.get('model'), usage=response.get('usage'),
                    status_code=wire.get('status_code'), error_type=wire.get('error_type'),
                    elapsed_seconds=wire.get('elapsed_seconds')))
            attempts = ledger.get('attempts') if isinstance(ledger, dict) else None
            valid = isinstance(attempts, list) and all(isinstance(a, dict) for a in attempts)
            logical = Counter(str(a.get('logical_request_id') or a.get('request_id'))
                              for a in attempts if a.get('logical_request_id') or a.get('request_id')) if valid else Counter()
            all_logical = valid and sum(logical.values()) == len(attempts)
            models = Counter(a.get('model') or 'unknown' for a in attempts) if valid else Counter()
            changed = [p for p, h in manifests.items() if p not in before
                       and (not Path(p).exists() or sha(Path(p).read_bytes()) != h)]
            state = ('inflight' if changed or not isinstance(result, dict) else 'finished')
            if not folder.exists():
                state = 'missing'
            if not isinstance(ledger, dict) or not valid:
                state = 'missing' if not folder.exists() else 'inflight_or_incomplete'
            row = dict(root=str(root), task_id=task, instrument_ids=ids,
                ownership='exact_plan_run_id' if ids else 'unknown_no_stock_inference',
                **{k: v for k, v in binding.items() if k != 'instrument_ids'}, state=state,
                result_state=result.get('state') if isinstance(result, dict) else None,
                budget_path=str(folder / 'budget.json'),
                physical_requests=ledger.get('physical_requests') if isinstance(ledger, dict) else None,
                observed_physical_receipt_files=len(wire_rows) if folder.exists() else None,
                charged_conservative_tokens=ledger.get('charged_tokens') if isinstance(ledger, dict) else None,
                reserved_token_upper_bound=sum_known(
                    a.get('reserved_input_tokens', 0) + a.get('reserved_output_tokens', 0)
                    for a in attempts) if valid and all(integer(a.get('reserved_input_tokens'))
                        and integer(a.get('reserved_output_tokens')) for a in attempts) else None,
                recoveries=sum(n - 1 for n in logical.values()) if all_logical else None,
                models=dict(models),
                charged_cost_cny=ledger.get('charged_cost_cny', 'unknown') if isinstance(ledger, dict) else 'unknown',
                known_reported_tokens=sum(a['usage']['total_tokens'] for a in attempts
                    if isinstance(a.get('usage'), dict) and integer(a['usage'].get('total_tokens'))) if valid else None,
                unknown_usage_attempts=sum(not isinstance(a.get('usage'), dict) for a in attempts) if valid else None,
                unsettled_attempts=sum(a.get('status') == 'reserved' for a in attempts) if valid else None,
                attempts=attempts if valid else None, receipts=wire_rows,
                changed_during_read=changed)
            if valid and ledger.get('physical_requests') != len(attempts):
                row['state'] = 'inflight_or_incomplete'
                row['ledger_count_mismatch'] = True
            rows.append(row)
        if not plans and not dirs:
            rows.append(dict(root=str(root), state='missing', task_id=None, instrument_ids=[],
                             reason='no_exact_task_binding_or_execution; no_zero_assumption'))
    totals = {}
    for instrument in sorted({c for row in rows for c in row['instrument_ids']}):
        group = [r for r in rows if instrument in r['instrument_ids']]
        # Multi-company tasks cannot be allocated to a stock without an explicit split.
        exact = all(len(r['instrument_ids']) == 1 for r in group)
        totals[instrument] = {field: sum_known(r.get(field) for r in group) if exact else None
            for field in ('physical_requests', 'charged_conservative_tokens', 'recoveries')}
        totals[instrument]['state'] = 'finished' if all(r['state'] == 'finished' for r in group) else 'incomplete'
        totals[instrument]['models'] = dict(sum((Counter(r.get('models', {})) for r in group), Counter()))
    return dict(state='observed', instrument_id=code, tasks=rows, by_stock=totals,
        input_sha256=manifests, issues=issues,
        limitations=['snapshot only; incomplete/missing ledger values are null, never zero',
            'physical_requests are budget admissions; receipt files separately show transport observations',
            'recoveries follow repeated logical_request_id (fallback request_id), never timestamps',
            'models come only from this task ledger/physical receipts, not retained workpaper calls',
            'unknown/unbound or multi-stock tasks are not allocated to a stock',
            'no database access, archive extraction, old response consumption, provider or task creation'])


def pretty(value):
    return json.dumps(value, ensure_ascii=False, indent=2)


def markdown(data):
    out = [f"# {data.get('instrument_id') or 'resources'} · {data['state']}",
           '', f"观察时间：{data['observed_at']}", '']
    if 'tasks' in data:
        out += ['| 股票 | task_id | 状态 | ledger物理 | receipt文件 | 保守账token | 恢复 | 实际模型 |',
                '|---|---|---|---:|---:|---:|---:|---|']
        for row in data['tasks']:
            out.append('| ' + ' | '.join(str(v) if v is not None else 'unknown' for v in (
                ', '.join(row['instrument_ids']) or 'unknown', row.get('task_id'), row['state'],
                row.get('physical_requests'), row.get('observed_physical_receipt_files'),
                row.get('charged_conservative_tokens'), row.get('recoveries'),
                ', '.join(f'{m} × {c}' for m, c in row.get('models', {}).items()) or 'unknown')) + ' |')
        out += ['', 'ledger物理为预算准入次数；receipt为该task实际传输记录。费用/usage缺失仍为unknown。', '']
    if 'facts' not in data:
        return '\n'.join(out) + '\n```json\n' + pretty(data) + '\n```\n'
    out += [f"当前可见 {data['current_visible_fact_count']}，本次选择 {data['selected_fact_count']}；"
            f"排除历史/隔离 {data['excluded_fact_count']}（不展示其 raw 正文）。", '']
    for entry in data['facts']:
        fact = entry['fact']
        out += [f"## {entry['reading_work_id']} / {entry['fact_id']}", '',
                f"{entry['element']} · {entry['label']}", '', fact['text'], '',
                '实际可见事实、存续指标、期间及限定：', '```json', pretty(fact), '```',
                '原始指标仅作上下文、局部缺项/使用限制与精确引用：', '```json',
                pretty({k: v for k, v in entry.items() if k != 'fact'}), '```', '']
    out += ['## 来源片段（逐股去重；quote 内不改空格/换行）', '']
    for source in data['sources']:
        span = source['source_span']
        fence = '`' * max(3, max((len(m) + 1 for m in re.findall(r'`+', span['quote'])), default=3))
        out += [f"### {source['source_ref']} · 物理页 {span['page']} · 字符 {span['start']}:{span['end']}",
                '', 'document_version: ' + source['document_version'], '', fence,
                span['quote'], fence, '']
    out += ['## 读次、缺项与读取证据', '', '```json', pretty({k: v for k, v in data.items()
            if k not in {'facts', 'sources'}}), '```', '']
    return '\n'.join(out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    s = sub.add_parser('stock')
    s.add_argument('code')
    s.add_argument('--root', required=True)
    s.add_argument('--fact-id', action='append', default=[])
    s.add_argument('--reading-work-id')
    r = sub.add_parser('resources')
    r.add_argument('code', nargs='?')
    r.add_argument('--root', action='append')
    for command in (s, r):
        command.add_argument('--format', choices=('json', 'markdown'), default='json')
        command.add_argument('--out', help='new file inside this helper root; never overwrite')
    args = parser.parse_args()
    if args.code and not re.fullmatch(r'\d{6}\.(SH|SZ|BJ)', args.code):
        parser.error('CODE must include the exact exchange suffix, e.g. 603899.SH')
    try:
        data = (stock(args.code, output_root(args.root), args.fact_id, args.reading_work_id)
                if args.command == 'stock' else
                resources(list(dict.fromkeys(output_root(p) for p in args.root))
                          if args.root else list(ROOTS[:3]), args.code))
        data['observed_at'] = datetime.now(timezone.utc).isoformat()
        data['frozen_reads_sha256'] = sha((APP / 'research/company_profile/reads.py').read_bytes())
        rendered = pretty(data) + '\n' if args.format == 'json' else markdown(data)
        if args.out:
            target = Path(args.out).resolve()
            if not target.is_relative_to(HOME_ROOT):
                raise ValueError('--out must be inside ' + str(HOME_ROOT))
            with target.open('x', encoding='utf-8') as stream:
                stream.write(rendered)
        else:
            sys.stdout.write(rendered)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        sys.stderr.write(pretty({'state': 'error', 'error_type': type(exc).__name__, 'error': str(exc)}) + '\n')
        return 2
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
