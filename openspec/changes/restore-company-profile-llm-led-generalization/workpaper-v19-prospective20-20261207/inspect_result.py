"""Inspect one terminal 6.GZ company; never execute tasks or score semantics.

After sourcing scripts/quote_dev_env.sh, use the Quote Python with --code CODE.
Add --first-draft to read the saved original pending draft while review is in
flight. This explicit diagnostic mode is NOT terminal/final verification.
Each invocation creates its own QuoteBak/company-profile-6gz-read-* directory.
audit.json points to original drafts/responses/source text without copying whole
source packets. Original reader exports stay temporary for A; remove this owned
directory after A has kept the necessary evidence. No polling or operator import.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
from pathlib import Path
import sys
import tempfile
import types

HERE = Path(__file__).resolve().parent
BAK = Path('/home/python/Quote/data/QuoteBak')
TERMINAL = {'completed', 'failed', 'incomplete', 'paused', 'deferred', 'cancelled', 'terminal_failure'}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def reference(path, pointer=''):
    return dict(path=str(path), sha256=sha(path), json_pointer=pointer)


def load_runtime():
    require(BAK.is_mount() and os.access(BAK, os.W_OK | os.X_OK), 'QuoteBak must be mounted/writable')
    require(all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR')),
            'source scripts/quote_dev_env.sh first')
    runtime = read(HERE / 'execution/runtime.json')
    root = Path(runtime['root']).resolve()
    require(root.parent == BAK.resolve() and root.name.startswith('company-profile-6gz-live-'), 'wrong live root')
    require(Path(runtime['app']).resolve() == root / 'app', 'wrong private app')
    require(len(runtime['order']) == len(set(runtime['order'])) == 20
            and set(runtime['plans']) == set(runtime['order']), 'exact fixed20 required')
    return runtime


def load_plan(runtime, code):
    binding = runtime['plans'][code]
    path = Path(binding['path'])
    require(sha(path) == binding['sha256'], 'authorized plan changed: ' + code)
    plan = read(path)
    base = Path(runtime['root']).resolve() / 'companies' / code
    require(plan['action'] == 'run' and plan['instrument_ids'] == [code]
            and Path(plan['output_root']).resolve() == base / 'output'
            and Path(plan['checkpoint_root']).resolve() == base / 'checkpoints', 'wrong company paths/plan')
    return plan


def company_terminal(runtime, code, plan):
    root = Path(runtime['root'])
    status = read(root / 'status.json')
    rows = [r for r in status['results'] if r['instrument_id'] == code]
    require(len(rows) == 1 and rows[0]['state'] in TERMINAL
            and code not in status['in_flight'] and code not in status['undispatched'], 'company not terminal: ' + code)
    paths = [p for p in (root / 'terminals' / (code + suffix)
                        for suffix in ('.json', '.exception.json')) if p.is_file()]
    require(paths, 'terminal result/exception missing: ' + code)
    result_path = root / 'terminals' / (code + '.json')
    if result_path.is_file():
        result = read(result_path)
        checkpoint = Path(plan['checkpoint_root']) / 'executions' / plan['run_id'] / 'result.json'
        require(result['state'] in TERMINAL and checkpoint.is_file() and read(checkpoint) == result,
                'root terminal/checkpoint result mismatch: ' + code)
    require(not rows[0]['success'] or result_path.is_file(), 'successful terminal lacks actual result')
    require(rows[0]['success'] or rows[0].get('failure_detail'), 'failed terminal lacks diagnostics')
    return rows[0], paths


def protect_io(root, receipt=None):
    """Small process-local fence, installed before any frozen application import."""
    def allowed(name, dir_fd=None):
        if isinstance(name, int):
            name = os.readlink(f'/proc/self/fd/{name}')
        path = Path(os.fsdecode(name))
        if not path.is_absolute() and dir_fd not in (None, -1):
            path = Path(os.readlink(f'/proc/self/fd/{dir_fd}')) / path
        path = path.resolve()
        return path == root or path.is_relative_to(root) or path == receipt

    def audit(event, args):
        if event.startswith(('socket.', 'sqlite3.connect')) or event in {
            'subprocess.Popen', 'os.system', 'os.fork', 'os.posix_spawn'}:
            raise PermissionError('read helper denies ' + event)
        if event == 'open':
            name, mode, flags = args
            if isinstance(name, (str, bytes, os.PathLike)):
                require(not os.fsdecode(name).lower().endswith(
                    ('.db', '.sqlite', '.sqlite3', '.duckdb', '-wal', '-shm', '-journal')), 'no database access')
            if (flags or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                require(allowed(name), 'write outside owned read root')
        elif event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.utime', 'os.chown'}:
            index = {'os.mkdir': 2, 'os.remove': 1, 'os.rmdir': 1, 'os.chmod': 2, 'os.utime': 3, 'os.chown': 3}[event]
            require(allowed(args[0], args[index] if len(args) > index else None), 'foreign mutation: ' + event)
        elif event in {'os.rename', 'os.link', 'os.symlink', 'os.truncate'}:
            raise PermissionError('read helper denies ' + event)
    sys.addaudithook(audit)


def bootstrap(runtime, root):
    require(not any(n == 'research' or n.startswith('research.') or n == 'utils'
                    or n.startswith('utils.') for n in sys.modules), 'use a fresh Python process')
    sys.dont_write_bytecode = True
    os.environ['QUOTE_DEV_LOG_DIR'] = str(root / 'logs')  # BEFORE logging/config imports.
    app = Path(runtime['app']).resolve()
    for name, expected in runtime['source_files'].items():
        path = (app / name).resolve()
        require(path.is_relative_to(app) and sha(path) == expected, 'frozen app drift: ' + name)
    sys.path.insert(0, str(app))
    os.chdir(app)
    # Same package re-export bypass as the frozen operator/GY, not a new reader.
    for name in ('research', 'research.company_profile', 'research.providers', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(app.joinpath(*name.split('.')))]
        sys.modules[name] = module
    from utils import logging_manager
    logging_manager.LoggingManager().configure(logging_manager.LogConfig(enable_console=False, enable_file=False))
    for name in dir(logging_manager):
        if name.endswith('_logger') or name in ('logger', 'LogContext', 'log_execution', 'log_performance'):
            setattr(sys.modules['utils'], name, getattr(logging_manager, name))


def snapshot(plan):
    """Only this terminal company's JSON/checkpoints, never its databases."""
    paths = {p for root in (Path(plan['output_root']), Path(plan['checkpoint_root']))
             for p in root.rglob('*.json')}
    return {str(p): sha(p) for p in sorted(paths)}


def read_views(plan, code, root, *, work_id=None):
    from research.company_profile.reads import CompanyProfileReadService

    reader = CompanyProfileReadService(plan['output_root'])
    query = reader.query((code,), work_id=work_id)
    try:
        annual = reader.research_profile(code)
    except FileNotFoundError:
        require(query['delivered'] == 0, 'query/annual missing disagreement')
        annual = None
    exported = reader.export((code,), root / code, work_id=work_id)
    fresh = CompanyProfileReadService(plan['output_root'])
    require(fresh.query((code,), work_id=work_id) == query, 'fresh query mismatch')
    if annual is not None:
        require(fresh.research_profile(code) == annual, 'fresh annual mismatch')
    else:
        try:
            fresh.research_profile(code)
        except FileNotFoundError:
            pass
        else:
            raise ValueError('fresh annual unexpectedly found')
    require(exported['profile_state'] == query['state'] and all(exported[k] == v
            for k, v in query.items() if k not in {'action', 'state'}), 'full query/export mismatch')
    return query, annual, exported


def lineage_audit(plan, annual):
    """Keep exact stage locators; never infer drafts from names or final text."""
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_elements
    from research.company_profile.workpaper_delivery import project_workpaper_delivery
    from research.company_profile.workpaper_review import workpaper_hash

    rows = []
    namespace = Path(plan['output_root']) / 'company_profile_common_core.v1'
    for reading in annual['readings']:
        wid = reading['work_id']
        path = namespace / (wid + '.json')
        record = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text(encoding='utf-8'))
        require(record.work_id == wid and record.report.model_dump(mode='json') == annual['report']
                and record.report.document_version == plan['document_versions'][record.report.instrument_id]
                and workpaper_hash(record.workpaper) == reading['workpaper_sha256'], 'lineage record mismatch')
        checkpoint = Path(plan['output_root']) / 'checkpoints' / (wid + '.json')
        saved = read(checkpoint) if checkpoint.is_file() else {}
        paper = record.workpaper.model_dump(mode='json')
        quality = record.workpaper.quality_review
        require(quality is None or quality.policy_version == plan['workpaper_review_policy'], 'wrong review policy')
        require(reading['limitations'] == paper['limitations'] and reading['reading_scope'] == paper['reading_scope']
                and reading['generation'] == paper.get('generation')
                and reading['review_calls'] == ([c.model_dump(mode='json') for c in quality.calls] if quality else []),
                'annual lineage lost limits/source/model attribution')
        delivery = project_workpaper_delivery(record.workpaper)
        targeted = {t['element'] for t in reading['enrichment']['targets']} if reading['enrichment'] else set(
            workpaper_elements(record.workpaper))
        for field in ('information_gaps', 'suggested_acquisitions'):
            expected = [g for g in delivery[field] if g['element'] in targeted or g.get('source_request_id')]
            actual = [g for g in annual[field] if g['reading_work_id'] == wid]
            require(len(actual) == len(expected) and all(all(got.get(k) == v for k, v in want.items())
                    for got, want in zip(actual, expected, strict=True)), 'annual lineage lost ' + field)
        receipts = record.workpaper_receipts
        stages = {stage: [dict(reference(path, '/workpaper_receipts/' + str(i)),
                    purpose=r.get('purpose'), model=r.get('model'), reasoning_effort=r.get('reasoning_effort'),
                    request_hash=r.get('request_hash'), response_hash=r.get('response_hash'),
                    contract_status=r.get('contract_status')) for i, r in enumerate(receipts) if r.get('purpose') in purposes]
                  for stage, purposes in {
                    'first_draft': {'extract_profile_workpaper'},
                    'initial_review': {'review_profile_workpaper'},
                    'repair': {'repair_profile_workpaper'},
                    'own_final': {'verify_profile_workpaper_repair'}}.items()}
        if saved.get('review_seed') is not None:
            stages['review_input_draft'] = reference(checkpoint, '/review_seed')
        packet = saved.get('workpaper_packet')
        source_checkpoint = checkpoint
        if packet is None and reading.get('review_recovery'):
            parent = reading['review_recovery']['base_work_id']
            source_checkpoint = Path(plan['output_root']) / 'checkpoints' / (parent + '.json')
            packet = read(source_checkpoint).get('workpaper_packet') if source_checkpoint.is_file() else None
        rows.append(dict(work_id=wid, record=reference(path),
            kind='enrich' if reading['enrichment'] else 'source_review' if reading.get('review_recovery') else 'first_read',
            parent=reading.get('enrichment') or reading.get('review_recovery'), stages=stages,
            checkpoint=reference(checkpoint) if saved else None,
            source_text=({**reference(source_checkpoint, '/workpaper_packet'), 'packet_sha256': digest(packet),
                          'text_pointer': '/workpaper_packet/evidence/*/source_spans/*/quote'} if packet else None),
            source_document_sha256=record.report.document_version,
            final_adoption=dict(workpaper_sha256=reading['workpaper_sha256'],
                workpaper=reference(path, '/workpaper'), quality_review=paper.get('quality_review'),
                generation=paper.get('generation'), reading_scope=paper['reading_scope'],
                limitations=paper['limitations']),
            text_and_evidence=reference(path, '/workpaper'),
            superseded_by_review_work_id=reading.get('superseded_by_review_work_id')))
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--code', required=True)
    parser.add_argument('--first-draft', action='store_true', help='saved pending root only; not final verification')
    args = parser.parse_args()
    runtime = load_runtime()
    require(args.code in runtime['order'], 'stock outside fixed20')
    plan = load_plan(runtime, args.code)
    if args.first_draft:
        terminal, paths = dict(state='live_first_draft_diagnostic_only'), []
    else:
        terminal, paths = company_terminal(runtime, args.code, plan)  # No import before terminal in default mode.
    before = snapshot(plan) if not args.first_draft else None
    root = Path(tempfile.mkdtemp(prefix='company-profile-6gz-read-' + args.code + '-', dir=BAK)).resolve()
    protect_io(root)
    try:
        bootstrap(runtime, root)
        work_id = None
        if args.first_draft:
            from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
            drafts = []
            for path in (Path(plan['output_root']) / 'company_profile_common_core.v1').glob('*.json'):
                record = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text(encoding='utf-8'))
                identity = record.execution.input_identity.processing_identity
                if not identity.get('workpaper_review_recovery') and not identity.get('workpaper_enrichment'):
                    drafts.append((record, path))
            require(len(drafts) == 1, 'exactly one saved original first draft required; do not wait/re-run')
            record, path = drafts[0]
            require(record.report.instrument_id == args.code and record.workpaper.quality_review is None,
                    'not an original pending first draft')
            work_id = record.work_id
            before = {str(path): sha(path)}
        query, annual, exported = read_views(plan, args.code, root, work_id=work_id)
        audit = dict(instrument_id=args.code, terminal=terminal, terminals=[reference(p) for p in paths],
            runtime=reference(HERE / 'execution/runtime.json'), plan=reference(runtime['plans'][args.code]['path']),
            query_work_ids=[p['work_id'] for p in query['profiles']], export=exported['export_directory'],
            lineage=lineage_audit(plan, annual) if annual else [], no_profile=annual is None,
            semantic_quality='not_assessed', production_authorization='not_authorized',
            source_text_policy='Original JSON pointers and hashes only; no duplicate full source packet.',
            cleanup='A removes this new owned temporary root after retaining necessary audit evidence.')
        require(before == ({p: sha(p) for p in before} if args.first_draft else snapshot(plan)),
                'company inputs changed during inspection')
        with (root / 'audit.json').open('x', encoding='utf-8') as stream:
            json.dump(audit, stream, ensure_ascii=False, indent=2)
        print(json.dumps(dict(state='inspection_ready', root=str(root), audit=str(root / 'audit.json'))))
    finally:
        logging.shutdown()
        print(json.dumps(dict(owned_temporary_root=str(root), retained_for_A=True)))


if __name__ == '__main__':
    main()
