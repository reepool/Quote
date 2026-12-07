"""Read the terminal GY six once through the frozen read owner; never run tasks.

Run with the Quote Python after sourcing scripts/quote_dev_env.sh. Exit 2 means
the final six-terminal gate is not ready. The sole durable output is
execution/actual-read-consistency-final.json; an existing final receipt is protected.
Exports use a new owned QuoteBak/company-profile-6gy-read-* root and are removed
after source hashes, ownership, export hashes and other-process use are checked.
This checks mechanical consistency and restrictions, not source semantics.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import sys
import tempfile
import types

REPO = Path('/home/python/Quote')
BAK = REPO / 'data/QuoteBak'
HERE = Path(__file__).resolve().parent
INITIAL_RECEIPT = HERE / 'execution/actual-read-consistency.json'
RECEIPT = HERE / 'execution/actual-read-consistency-final.json'
SCHEMA = 'company_profile_6gy_actual_read_consistency.v1'
POLICY = 'company_profile_workpaper_review.v19.focused-source-review'
SIX = ('000626.SZ', '600926.SH', '300308.SZ', '603882.SH', '300413.SZ', '000157.SZ')
TERMINAL = {'completed', 'failed', 'deferred', 'cancelled', 'terminal_failure'}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def read(path: Path) -> dict:
    return json.loads(path.read_text(encoding='utf-8'))


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(',', ':')).encode()).hexdigest()


class ReadOnlyGuard:
    """Audit before application imports: deny sockets, DB opens and foreign writes."""

    def __init__(self) -> None:
        self.root: Path | None = None
        self.denied: list[str] = []

    def reject(self, event: str) -> None:
        self.denied.append(event)
        raise PermissionError('6.GY read verification denies ' + event)

    def writable(self, value, dir_fd=None) -> bool:
        if isinstance(value, int):
            value = os.readlink(f'/proc/self/fd/{value}')
        path = Path(os.fsdecode(value))
        if dir_fd not in (None, -1) and not path.is_absolute():
            path = Path(os.readlink(f'/proc/self/fd/{dir_fd}')) / path
        path = path.resolve()
        return path == RECEIPT or (self.root is not None and
                                  (path == self.root or path.is_relative_to(self.root)))

    def __call__(self, event: str, args: tuple) -> None:
        if (event.startswith('socket.') or event.startswith('sqlite3.connect')
                or event in {'subprocess.Popen', 'os.system', 'os.fork', 'os.posix_spawn'}):
            self.reject(event)
        if event == 'open':
            name, mode, flags = args
            if isinstance(name, (str, bytes, os.PathLike)):
                lower = os.fsdecode(name).lower()
                if lower.endswith(('.db', '.sqlite', '.sqlite3', '.duckdb', '-wal', '-shm', '-journal')):
                    self.reject('database_file.open')
            writing = bool((flags or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND))
            if writing and not self.writable(name):
                self.reject('foreign_file.write')
        elif event == 'tempfile.mkdtemp':
            path = Path(args[0]).resolve()
            require(self.root is None and path.parent == BAK.resolve()
                    and path.name.startswith('company-profile-6gy-read-'), 'foreign temporary root')
            self.root = path
        elif event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.chown', 'os.utime'}:
            index = {'os.mkdir': 2, 'os.remove': 1, 'os.rmdir': 1,
                     'os.chmod': 2, 'os.chown': 3, 'os.utime': 3}[event]
            if not self.writable(args[0], args[index] if len(args) > index else None):
                self.reject(event)
        elif event in {'os.rename', 'os.link', 'os.symlink', 'os.truncate'}:
            self.reject(event)


class Inputs:
    def __init__(self) -> None:
        self.files: dict[Path, str] = {}
        self.output_roots: dict[Path, set[Path]] = {}

    def add(self, path: Path, expected: str | None = None) -> None:
        path = path.resolve()
        value = sha(path)
        require(expected is None or value == expected, 'frozen hash mismatch: ' + str(path))
        require(path not in self.files or self.files[path] == value, 'input changed: ' + str(path))
        self.files[path] = value

    def output(self, root: Path) -> None:
        paths = set(root.rglob('*.json'))
        self.output_roots[root] = paths
        for path in paths:
            self.add(path)

    def verify(self) -> None:
        for root, paths in self.output_roots.items():
            require(set(root.rglob('*.json')) == paths, 'output file set changed: ' + str(root))
        for path, value in self.files.items():
            require(sha(path) == value, 'input changed during reads: ' + str(path))


def gate(runtime: dict) -> tuple[dict | None, str | None]:
    path = HERE / 'execution/final-status.json'
    if not path.is_file():
        return None, 'execution/final-status.json is absent'
    final = read(path)
    codes = [r.get('instrument_id') for r in final.get('results', [])]
    if (final.get('state') != 'terminal' or final.get('in_flight') != []
            or final.get('undispatched') != [] or Counter(codes) != Counter(SIX)
            or any(row.get('state') not in TERMINAL for row in final['results'])):
        return final, 'six distinct terminal results with no in-flight/undispatched work are required'
    require(tuple(runtime['order']) == SIX and set(runtime['plans']) == set(SIX), 'wrong six plans')
    return final, None


def bootstrap(app: Path) -> None:
    # Same package re-export bypass as engineering/controlled_verify.py. The
    # actual read, validation, projection and render implementations stay real.
    require(not any(n == 'research' or n.startswith('research.') or n == 'utils'
                    or n.startswith('utils.') for n in sys.modules), 'use a fresh Python process')
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(app))
    os.chdir(app)  # Any import-time config read is of the frozen private config.
    for name in ('research', 'research.company_profile', 'research.providers', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(app.joinpath(*name.split('.')))]
        sys.modules[name] = module
    from utils import logging_manager
    for name in dir(logging_manager):
        if name.endswith('_logger') or name in ('logger', 'LogContext', 'log_execution', 'log_performance'):
            setattr(sys.modules['utils'], name, getattr(logging_manager, name))


def verify_company(code: str, binding: dict, plan: dict, terminal: dict, inputs: Inputs,
                   export_root: Path) -> dict:
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_elements, workpaper_element_payloads
    from research.company_profile.workpaper_delivery import project_workpaper_delivery
    from research.company_profile.workpaper_review import workpaper_hash
    from research.company_profile.annual_render import render_annual_profiles

    run = Path(plan['checkpoint_root']) / 'executions' / plan['run_id']
    result_path = run / 'result.json'
    inputs.add(result_path)
    result = read(result_path)
    item, = result['items']
    require(item == terminal['item'] and result['state'] == terminal['state'], code + ': terminal/result mismatch')
    require(item['instrument_id'] == code and item['state'] in TERMINAL, code + ': nonterminal item')
    current_id = item.get('work_id')
    seed_id = plan['review_plans'][0]['reading_work_id']
    require(current_id and current_id != seed_id, code + ': missing new actual work_id')
    namespace = Path(plan['output_root']) / 'company_profile_common_core.v1'
    seed_path, current_path = (namespace / (wid + '.json') for wid in (seed_id, current_id))
    inputs.add(seed_path, binding['seed_sha256'])
    raw_seed, raw = read(seed_path), read(current_path)
    seed = CompanyProfileRuntimeRecordV3.model_validate_json(seed_path.read_text())
    record = CompanyProfileRuntimeRecordV3.model_validate_json(current_path.read_text())
    require(record.work_id == current_id and seed.work_id == binding['original_work_id'] == seed_id,
            code + ': record identity mismatch')
    require(record.report == seed.report and record.report.instrument_id == code, code + ': report mismatch')
    paper, original = record.workpaper, seed.workpaper
    quality = paper.quality_review
    identity = raw['execution']['input_identity']['processing_identity']
    link = identity['workpaper_review_recovery']
    original_hash = workpaper_hash(original)
    require(original_hash == binding['original_draft_sha256'] == quality.original_draft_hash
            == link['base_workpaper_sha256'], code + ': original workpaper hash mismatch')
    require(link['base_work_id'] == seed_id and link['report'] == raw_seed['report']
            and link['request_id'] == item['request_id'], code + ': broken original record lineage')
    require(plan['workpaper_review_policy'] == quality.policy_version == identity['workpaper_review_policy']
            == result['execution_plan']['processing_policy']['workpaper_review_policy'] == POLICY,
            code + ': actual policy is not v19')
    require(paper.generation == original.generation and paper.evidence == original.evidence
            and paper.reading_scope == original.reading_scope, code + ': author/source provenance changed')
    require(raw_seed['workpaper']['generation'] == binding['original_author_generation'],
            code + ': original author binding mismatch')
    require(quality.status == item['review_status'], code + ': review status mismatch')
    models = list(dict.fromkeys(c.model for c in quality.calls
                               if c.purpose == 'review_profile_workpaper'
                               and c.contract_status == 'accepted' and c.model))
    require(bool(models), code + ': no accepted actual review model')
    calls = [c.model_dump(mode='json') for c in quality.calls]
    receipt_keys = ('purpose', 'request_id', 'request_hash', 'response_hash', 'model', 'source_label',
                    'selected_profile', 'logical_profile', 'route_fingerprint', 'contract_status')
    for call in calls:
        matches = [r for r in raw['workpaper_receipts'] if r.get('request_id') == call['request_id']
                   and r.get('receipt_origin') != 'retained_receipt']
        require(len(matches) == 1 and all(matches[0].get(k) == call.get(k) for k in receipt_keys),
                code + ': review call/actual receipt attribution mismatch')

    reader = CompanyProfileReadService(plan['output_root'])
    annual = reader.research_profile(code)
    queried = reader.query((code,))
    require(queried['state'] == 'found' and queried['delivered'] == 1
            and queried['missing_instrument_ids'] == [], code + ': query missing actual result')
    profile, = queried['profiles']
    require(profile['work_id'] == annual['latest_reading_work_id'] == current_id,
            code + ': default reads selected a stale work_id')
    require(reader.query((code,), work_id=current_id) == queried, code + ': explicit current query differs')
    require(profile['workpaper'] == raw['workpaper'] and profile['workpaper_receipts'] == raw['workpaper_receipts'],
            code + ': query differs from full actual record')
    require(profile['workpaper_summary']['review_models'] == models, code + ': wrong review_models summary')
    delivery = project_workpaper_delivery(paper)
    require(profile['workpaper_delivery'] == delivery, code + ': query bypassed actual restrictions')
    current_facts = [f for f in annual['facts'] if f['reading_work_id'] == current_id]
    require(current_facts == [{'reading_work_id': current_id, **f} for f in delivery['facts']],
            code + ': annual current delivery differs')
    lineage = []
    for reading in annual['readings']:
        path = namespace / (reading['work_id'] + '.json')
        ancestor = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())
        ap = ancestor.workpaper
        require(reading['workpaper_sha256'] == workpaper_hash(ap)
                and reading['limitations'] == list(ap.limitations)
                and reading['reading_scope'] == ap.reading_scope.model_dump(mode='json')
                and reading['generation'] == (ap.generation.model_dump(mode='json') if ap.generation else None)
                and reading['review_calls'] == ([c.model_dump(mode='json') for c in ap.quality_review.calls]
                                                 if ap.quality_review else []), code + ': lineage projection mismatch')
        ad = project_workpaper_delivery(ap)
        targets = ({t['element'] for t in reading['enrichment']['targets']}
                   if reading['enrichment'] else set(workpaper_elements(ap)))
        gaps = [g for g in annual['information_gaps'] if g['reading_work_id'] == reading['work_id']]
        expected_gaps = [g for g in ad['information_gaps'] if g['element'] in targets or g.get('source_request_id')]
        require(len(gaps) == len(expected_gaps) and all(
            all(actual.get(k) == value for k, value in expected.items())
            for actual, expected in zip(gaps, expected_gaps, strict=True)), code + ': lineage gaps bypassed')
        lineage.append({'work_id': reading['work_id'], 'record_sha256': sha(path),
                        'workpaper_sha256': reading['workpaper_sha256'],
                        'limitations_sha256': digest(reading['limitations']), 'gap_count': len(gaps),
                        'superseded_by_review_work_id': reading.get('superseded_by_review_work_id')})
    require(seed_id in {r['work_id'] for r in lineage}, code + ': original seed absent from actual lineage')

    exported = reader.export((code,), export_root / code)
    require(exported['state'] == 'completed' and exported['profile_state'] == queried['state'],
            code + ': export incomplete')
    require(all(exported[k] == value for k, value in queried.items() if k not in {'state', 'action'}),
            code + ': complete query/export projection mismatch')
    target = Path(exported['export_directory'])
    require(read(target / 'annual_profiles.json')['profiles'] == [annual], code + ': full annual export mismatch')
    require((target / 'annual_profiles.md').read_text() == render_annual_profiles([annual]),
            code + ': safe annual markdown differs')
    exported_profile = [read(Path(p)) for p in exported['files'] if p.endswith('.json')
                        and Path(p).name not in {'annual_profiles.json', 'research_profiles.json', 'export_manifest.json'}]
    require(exported_profile == [profile], code + ': full on-disk query export differs')
    require([Path(p).read_text() for p in exported['files'] if Path(p).suffix == '.md'
             and Path(p).name not in {'annual_profiles.md', 'profiles.md'}] == [profile['workpaper_markdown']],
            code + ': on-disk workpaper markdown differs')
    research = read(target / 'research_profiles.json')
    safe, = research['profiles']
    elements = workpaper_element_payloads(raw['workpaper'])
    require(safe['delivery'] == delivery and safe['limitations'] == raw['workpaper']['limitations']
            and safe['source_element_statuses'] == {n: {'status': e['status'], 'limitations': e['limitations']}
                                                    for n, e in elements.items()}
            and safe['review']['calls'] == calls and safe['review']['status'] == quality.status,
            code + ': research export lost limits/gaps/review attribution')
    for artifact in (annual, profile, research, read(target / 'annual_profiles.json')):
        require(artifact['production_authorization'] == 'not_authorized', code + ': production boundary changed')
    require(research['research_only'] and research['formal_acceptance'] == 'not_assessed',
            code + ': research export changed acceptance boundary')
    fresh = CompanyProfileReadService(plan['output_root'])
    require(fresh.research_profile(code) == annual and fresh.query((code,)) == queried
            and fresh.query((code,), work_id=current_id) == queried, code + ': fresh instance differs')
    return {'instrument_id': code, 'state': 'passed', 'terminal_state': result['state'],
            'actual_work_id': current_id, 'original_work_id': seed_id,
            'actual_record': str(current_path), 'actual_record_sha256': sha(current_path),
            'original_record_sha256': sha(seed_path), 'review_policy': quality.policy_version,
            'review_status': quality.status, 'review_models': models,
            'review_call_attribution': [{k: c[k] for k in receipt_keys} for c in calls],
            'query_projection_sha256': digest(queried), 'annual_projection_sha256': digest(annual),
            'delivery_sha256': digest(delivery), 'delivery_counts': delivery['counts'],
            'annual_gap_count': len(annual['information_gaps']), 'lineage': lineage,
            'full_query_export_disk_fresh_equal': True, 'full_annual_export_disk_fresh_equal': True,
            'actual_raw_record_and_v10_author_preserved': True, 'limits_and_gaps_preserved': True}


def export_inventory(root: Path) -> list[dict]:
    entries = []
    require(root.stat().st_uid == os.getuid() and not root.is_symlink(), 'temporary root ownership changed')
    for path in sorted(root.rglob('*')):
        require(not path.is_symlink() and path.stat().st_uid == os.getuid(), 'foreign export entry')
        if path.is_file():
            entries.append({'path': str(path.relative_to(root)), 'bytes': path.stat().st_size, 'sha256': sha(path)})
        else:
            require(path.is_dir(), 'nonregular export entry')
    return entries


def clean_owned(root: Path, identity: tuple, entries: list[dict]) -> dict:
    require(root.parent == BAK.resolve() and root.name.startswith('company-profile-6gy-read-'), 'unsafe cleanup root')
    stat = root.stat()
    require((stat.st_dev, stat.st_ino, stat.st_uid) == identity, 'temporary root identity changed')
    require(export_inventory(root) == entries, 'exports changed before cleanup')
    checked = 0
    for proc in Path('/proc').iterdir():
        if not proc.name.isdigit() or int(proc.name) == os.getpid():
            continue
        try:
            if proc.stat().st_uid != os.getuid():
                continue
            refs = [proc / 'cwd', *list((proc / 'fd').iterdir())]
            for ref in refs:
                try:
                    target = Path(os.readlink(ref).removesuffix(' (deleted)'))
                except FileNotFoundError:
                    continue
                require(target != root and not target.is_relative_to(root), 'another process uses export root')
            require(str(root).encode() not in (proc / 'cmdline').read_bytes(), 'another process references export root')
            checked += 1
        except (FileNotFoundError, ProcessLookupError):
            continue
    for path in sorted(root.rglob('*'), key=lambda p: len(p.parts), reverse=True):
        if path.is_dir():
            path.rmdir()
        else:
            path.unlink()
    root.rmdir()
    return {'state': 'removed', 'root': str(root), 'ownership_and_identity_verified': True,
            'other_same_uid_processes_checked': checked, 'other_process_references': [],
            'source_hashes_verified_before_cleanup': True, 'files_removed': len(entries),
            'bytes_removed': sum(e['bytes'] for e in entries), 'root_exists_after': root.exists()}


def retry_before_export(value: dict) -> bool:
    """Permit correcting helper validation only when no company was exported."""
    return (value.get('schema_version') == SCHEMA and value.get('state') == 'failed'
            and value.get('companies') and all(r.get('error_type') == 'ValidationError' for r in value['companies'])
            and all(e['path'].startswith('logs/') for e in value.get('exports', []))
            and value.get('cleanup', {}).get('state') == 'removed')


def save(value: dict) -> None:
    # Never overwrite a completed verification or another author's evidence.
    if RECEIPT.exists():
        old = read(RECEIPT)
        require((old.get('schema_version') == SCHEMA and old.get('state') == 'waiting_for_six_terminal')
                or retry_before_export(old),
                'existing final actual-read-consistency-final.json is protected')
    with RECEIPT.open('w' if RECEIPT.exists() else 'x', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def main() -> int:
    sys.dont_write_bytecode = True
    require(BAK.is_mount() and os.access(BAK, os.W_OK | os.X_OK), 'QuoteBak must be mounted and writable')
    require(all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR')),
            'source scripts/quote_dev_env.sh first')
    prior = read(RECEIPT) if RECEIPT.exists() else None
    require(prior is None or (prior.get('schema_version') == SCHEMA
                             and prior.get('state') == 'waiting_for_six_terminal') or retry_before_export(prior),
            'existing final receipt protected; do not repeat the six exports')
    guard = ReadOnlyGuard()
    sys.addaudithook(guard)
    runtime_path = HERE / 'execution/runtime.json'
    runtime = read(runtime_path)
    final, reason = gate(runtime)
    evidence = {'schema_version': SCHEMA, 'checked_at': datetime.now(timezone.utc).isoformat(),
                'helper_sha256': sha(Path(__file__).resolve()), 'semantic_quality': 'not_assessed',
                'formal_acceptance': 'not_assessed', 'production_authorization': 'not_authorized',
                'business_entries_executed': 0, 'model_requests': 0, 'network_requests': 0,
                'runtime_sha256': sha(runtime_path), 'companies': []}
    if prior and retry_before_export(prior):
        evidence['prior_helper_validation_failure'] = {
            'receipt_sha256_before_update': sha(RECEIPT), 'checked_at': prior['checked_at'],
            'helper_sha256': prior['helper_sha256'], 'state': prior['state'],
            'affected_companies': [r['instrument_id'] for r in prior['companies']],
            'error_type': 'ValidationError', 'error': prior['companies'][0]['error'],
            'cause': 'helper used Python-mode validation for strict JSON records; fixed to model_validate_json',
            'read_owner_calls': 0, 'company_exports': 0, 'cleanup': prior['cleanup'],
            'denied_side_effect_attempts': prior['denied_side_effect_attempts'],
            'input_hashes_unchanged': prior['input_hashes_unchanged']}
    if INITIAL_RECEIPT.is_file():
        evidence['initial_failure_receipt'] = {'path': str(INITIAL_RECEIPT), 'sha256': sha(INITIAL_RECEIPT),
                                               'preserved_unchanged': True}
    if reason:
        evidence.update(state='waiting_for_six_terminal', verification_executed=False, reason=reason,
                        temporary_root_created=False)
        save(evidence)
        print(json.dumps({'state': evidence['state'], 'reason': reason}))
        return 2
    inputs = Inputs()
    root = None
    entries = []
    try:
        for path in (runtime_path, HERE / 'execution/final-status.json'):
            inputs.add(path)
        if INITIAL_RECEIPT.is_file():
            inputs.add(INITIAL_RECEIPT, evidence['initial_failure_receipt']['sha256'])
        manifest_path = HERE / 'engineering/input-manifest.json'
        inputs.add(manifest_path, runtime['input_manifest_sha256'])
        manifest = read(manifest_path)
        app = Path(runtime['app']).resolve()
        require(app.is_relative_to(BAK.resolve()) and app.is_dir(), 'private frozen app required')
        for name, expected in runtime['source_files'].items():
            path = (app / name).resolve()
            require(path.is_relative_to(app), 'source manifest escapes frozen app')
            inputs.add(path, expected)
        plans = {}
        for code in SIX:
            path = Path(runtime['plans'][code]['path'])
            inputs.add(path, runtime['plans'][code]['sha256'])
            plan = read(path)
            require(plan['instrument_ids'] == [code] and plan['action'] == 'review_batch', 'wrong actual plan')
            require(Path(plan['output_root']).resolve().is_relative_to(BAK.resolve()), 'nonprivate result root')
            inputs.output(Path(plan['output_root']))
            plans[code] = plan
        evidence.update(verification_executed=False, final_status_sha256=sha(HERE / 'execution/final-status.json'),
                        frozen_app=str(app), frozen_app_files_verified=len(runtime['source_files']))
        root = Path(tempfile.mkdtemp(prefix='company-profile-6gy-read-', dir=BAK)).resolve()
        stat = root.stat()
        root_identity = (stat.st_dev, stat.st_ino, stat.st_uid)
        os.environ['QUOTE_DEV_LOG_DIR'] = str(root / 'logs')
        bootstrap(app)
        evidence['verification_executed'] = True
        terminals = {row['instrument_id']: row for row in final['results']}
        for code in SIX:
            try:
                row = verify_company(code, manifest['records'][code], plans[code], terminals[code], inputs, root)
            except Exception as exc:
                row = {'instrument_id': code, 'state': 'failed', 'error_type': type(exc).__name__, 'error': str(exc)}
            evidence['companies'].append(row)
            print(json.dumps({'instrument_id': code, 'state': row['state'], 'error': row.get('error')}, ensure_ascii=False), flush=True)
        loaded = {name: str(Path(module.__file__).resolve()) for name, module in sys.modules.items()
                  if name.startswith(('research.', 'utils.')) and getattr(module, '__file__', None)}
        require(loaded and all(Path(p).is_relative_to(app) and Path(p) in inputs.files for p in loaded.values()),
                'application module came from outside the verified frozen app')
        evidence['loaded_frozen_modules'] = loaded
        evidence['state'] = 'passed' if all(r['state'] == 'passed' for r in evidence['companies']) else 'failed'
    except Exception as exc:
        evidence.update(state='failed', error_type=type(exc).__name__, error=str(exc))
    finally:
        logging.shutdown()
        try:
            inputs.verify()
            evidence['input_hashes_unchanged'] = True
            evidence['protected_input_files'] = len(inputs.files)
            evidence['protected_input_manifest_sha256'] = digest({str(p): h for p, h in inputs.files.items()})
            if root is not None:
                entries = export_inventory(root)
                evidence['exports'] = entries
                evidence['cleanup'] = clean_owned(root, root_identity, entries)
            inputs.verify()
        except Exception as exc:
            evidence.update(state='failed', cleanup_or_input_error=str(exc),
                            retained_temporary_root=str(root) if root and root.exists() else None)
        evidence['denied_side_effect_attempts'] = guard.denied
        evidence['guards'] = {'installed_before_application_imports': True, 'socket': 'deny_all',
                              'sqlite_connect': 'deny_all', 'database_files': 'deny_all',
                              'subprocesses': 'deny_all', 'writes': 'receipt_and_new_owned_export_root_only'}
        if guard.denied:
            evidence['state'] = 'failed'
        save(evidence)
    print(json.dumps({'state': evidence['state'], 'companies': len(evidence['companies']),
                      'receipt': str(RECEIPT), 'cleanup': evidence.get('cleanup')}, ensure_ascii=False))
    return 0 if evidence['state'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
