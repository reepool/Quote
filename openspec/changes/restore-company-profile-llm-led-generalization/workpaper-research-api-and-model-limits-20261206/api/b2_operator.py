"""6.GW fixed-package append operator; preview never writes the research root.

Reuses CompanyProfileResearchWriter and CompanyProfileReadService. No task,
provider, model, database, service restart, configuration or network operations.
The append action requires A's approval of the exact preview manifest.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
import types

REPO = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
BAK = REPO / 'data/QuoteBak'
MAIN = REPO / 'data/research/company_profile_research_v1_20261123'
GV = HERE.parent.parent / 'workpaper-repair-and-remaining-delivery-20261205'
PACKAGE = GV / 'delivery'
NS = 'company_profile_common_core.v1'
BASE_HASH = 'b1ccbbb42859ced6b3e216427249c1fea41eeece396e1f97acd17caa059d7542'
TARGETS = {
    '603882.SH': ('bp-work-e5a6bebd94a94f4a63528967', 'MC03',
        'p29业务变更项目及p20新增非主营披露的“不适用”不证所有业务均无变化。'),
    '300413.SZ': ('bp-work-5a3352186073d5b79917fa36', 'MC-F2',
        'source-0009的“不适用”为披露项目状态，不足以确认没有重大变化。'),
    '000157.SZ': ('bp-work-c16c047954cf06e9fc1e07d3', 'mc-n2',
        '合并范围变化和取得处置表状态有据，但“未发生变化”分句未确证；不自动删句。'),
    '300308.SZ': ('bp-work-7500960b8fc5def0eb594e82', 'MC-N1',
        '合并新增列表有据，但无重大变化分句仅有N/A披露状态依据；不自动删句。'),
}


def sha(value):
    return hashlib.sha256(value).hexdigest()


def digest(value):
    return sha(json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode())


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def save_once(path, value):
    path = Path(path)
    payload = json.dumps(value, ensure_ascii=False, indent=2) + '\n'
    if path.exists():
        if path.read_text(encoding='utf-8') != payload:
            raise ValueError('refuse different existing evidence: ' + str(path))
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('x', encoding='utf-8') as stream:
            stream.write(payload)


def files(root):
    return dict(sorted((str(p.relative_to(root)), sha(p.read_bytes()))
        for p in root.rglob('*') if p.is_file()))


def file_set_hash(manifest):
    return digest(sorted(manifest.items()))


def local_environment(*, append=False):
    """Same package stubs as the retained GV assembly, no package startup."""
    sys.dont_write_bytecode = True
    for key in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'):
        if os.environ.get(key) != str(BAK):
            raise ValueError('source scripts/quote_dev_env.sh first')
    if not os.path.ismount(BAK) or not os.access(BAK, os.W_OK):
        raise ValueError('QuoteBak must be mounted and writable')

    def guard(event, args):
        if (event in {'socket.connect', 'socket.getaddrinfo', 'socket.bind',
                      'sqlite3.connect', 'subprocess.Popen', 'os.system', 'os.fork',
                      'os.posix_spawn', 'os.exec'}):
            raise PermissionError('6.GW local operator denies ' + event)
        paths = []
        if event == 'open' and (args[2] or 0) & (
            os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
        ):
            paths = [args[0]]
        elif event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.truncate'}:
            paths = [args[0]]
        elif event in {'os.rename', 'os.link'}:
            paths = args[:2]
        elif event == 'os.symlink':
            paths = [args[1]]  # Source is an explicitly read-only reference.
        for value in paths:
            if isinstance(value, int):
                continue
            target = Path(os.fsdecode(value))
            if not target.is_absolute() and event in {'os.remove', 'os.rmdir', 'os.chmod'}:
                directory_fd = args[1] if event != 'os.chmod' else args[2]
                if isinstance(directory_fd, int) and directory_fd >= 0:
                    target = Path(os.readlink('/proc/self/fd/' + str(directory_fd))) / target
            # Unlinking a preview symlink deletes the link, not its main-root target.
            target = (target.parent.resolve() / target.name if event == 'os.remove' else target.resolve())
            allowed = (target.is_relative_to(HERE) or (
                target.is_relative_to(BAK) and
                target.relative_to(BAK).parts[0].startswith('company-profile-6gw-b2-')))
            if append:
                allowed = allowed or target.is_relative_to(MAIN / NS)
            if not allowed:
                raise PermissionError('6.GW write boundary: ' + str(target))
    sys.addaudithook(guard)
    for name in ('research', 'research.company_profile', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(REPO.joinpath(*name.split('.')))]
        sys.modules[name] = module
    sys.modules['utils'].date_utils_logger = logging.getLogger('6gw-b2-offline')
    sys.path.insert(0, str(REPO))


def source_records():
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    values = {}
    for path in sorted((PACKAGE / 'records').glob('*.json')):
        raw = path.read_bytes()
        record = CompanyProfileRuntimeRecordV3.model_validate_json(raw)
        if path.name != record.work_id + '.json' or record.work_id in values:
            raise ValueError('invalid or duplicate source record filename')
        if record.model_dump_json(indent=2).encode() != raw:
            raise ValueError('writer serialization differs from approved source: ' + path.name)
        values[record.work_id] = (record, path)
    if len(values) != 46:
        raise ValueError('fixed GV package no longer has 46 lineage records')
    return values


def safe_records(original):
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_elements, workpaper_fact_hash
    from research.company_profile.workpaper_delivery import bind_workpaper_use_review
    reference = HERE / 'a-uncertainty-decisions.json'
    decisions = []
    for code, (work_id, fid, reason) in TARGETS.items():
        record = original[work_id][0]
        fact = next(f for group in workpaper_elements(record.workpaper).values()
            for f in group.facts if f.fact_id == fid)
        if record.report.instrument_id != code:
            raise ValueError('A decision stock mismatch')
        decisions.append(dict(instrument_id=code, work_id=work_id, fact_id=fid,
            fact_sha256=workpaper_fact_hash(fact), evidence_ids=list(fact.evidence_ids),
            disposition='source_only', reason=reason,
            limitation='该整对象含尚未确证的经济断言，仅供原文参考，不作为已确认确定结论；'
                '未认定整对象为硬错误，不删句、不补推断，其他内容及历史评分保持。'))
    save_once(reference, dict(card='6.GW', authority='A explicit source adjudication in task instructions',
        new_source_checks_by_B=0, source_GV_quality_sha256=sha((GV / 'quality.json').read_bytes()),
        decisions=decisions))
    effective = dict(original)
    writer = CompanyProfileResearchWriter(HERE / 'safe-records')
    for decision in decisions:
        work_id = decision['work_id']
        record, _ = original[work_id]
        paper = record.workpaper
        use = (paper.use_review.model_dump(mode='json') if paper.use_review else dict(
            report=record.report.model_dump(mode='json'), reviewer='A source adjudication; B2 exact binding',
            reference=str(reference), reference_sha256=sha(reference.read_bytes()), decisions=[]))
        previous = list(use['decisions'])
        if any(d['fact_id'] == decision['fact_id'] for d in previous):
            raise ValueError('new uncertainty decision conflicts with existing decision')
        use['decisions'] = previous + [{k: v for k, v in decision.items() if k not in {'instrument_id', 'work_id'}}]
        safe_paper = bind_workpaper_use_review(paper, use)
        before, after = paper.model_dump(mode='json'), safe_paper.model_dump(mode='json')
        before.pop('use_review', None)
        after.pop('use_review', None)
        if before != after or safe_paper.use_review.decisions[:len(previous)] != (
            paper.use_review.decisions if paper.use_review else ()
        ):
            raise ValueError('authored content or prior use decision changed')
        payload = record.model_dump(mode='json')
        payload['workpaper'] = safe_paper.model_dump(mode='json')
        safe = CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(payload, ensure_ascii=False))
        path = writer.output_root / (work_id + '.json')
        if path.exists():
            if path.read_bytes() != safe.model_dump_json(indent=2).encode():
                raise ValueError('safe copy already differs')
        else:
            writer.persist(safe)
        effective[work_id] = (safe, path)
    return effective


def overlay(root):
    """Only directory entries link old data; never copy the 555-file root."""
    target = root / NS
    target.mkdir(parents=True)
    for path in (MAIN / NS).iterdir():
        (target / path.name).symlink_to(path, target_is_directory=path.is_dir())


def preflight(main_files, increments):
    """Exact fixed baseline plus zero or more exact, resumable append records."""
    now = files(MAIN)
    expected_additions = {row['target']: row['sha256'] for row in increments}
    if any(now.get(path) != checksum for path, checksum in main_files.items()):
        raise ValueError('original main file changed or missing')
    for path, checksum in now.items():
        if path not in main_files and expected_additions.get(path) != checksum:
            raise ValueError('unapproved extra or different main file: ' + path)
    for path, checksum in expected_additions.items():
        full = MAIN / path
        if full.is_symlink() or (full.exists() and sha(full.read_bytes()) != checksum):
            raise ValueError('same filename contains different bytes: ' + path)
    return now


def check_protections(batch):
    by_code = {p['instrument_id']: p for p in batch['profiles']}
    proofs = {}
    for code, (work_id, fid, _) in TARGETS.items():
        entry = next(e for e in by_code[code]['facts']
            if e['reading_work_id'] == work_id and e['fact_id'] == fid)
        if not (entry['state'] == 'source_only' and entry['fact'] is None and entry['reasons']):
            raise ValueError('uncertain object still exposed as confirmed: ' + code)
        proofs[code] = dict(work_id=work_id, fact_id=fid, state=entry['state'], reasons=entry['reasons'])
    iron = by_code['600125.SH']
    if sum(e['reading_work_id'] == 'bp-work-d74e4b149933b7e7f87e792e' and e['fact'] is not None
        for e in iron['facts']) != 16:
        raise ValueError('Tielong independent16 disappeared')
    sgit = by_code['600131.SH']
    if any(e['fact_id'] == 'F-REV-002' and e['fact'] is not None for e in sgit['facts']):
        raise ValueError('SGIT known bad relation reappeared')
    for code in ('601555.SH', '600548.SH', '001979.SZ'):
        if any(r['review_status'] != 'not_reviewed' for r in by_code[code]['readings']):
            raise ValueError('pending draft promoted: ' + code)
    optical = next(e for e in by_code['300308.SZ']['facts'] if e['fact_id'] == 'F-OD-02'
        and e['reading_work_id'] == TARGETS['300308.SZ'][0])
    if optical['fact'] is None or len(optical['fact']['metrics']) != 4:
        raise ValueError('existing metric-only protection lost')
    return dict(uncertainty_objects=proofs, Tielong_independent16=True,
        SGIT_source_only=True, optical_metric4_excluded_other4_retained=True,
        three_pending_stay_not_reviewed=True)


def preview(manifest_path, expected_path):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter
    started = time.monotonic()
    main_files = files(MAIN)
    if len(main_files) != 555 or file_set_hash(main_files) != BASE_HASH:
        raise ValueError('main root is not the protected GV 555-file baseline')
    original = source_records()
    effective = safe_records(original)
    expected = read(PACKAGE / 'api-batch.json')
    stocks = expected['requested_instrument_ids']
    increments = [dict(instrument_id=r.report.instrument_id, work_id=r.work_id,
        source=str(path.relative_to(REPO)), target=NS + '/' + path.name,
        sha256=sha(path.read_bytes()), size_bytes=path.stat().st_size,
        new_GW_use_review=r.work_id in {t[0] for t in TARGETS.values()})
        for r, path in effective.values()]
    preflight(main_files, increments)
    evidence = dict(card='6.GW', state='preview', main_root=str(MAIN),
        baseline_files=main_files, baseline_sha256=BASE_HASH, stocks=stocks,
        increments=increments, source_GV_files=files(PACKAGE),
        model_calls=0, main_writes=0, LAN_requests=0)
    with TemporaryDirectory(prefix='company-profile-6gw-b2-preview-', dir=BAK) as temp:
        tmp = Path(temp)
        root = tmp / 'overlay'
        overlay(root)
        reader = CompanyProfileReadService(root)
        cold = time.monotonic()
        before_catalog = reader.research_profile_catalog()
        print('old99 catalog loaded', flush=True)
        evidence['cold_old_catalog_seconds'] = time.monotonic() - cold
        evidence['old_companies'] = before_catalog['total']
        old_ids = [p['instrument_id'] for p in before_catalog['profiles']]
        old_batch = reader.research_profiles(old_ids)
        old_hashes = {p['instrument_id']: digest(p) for p in old_batch['profiles']}
        writer = CompanyProfileResearchWriter(root)
        for record, path in effective.values():
            target = writer.output_root / path.name
            if target.exists():
                raise ValueError('preview attempted overwrite of original main record')
            result = writer.persist(record)
            if result.read_bytes() != path.read_bytes():
                raise ValueError('writer changed source serialization')
        batch = reader.research_profiles(stocks)
        print('new20 projected', flush=True)
        evidence['after_companies'] = reader.research_profile_catalog()['total']
        evidence['increment_records'] = len(increments)
        evidence['same_reader_sees_append_without_restart'] = batch['delivered'] == 20
        evidence['protections'] = check_protections(batch)
        previous = {p['instrument_id']: p for p in expected['profiles']}
        delta = []
        for profile in batch['profiles']:
            code = profile['instrument_id']
            prior = previous[code]
            old = {(e['reading_work_id'], e['fact_id']): e for e in prior['facts']}
            now = {(e['reading_work_id'], e['fact_id']): e for e in profile['facts']}
            changed = {(TARGETS[code][0], TARGETS[code][1])} if code in TARGETS else set()
            delta.append(dict(instrument_id=code, before_fact_entries=len(old), after_fact_entries=len(now),
                reading_ids_preserved=[r['work_id'] for r in prior['readings']] == [r['work_id'] for r in profile['readings']],
                non_target_entries_equal=all(now.get(k) == v for k, v in old.items() if k not in changed),
                expected_GV_profile_sha256=digest(prior), GW_profile_sha256=digest(profile)))
        evidence['projection_deltas'] = delta
        evidence['lineage_blockers'] = [r for r in delta if not r['reading_ids_preserved'] or not r['non_target_entries_equal']]
        if evidence['lineage_blockers']:
            evidence['state'] = 'blocked_exact_lineage_no_main_writes'
        else:
            fresh = CompanyProfileReadService(root)
            if fresh.research_profiles(stocks) != batch:
                raise ValueError('fresh reader differs')
            query = reader.query(stocks)
            export = reader.export(stocks, export_directory=tmp / 'export')
            if export['profiles'] != query['profiles'] or read(tmp / 'export/annual_profiles.json')['profiles'] != batch['profiles']:
                raise ValueError('query/export differs from annual profile')
            if fresh.query(stocks) != query:
                raise ValueError('fresh query differs')
            evidence['query_export_fresh_equal'] = True
            evidence['API_verification'] = 'A owns actual LAN batch, details and catalog; not repeated by B2'
            evidence['state'] = 'ready_for_A_preview_review_no_main_writes'
            print('query/export/fresh equal', flush=True)
        current_old = reader.research_profiles(old_ids)
        evidence['old99_full_detail_projections_unchanged'] = all(
            digest(p) == old_hashes[p['instrument_id']] for p in current_old['profiles'])
        if not evidence['old99_full_detail_projections_unchanged']:
            raise ValueError('an original company projection changed')
        evidence['expected_batch_sha256'] = digest(batch)
        evidence['per_stock_expected_sha256'] = {p['instrument_id']: digest(p) for p in batch['profiles']}
        save_once(expected_path, batch)
    if files(MAIN) != main_files or files(PACKAGE) != evidence['source_GV_files']:
        raise ValueError('main or original GV package changed during preview')
    evidence['baseline_unchanged_after_preview'] = True
    evidence['elapsed_seconds'] = round(time.monotonic() - started, 3)
    evidence['temporary_overlay_removed'] = True
    evidence['operator_sha256'] = sha(Path(__file__).read_bytes())
    evidence['expected_batch_path'] = str(expected_path.relative_to(REPO))
    save_once(manifest_path, evidence)
    print(json.dumps({k: evidence[k] for k in ('state', 'old_companies', 'after_companies',
        'increment_records', 'elapsed_seconds', 'main_writes', 'model_calls')}, ensure_ascii=False))


def append(approval, manifest_path):
    """A only: exact, resumable additions; original writer owns persistence."""
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3, CompanyProfileResearchWriter
    manifest = read(manifest_path)
    approved = read(approval)
    if (manifest['state'] != 'ready_for_A_preview_review_no_main_writes'
        or approved.get('card') != '6.GW' or approved.get('authorized') is not True
        or approved.get('operator_sha256') != sha(Path(__file__).read_bytes())
        or approved.get('preview_sha256') != sha(manifest_path.read_bytes())):
        raise ValueError('A approval must match the ready preview and exact operator')
    if files(PACKAGE) != manifest['source_GV_files']:
        raise ValueError('original GV package changed')
    rows = manifest['increments']
    for row in rows:
        if sha((REPO / row['source']).read_bytes()) != row['sha256']:
            raise ValueError('approved source changed')
    preflight(manifest['baseline_files'], rows)
    writer = CompanyProfileResearchWriter(MAIN)
    added, existing = [], []
    for row in rows:
        target = MAIN / row['target']
        preflight(manifest['baseline_files'], rows)
        if target.exists():
            existing.append(row['target'])
            continue
        record = CompanyProfileRuntimeRecordV3.model_validate_json((REPO / row['source']).read_bytes())
        if record.work_id != row['work_id'] or record.model_dump_json(indent=2).encode() != (REPO / row['source']).read_bytes():
            raise ValueError('approved original writer payload changed')
        writer._write_gate = lambda target=target: not target.exists() and not target.is_symlink()
        path = writer.persist(record)
        if sha(path.read_bytes()) != row['sha256']:
            raise ValueError('written record differs')
        added.append(row['target'])
    now = preflight(manifest['baseline_files'], rows)
    if len(now) != len(manifest['baseline_files']) + len(rows):
        raise ValueError('append has not completed the approved exact file set')
    print(json.dumps(dict(state='exact_append_completed', newly_appended=added,
        same_existing_skipped=existing, old555_unchanged=True, model_calls=0, LAN_requests=0,
        main_files=len(now)), ensure_ascii=False))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('preview', 'append'))
    parser.add_argument('--approval', type=Path)
    parser.add_argument('--preview-result', type=Path, default=HERE / 'b2-preview-reader-fix.json')
    parser.add_argument('--expected-batch', type=Path, default=HERE / 'expected-api-batch-reader-fix.json')
    arguments = parser.parse_args()
    if arguments.action == 'append' and arguments.approval is None:
        parser.error('append requires --approval from A')
    for path in (arguments.preview_result, arguments.expected_batch):
        if path.resolve().parent != HERE or path.suffix != '.json':
            parser.error('preview result and expected batch must be JSON files in this api directory')
    if arguments.preview_result.resolve() == arguments.expected_batch.resolve():
        parser.error('preview result and expected batch must be distinct')
    local_environment(append=arguments.action == 'append')
    if arguments.action == 'preview':
        preview(arguments.preview_result.resolve(), arguments.expected_batch.resolve())
    else:
        append(arguments.approval, arguments.preview_result.resolve())
