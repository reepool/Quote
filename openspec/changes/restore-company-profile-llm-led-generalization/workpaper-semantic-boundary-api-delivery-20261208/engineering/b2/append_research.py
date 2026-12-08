"""6.HH exact HG append preparation; plan/verify are read-only, preview isolated.

Only A executes `append --approved-manifest-sha256 HASH` after reviewing preview.
The original writer/read owner supplies all persistence and profile semantics.
No model, network, database, service, configuration or source-record changes.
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
CHANGE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization'
SOURCE = CHANGE / 'workpaper-original-eleven-research-delivery-20261208/delivery'
MAIN = REPO / 'data/research/company_profile_research_v1_20261123'
BAK = REPO / 'data/QuoteBak'
NS = 'company_profile_common_core.v1'
BASE_HASH = '1b91b8f5406a6a2544f26767c3ff5bc7967e42e1b1a2947284652df9404508f9'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def save(path, value):
    payload = json.dumps(value, ensure_ascii=False, indent=2) + '\n'
    if path.exists():
        if path.read_text(encoding='utf-8') != payload:
            raise ValueError('evidence exists with different content: ' + str(path))
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as stream:
        stream.write(payload)


def files(root):
    return {str(p.relative_to(REPO)): sha(p) for p in sorted(root.rglob('*')) if p.is_file()}


def environment(append=False):
    """Reuse GW's offline import strategy and enforce the B2 write boundary."""
    sys.dont_write_bytecode = True
    if not os.path.ismount(BAK) or not os.access(BAK, os.W_OK):
        raise ValueError('QuoteBak must be mounted and writable')
    if any(os.environ.get(k) != str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR')):
        raise ValueError('source scripts/quote_dev_env.sh first')

    def guard(event, args):
        if event in {'socket.connect', 'socket.getaddrinfo', 'socket.bind', 'sqlite3.connect',
                     'subprocess.Popen', 'os.system', 'os.fork', 'os.posix_spawn', 'os.exec'}:
            raise PermissionError('6.HH local-only boundary: ' + event)
        paths = []
        if event == 'open' and (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            paths = [args[0]]
        elif event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.chmod', 'os.truncate'}:
            paths = [args[0]]
        elif event in {'os.rename', 'os.link'}:
            paths = args[:2]
        elif event == 'os.symlink':
            paths = [args[1]]
        for value in paths:
            if isinstance(value, int):
                continue
            target = Path(os.fsdecode(value))
            if not target.is_absolute() and event in {'os.remove', 'os.rmdir', 'os.chmod'}:
                fd = args[2] if event == 'os.chmod' else args[1]
                if isinstance(fd, int) and fd >= 0:
                    target = Path(os.readlink('/proc/self/fd/' + str(fd))) / target
            # unlinking an overlay link must never resolve to its read-only origin.
            target = target.parent.resolve() / target.name if event == 'os.remove' else target.resolve()
            allowed = target.is_relative_to(HERE) or (target.is_relative_to(BAK) and
                target.relative_to(BAK).parts[0].startswith('company-profile-6hh-b2-'))
            if append:
                allowed = allowed or target == MAIN / NS or target.parent == MAIN / NS
            if not allowed:
                raise PermissionError('6.HH write denied: ' + str(target))
    sys.addaudithook(guard)
    for name in ('research', 'research.company_profile', 'utils'):
        module = types.ModuleType(name)
        module.__path__ = [str(REPO.joinpath(*name.split('.')))]
        sys.modules[name] = module
    sys.modules['utils'].date_utils_logger = logging.getLogger('6hh-b2-offline')
    sys.path.insert(0, str(REPO))


def source():
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper_review import workpaper_hash
    reader = CompanyProfileReadService(SOURCE)
    records, versions = reader._validated_snapshot()
    expected = read(SOURCE / 'export/annual_profiles.json')['profiles']
    stocks = [p['instrument_id'] for p in expected]
    by_id = {r.work_id: r for r in records}
    if len(records) != 48 or len(versions) != 48 or len(by_id) != 48 or len(set(stocks)) != 20:
        raise ValueError('HG must remain exactly 20 stocks / 48 valid records')
    if {r.report.instrument_id for r in records} != set(stocks):
        raise ValueError('source stock scope differs')
    if reader.research_profiles(stocks)['profiles'] != expected:
        raise ValueError('current source reader differs from the guarded HG export')
    linked = set()
    for profile in expected:
        for row in profile['readings']:
            record = by_id[row['work_id']]
            if record.report.instrument_id != profile['instrument_id'] or workpaper_hash(record.workpaper) != row['workpaper_sha256']:
                raise ValueError('readable parent/workpaper hash differs')
            linked.add(record.work_id)
    if linked != set(by_id) or sum(x['fact'] is not None for p in expected for x in p['facts']) != 854:
        raise ValueError('HG full lineage / 854 current objects not preserved')
    return by_id, stocks, expected


def preflight(manifest, root=MAIN):
    """Permit only original bytes and exact approved increments, including resume."""
    before = manifest['baseline_files']
    current = (files(MAIN) if root == MAIN else {
        str((MAIN / p.relative_to(root)).relative_to(REPO)): sha(p)
        for p in root.rglob('*') if p.is_file()})
    allowed = {r['target']: r['sha256'] for r in manifest['increments']}
    if any(current.get(p) != h for p, h in before.items()):
        raise ValueError('protected original file changed/missing')
    if any(p not in before and allowed.get(p) != h for p, h in current.items()):
        raise ValueError('unapproved extra/different target file')
    for row in manifest['increments']:
        target = root / NS / (row['work_id'] + '.json')
        if target.is_symlink() or (target.exists() and sha(target) != row['sha256']):
            raise ValueError('same workID conflict or target symlink: ' + row['work_id'])
    return current


def plan():
    records, stocks, expected = source()
    baseline = files(MAIN)
    if len(baseline) != 601 or hashlib.sha256(json.dumps(baseline, sort_keys=True).encode()).hexdigest() != BASE_HASH:
        raise ValueError('main root differs from protected 601-file baseline')
    from research.company_profile.reads import CompanyProfileReadService
    main = CompanyProfileReadService(MAIN)
    old_records, _ = main._validated_snapshot()
    old_stocks = sorted(main._latest_by_instrument(records=old_records))
    if len(old_stocks) != 119 or set(old_stocks) & set(stocks):
        raise ValueError('old119 scope changed or HG stock already exists: A adjudication required')
    increments = []
    for work_id, record in sorted(records.items()):
        path = SOURCE / NS / (work_id + '.json')
        if record.model_dump_json(indent=2).encode() != path.read_bytes():
            raise ValueError('source bytes differ from original writer serialization')
        increments.append(dict(instrument_id=record.report.instrument_id, work_id=work_id,
            source=str(path.relative_to(REPO)), target=str((MAIN / NS / path.name).relative_to(REPO)),
            sha256=sha(path), bytes=path.stat().st_size, target_state='missing'))
    result = dict(card='6.HH', state='read_only_plan', operator_sha256=sha(Path(__file__)),
        source_root=str(SOURCE), source_files=files(SOURCE), main_root=str(MAIN),
        baseline_files=baseline, baseline_aggregate_sha256=BASE_HASH,
        old_stocks=old_stocks, stocks=stocks, increments=increments,
        target_missing=[r['target'] for r in increments], source_projection_sha256=digest(expected),
        stock_projections={p['instrument_id']: dict(sha256=digest(p),
            reading_ids=[r['work_id'] for r in p['readings']],
            current_objects=sum(x['fact'] is not None for x in p['facts']),
            information_gaps_sha256=digest(p['information_gaps']),
            suggested_acquisitions_sha256=digest(p['suggested_acquisitions'])) for p in expected},
        old_projection_sha256={c: digest(main._research_profile(c, records=old_records)) for c in old_stocks},
        main_writes=0, model_calls=0, network_calls=0)
    preflight(result)
    return result, records, expected


def append_records(root, manifest, records):
    from research.company_profile.runtime import CompanyProfileResearchWriter
    added, existing = [], []
    writer = CompanyProfileResearchWriter(root)
    for row in manifest['increments']:
        target = root / NS / (row['work_id'] + '.json')
        if target.exists():
            if target.is_symlink() or sha(target) != row['sha256']:
                raise ValueError('target changed before idempotent skip')
            existing.append(row['work_id'])
            continue
        if target.with_suffix('.tmp').exists() or target.with_suffix('.tmp').is_symlink():
            raise ValueError('writer temporary path already occupied')
        writer._write_gate = lambda p=target: not p.exists() and not p.is_symlink()
        path = writer.persist(records[row['work_id']])
        if sha(path) != row['sha256']:
            raise ValueError('writer changed approved bytes')
        added.append(row['work_id'])
    return dict(added=added, identical_existing_skipped=existing)


def verify(root, manifest, expected):
    from research.company_profile.reads import CompanyProfileReadService
    reader = CompanyProfileReadService(root)
    batch = reader.research_profiles(manifest['stocks'])
    if batch['profiles'] != expected or batch['delivered'] != 20:
        raise ValueError('new20 batch differs from guarded HG projection')
    snapshot = reader._validated_snapshot()[0]
    # research_profile() delegates directly to this original detail owner with
    # the same validated snapshot. Avoid cloning all649 records20extra times.
    if any(reader._research_profile(p['instrument_id'], records=snapshot) != p for p in expected):
        raise ValueError('new20 detail differs from batch')
    if any(digest(reader._research_profile(c, records=snapshot)) != h
           for c, h in manifest['old_projection_sha256'].items()):
        raise ValueError('old119 projection changed')
    catalog = reader.research_profile_catalog()
    if catalog['total'] != 139 or set(p['instrument_id'] for p in catalog['profiles']) != set(manifest['old_stocks'] + manifest['stocks']):
        raise ValueError('combined catalog differs')
    now = preflight(manifest, root)
    if len(now) != 649:
        raise ValueError('expected 601 protected files plus 48 exact increments')
    return dict(new20_detail_batch_equal_HG=True, complete48_reading_lineage_preserved=True,
        old119_projections_unchanged=True, old601_bytes_unchanged=True, current_objects=854,
        all_HG_use_review_and_gaps_preserved=True, catalog_total=139, files=649)


def preview(manifest_path):
    started = time.monotonic()
    print('6.HH: read-only source / protected main baseline', file=sys.stderr, flush=True)
    manifest, records, expected = plan()
    print('6.HH: exact48 append in temporary overlay', file=sys.stderr, flush=True)
    with TemporaryDirectory(prefix='company-profile-6hh-b2-', dir=BAK) as folder:
        root = Path(folder) / 'overlay'
        target = root / NS
        target.mkdir(parents=True)
        # The601 protected files also include28 root sidecars and5 nested
        # checkpoints. Link every file individually so rglob verifies them too.
        for relative in manifest['baseline_files']:
            path = REPO / relative
            link = root / path.relative_to(MAIN)
            link.parent.mkdir(parents=True, exist_ok=True)
            link.symlink_to(path)
        first = append_records(root, manifest, records)
        print('6.HH: original reader new20 / old119 / catalog verification', file=sys.stderr, flush=True)
        proof = verify(root, manifest, expected)
        second = append_records(root, manifest, records)
        if first['added'] != [r['work_id'] for r in manifest['increments']] or second['added'] or len(second['identical_existing_skipped']) != 48:
            raise ValueError('isolated append/idempotence failed')
    if files(MAIN) != manifest['baseline_files'] or files(SOURCE) != manifest['source_files']:
        raise ValueError('main/source drift during preview')
    manifest.update(state='ready_for_A_exact_append', verification=proof,
        isolated_first_append_records=48, isolated_second_append_records=0,
        isolated_second_identical_skips=48, temporary_overlay_removed=True,
        elapsed_seconds=round(time.monotonic() - started, 3))
    if manifest['operator_sha256'] != sha(Path(__file__)):
        raise ValueError('operator changed during preview: preserve this run, then review current code')
    save(manifest_path, manifest)
    return dict(state=manifest['state'], manifest_sha256=sha(manifest_path), **proof, main_writes=0)


def load_manifest(path):
    manifest = read(path)
    if manifest['state'] != 'ready_for_A_exact_append' or manifest['operator_sha256'] != sha(Path(__file__)):
        raise ValueError('A must review preview for the exact current operator')
    if files(SOURCE) != manifest['source_files']:
        raise ValueError('HG source changed')
    records, stocks, expected = source()
    if stocks != manifest['stocks'] or digest(expected) != manifest['source_projection_sha256']:
        raise ValueError('HG projection changed')
    return manifest, records, expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('plan', 'preview', 'append', 'verify'), nargs='?', default='plan')
    parser.add_argument('--manifest', type=Path, default=HERE / 'preview.json')
    parser.add_argument('--approved-manifest-sha256', help='A-reviewed exact preview SHA, only for explicit append')
    args = parser.parse_args()
    if args.manifest.resolve().parent != HERE or args.manifest.suffix != '.json':
        parser.error('manifest must be a JSON path in this B2 directory')
    environment(append=args.action == 'append')
    if args.action == 'plan':
        result = plan()[0]
    elif args.action == 'preview':
        result = preview(args.manifest)
    else:
        if args.action == 'append' and (not args.approved_manifest_sha256 or sha(args.manifest) != args.approved_manifest_sha256):
            raise ValueError('explicit A-reviewed manifest SHA required')
        manifest, records, expected = load_manifest(args.manifest)
        preflight(manifest)
        if args.action == 'append':
            result = append_records(MAIN, manifest, records)
            result.update(verify(MAIN, manifest, expected))
            result.update(state='exact_local_append_completed', model_calls=0, network_calls=0)
        else:
            result = dict(state='read_only_verification_passed', **verify(MAIN, manifest, expected))
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
