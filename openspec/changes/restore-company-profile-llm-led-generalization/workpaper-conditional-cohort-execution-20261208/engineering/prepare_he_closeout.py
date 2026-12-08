"""Offline HE closeout: inspect -> deliver -> archive. NO cleanup operation.

Use quote_dev_env.sh + Quote Python -B. Reads original HE roots in place;
uses the executed sealed Writer/ReadService, never the repaired working tree.
Only new CARD/delivery and CARD/execution outputs are permitted. Originals,
main research roots, scores, paid authority and production are never modified.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import io
import json
import os
import sys
import tarfile
from pathlib import Path

REPO = Path('/home/python/Quote')
ROOT = REPO / 'data/QuoteBak/company-profile-6hc-b2-6he-run-V8RZfAPr'
A_ROOT = REPO / 'data/QuoteBak/company-profile-6he-a-TzcumM7n'
HERE = Path(__file__).resolve().parent
CARD = HERE.parent
DELIVERY = CARD / 'delivery'
EXECUTION = CARD / 'execution'
BASE = CARD.parent / 'workpaper-hosted-prospective20-20261207/execution'
NAMESPACE = 'company_profile_common_core.v1'


def offline(event, args):
    if (event.startswith('socket.') and event not in {'socket.__new__', 'socket.gethostname'}
            or event in {'http.client.connect', 'http.client.send', 'subprocess.Popen', 'os.system', 'os.posix_spawn'}):
        raise PermissionError('HE closeout is offline only')
    if event == 'open' and isinstance(args[0], (str, bytes, os.PathLike)):
        writing = any(c in (args[1] or '') for c in 'wax+') or (args[2] or 0) & (
            os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC)
        if writing:
            path = Path(os.fsdecode(args[0])).resolve()
            if not any(path.is_relative_to(p) for p in (DELIVERY, EXECUTION)):
                raise PermissionError('write outside isolated HE closeout outputs')
    if event in {'os.remove', 'os.rmdir'}:
        raise PermissionError('no cleanup authorization in this script')


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def encoded(value):
    return (json.dumps(value, ensure_ascii=False, indent=2) + '\n').encode()


def write(path, value):
    with path.open('xb') as stream:
        stream.write(encoded(value))


def request_body(receipt, field):
    decoder = json.JSONDecoder()
    for message in receipt['request']['messages']:
        if message['role'] != 'user':
            continue
        content = message['content']
        for offset, char in enumerate(content):
            if char != '{':
                continue
            try:
                value, end = decoder.raw_decode(content[offset:])
            except ValueError:
                continue
            if isinstance(value, dict) and field in value and not content[offset + end:].strip():
                return value
    raise ValueError('original request is missing ' + field)


def jiangsu_material():
    base = ROOT / 'companies/600919.SH'
    run = base / 'checkpoints/executions/6hc-ordinary-600919.SH'
    navigation_path, extraction_path = run / 'receipts/001.json', run / 'receipts/002.json'
    navigation, extraction = read(navigation_path), read(extraction_path)
    selected = json.loads(navigation['response']['choices'][0]['message']['content'])['selected_section_ids']
    actual = request_body(extraction, 'source_text')
    paper = read(base / 'output' / NAMESPACE / 'bp-work-1288ff6c6229f158f1c63389.json')['workpaper']
    if actual['reading_scope'] != paper['reading_scope'] or actual['report'] != paper['report']:
        raise ValueError('Jiangsu saved draft and actual extraction input differ')
    quotes = [span['quote'] for evidence in paper['evidence'] for span in evidence['source_spans']]
    if not actual['source_text'] or not quotes or not all(quote in actual['source_text'] for quote in quotes):
        raise ValueError('original Jiangsu receipt does not retain the complete supplied draft material')
    scope_ids = [row['section_id'] for row in actual['reading_scope']['sections']]
    if not set(scope_ids) <= set(selected):
        raise ValueError('Jiangsu original selection/scope differs')
    return dict(selection_receipt=str(navigation_path), selection_receipt_sha256=sha(navigation_path),
        extraction_receipt=str(extraction_path), extraction_receipt_sha256=sha(extraction_path),
        original_selected_section_ids=selected, effective_reading_scope=actual['reading_scope'],
        actual_source_text_characters=len(actual['source_text']), checked_source_spans=len(quotes),
        actual_source_text_preserved_in_full='runtime/companies/600919.SH/execution/receipts/002.json:request',
        all_saved_draft_quotes_present=True,
        reconstruction='Keep all original selection IDs/bounds from raw001, not only filtered reading_scope; raw002 retains the complete actual source_text. Original native/PDF pins and sealed source are retained by seal + HC base/overlay. B2 owns the independent reconstruction proof.')


def inventory():
    group, seal = read(ROOT / 'group-terminal.json'), read(ROOT / 'seal.json')
    if group['state'] != 'terminal' or group['in_flight'] or len(group['results']) != 11:
        raise ValueError('requires the exact closed eleven-entry HE run')
    complete = {row['instrument_id'] for row in group['results'] if row['success']}
    if len(complete) != 9 or {'600919.SH', '600787.SH'} & complete:
        raise ValueError('expected nine complete + Jiangsu pending + Zhongchu no draft')
    codes = [code for code in seal['order'] if code in complete or code == '600919.SH']
    receipts = sorted((ROOT / 'companies').glob('*/checkpoints/executions/*/receipts/*.json'))
    if len(receipts) != 113:
        raise ValueError('exact original 113 request receipts required')
    records = {}
    for code in codes:
        source = A_ROOT / 'safe-920029' if code == '920029.BJ' else ROOT / 'companies' / code / 'output'
        records[code] = sorted((source / NAMESPACE).glob('*.json'))
        if not records[code]:
            raise ValueError('missing original/safety-protected records: ' + code)
    if list((ROOT / 'companies/600787.SH/output' / NAMESPACE).glob('*.json')):
        raise ValueError('Zhongchu unexpectedly has a readable record; no invented delivery')
    base_index_path = BASE / 'original-evidence-index.json'
    base_index = read(base_index_path)
    base_archive = BASE / base_index['archive']
    if sha(base_archive) != base_index['sha256']:
        raise ValueError('existing HC base archive identity mismatch')
    base_files = {row['path']: row['sha256'] for row in base_index['files']}
    overlay = {}
    for name, digest in seal['files'].items():
        path = ROOT / 'app' / name
        if path.is_symlink() or sha(path) != digest:
            raise ValueError('HE executed source drift: ' + name)
        if base_files.get('app/' + name) != digest:
            overlay['app/' + name] = path
    host = Path(seal['host_root'])
    for row in group['results']:
        terminal = read(host / row['instrument_id'] / 'terminal.json')
        if terminal['state'] != 'terminal':
            raise ValueError('a host is not terminal')
    if read(host / 'group/terminal.json')['state'] != 'terminal':
        raise ValueError('group host is not terminal')
    return dict(group=group, seal=seal, codes=codes, complete=complete, records=records,
                receipts=receipts, overlay=overlay, base_archive=base_archive,
                base_index=base_index_path, host=host, jiangsu_material=jiangsu_material())


def summary(info):
    material = info['jiangsu_material']
    return dict(state='closed_HE_inventory_ready', complete=9, pending=['600919.SH'],
        no_profile=['600787.SH'], undispatched=info['group']['undispatched'],
        original_receipts=len(info['receipts']), delivery_codes=info['codes'],
        record_counts={code: len(paths) for code, paths in info['records'].items()},
        protected_920029_source=str(A_ROOT / 'safe-920029'),
        executed_app=str(ROOT / 'app'), source_overlay_files=list(info['overlay']),
        base_archive=str(info['base_archive']), base_archive_sha256=sha(info['base_archive']),
        group_host_terminal=str(info['host'] / 'group/terminal.json'),
        jiangsu_material=dict(original_selection_sections=len(material['original_selected_section_ids']),
            effective_scope_sections=len(material['effective_reading_scope']['sections']),
            actual_source_text_characters=material['actual_source_text_characters'],
            checked_source_spans=material['checked_source_spans'],
            all_saved_draft_quotes_present=material['all_saved_draft_quotes_present'],
            full_material=material['actual_source_text_preserved_in_full']),
        delivery=str(DELIVERY), archive=str(EXECUTION / 'original-execution-overlay.tar.gz'),
        main_writes=0, supplier_calls=0, cleanup_available=False)


def bootstrap(info):
    # Original bootstrap changes cwd/import paths. No log/secret file is copied.
    path = ROOT / 'app/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/engineering/live_operator.py'
    spec = importlib.util.spec_from_file_location('he_original_closeout_owner', path)
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    helper.bootstrap(ROOT / 'app', DELIVERY)


def deliver(info):
    if DELIVERY.exists():
        raise FileExistsError('delivery output already exists; never overwrite')
    sources = {str(path): sha(path) for paths in info['records'].values() for path in paths}
    DELIVERY.mkdir()
    bootstrap(info)
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3

    writer = CompanyProfileResearchWriter(DELIVERY)
    source_queries, source_annual = {}, {}
    for code, paths in info['records'].items():
        reader = CompanyProfileReadService(paths[0].parent.parent)
        source_queries[code] = reader.query(instrument_ids=(code,))['profiles']
        source_annual[code] = reader.research_profile(code)
        for path in paths:
            record = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())
            if record.report.instrument_id != code:
                raise ValueError('record source identity differs')
            if code == '600919.SH' and record.workpaper.quality_review is not None:
                raise ValueError('Jiangsu first draft must remain genuinely pending')
            writer.persist(record)  # No status/fact/value/UseReview rewrites.
    reader = CompanyProfileReadService(DELIVERY)
    queried = reader.query(instrument_ids=info['codes'])['profiles']
    actual = {row['instrument_id']: row for row in queried}
    if set(actual) != set(info['codes']):
        raise ValueError('isolated delivery membership mismatch')
    for code in info['codes']:
        if source_queries[code] != [actual[code]] or reader.research_profile(code) != source_annual[code]:
            raise ValueError('source/query/annual profile changed during isolated delivery: ' + code)
    exported = reader.export(info['codes'], export_directory=DELIVERY / 'export')
    fresh = CompanyProfileReadService(DELIVERY)
    if queried != exported['profiles'] or fresh.query(instrument_ids=info['codes'])['profiles'] != queried:
        raise ValueError('query/export/fresh mismatch')
    annual = read(DELIVERY / 'export/annual_profiles.json')['profiles']
    if {row['instrument_id']: row for row in annual} != source_annual:
        raise ValueError('annual export differs from the original current reading lineage')
    if sources != {path: sha(path) for path in sources}:
        raise ValueError('original source changed during delivery')
    result = summary(info)
    result.update(state='isolated_research_delivery_only', source_files=sources,
        query_export_fresh_equal=True, source_annual_equal=True,
        statuses={code: 'complete_original_run' if code in info['complete'] else 'pending_first_draft'
                  for code in info['codes']},
        quality_pass_claim=False, old_HE_scores_unchanged=True)
    write(DELIVERY / 'delivery-manifest.json', result)
    return dict(state=result['state'], manifest=str(DELIVERY / 'delivery-manifest.json'), companies=10)


def archive(info):
    manifest = DELIVERY / 'delivery-manifest.json'
    if not manifest.is_file():
        raise ValueError('inspect and deliver must succeed before archive')
    archive_path = EXECUTION / 'original-execution-overlay.tar.gz'
    index_path = EXECUTION / 'original-evidence-index.json'
    if archive_path.exists() or index_path.exists():
        raise FileExistsError('one archive authority only; never overwrite')
    sources = dict(info['overlay'])
    sources['A-baseline.json'] = A_ROOT / 'baseline.json'
    for name in ('seal.json', 'a-final-freeze.json', 'inspection.json', 'approval.json',
                 'group-start.json', 'phase2-release.json', 'status.json', 'group-terminal.json'):
        sources['runtime/' + name] = ROOT / name
    for path in sorted((ROOT / 'planned').glob('*.json')):
        sources['runtime/planned/' + path.name] = path
    projections = []
    for row in info['group']['results']:
        code = row['instrument_id']
        base = ROOT / 'companies' / code
        sources['runtime/admissions/' + code + '.json'] = ROOT / 'admissions' / (code + '.json')
        for name in ('entry.json', 'preflight.json', 'first-run.json', 'owner-result.json', 'business-terminal.json'):
            sources['runtime/companies/' + code + '/' + name] = base / name
        for path in sorted((base / 'output' / NAMESPACE).glob('*.json')):
            sources['runtime/companies/' + code + '/output/' + NAMESPACE + '/' + path.name] = path
        run = Path(row['run_root'])
        for name in ('budget.json', 'started.json', 'result.json'):
            sources['runtime/companies/' + code + '/execution/' + name] = run / name
        for path in sorted((run / 'receipts').glob('*.json')):
            receipt = read(path)
            if 'headers' in receipt or 'headers' in receipt.get('request', {}):
                raise ValueError('unexpected headers in an original receipt')
            sources['runtime/companies/' + code + '/execution/receipts/' + path.name] = path
        for path in sorted((base / 'output' / NAMESPACE / 'checkpoints').glob('*.json')):
            checkpoint = read(path)
            projections.append(dict(path=str(path), original_sha256=sha(path),
                work_id=checkpoint['work_id'], report=checkpoint['report'],
                input_identity=checkpoint['execution']['input_identity'],
                saved_page_count=len(checkpoint.get('pages', [])),
                saved_pages_sha256=hashlib.sha256(encoded(checkpoint.get('pages', []))).hexdigest(),
                reading_scope=(checkpoint.get('workpaper_packet') or {}).get('reading_scope'),
                omission='Full native pages are not duplicated; original selected inputs/responses remain in exact 113 receipts, source pins in seal and actual readings.'))
        for name in ('run.json', 'terminal.json', 'command.json', 'started.json', 'submission.json'):
            sources['host/' + code + '/' + name] = info['host'] / code / name
        for path in (info['host'] / code).glob('*'):
            if path.is_file() and 'stop' in path.name.lower():
                sources['host/' + code + '/' + path.name] = path
    for name in ('run.json', 'terminal.json', 'command.json', 'started.json', 'submission.json'):
        sources['host/group/' + name] = info['host'] / 'group' / name
    for path in (info['host'] / 'group').glob('*'):
        if path.is_file() and 'stop' in path.name.lower():
            sources['host/group/' + path.name] = path
    for path in ROOT.glob('*'):
        if path.is_file() and ('stop' in path.name.lower() or path.name == 'BLOCK_SENDS'):
            sources['runtime/' + path.name] = path
    for path in info['records']['920029.BJ']:
        sources['A-safe-920029/' + NAMESPACE + '/' + path.name] = path
    for path in sorted((ROOT / 'a-review').glob('*.json')):
        sources['runtime/a-review/' + path.name] = path
    for path in sorted((A_ROOT / 'a-review').glob('*.json')):
        sources['A-first-two-review/' + path.name] = path
    sources['delivery/delivery-manifest.json'] = manifest
    sources['operator/prepare_he_closeout.py'] = Path(__file__).resolve()
    receipt_count = sum('/execution/receipts/' in name for name in sources)
    if receipt_count != 113:
        raise ValueError('archive receipt membership differs from inventory')
    files = []
    for name, path in sorted(sources.items()):
        if not path.is_file() or path.is_symlink():
            raise ValueError('required original evidence missing/nonregular: ' + str(path))
        files.append(dict(path=name, bytes=path.stat().st_size, sha256=sha(path)))
    metadata = dict(base_archive=str(info['base_archive']), base_sha256=sha(info['base_archive']),
        base_index_sha256=sha(info['base_index']), original_sources=files,
        checkpoint_scope_projections=projections, actual_receipts=113, executed_app_files=302,
        jiangsu_actual_material=info['jiangsu_material'],
        overlay_source_files=list(info['overlay']), cleanup_authorized=False,
        omissions='No PDF/DB/log bulk/full native packet/duplicate complete source tree. No scoring or production changes.')
    EXECUTION.mkdir(exist_ok=True)
    with tarfile.open(archive_path, 'x:gz') as output:
        for item in files:
            output.add(sources[item['path']], arcname=item['path'], recursive=False)
        payload = encoded(metadata)
        item = tarfile.TarInfo('overlay-manifest.json')
        item.size = len(payload)
        output.addfile(item, io.BytesIO(payload))
    with tarfile.open(archive_path, 'r:gz') as check:
        for item in files:
            if hashlib.sha256(check.extractfile(item['path']).read()).hexdigest() != item['sha256']:
                raise ValueError('archived evidence hash differs')
            if sha(sources[item['path']]) != item['sha256']:
                raise ValueError('source changed during archive')
    metadata.update(archive=archive_path.name, sha256=sha(archive_path),
                    bytes=archive_path.stat().st_size, verified_original_files=len(files))
    write(index_path, metadata)
    return dict(state='archived_overlay_verified_no_cleanup', index=str(index_path),
                sha256=metadata['sha256'], original_files=len(files), receipts=113)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('inspect', 'deliver', 'archive'))
    args = parser.parse_args()
    expected = str(REPO / 'data/QuoteBak')
    if any(os.environ.get(key) != expected for key in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR')):
        raise ValueError('source scripts/quote_dev_env.sh first')
    sys.dont_write_bytecode = True
    sys.addaudithook(offline)
    info = inventory()
    result = summary(info) if args.action == 'inspect' else deliver(info) if args.action == 'deliver' else archive(info)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
