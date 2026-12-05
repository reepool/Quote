"""6.GV B4 offline saved-input verification; never dispatches a model."""
import ast
import hashlib
import gzip
import json
from pathlib import Path
import socket
import sys

REPO = Path('/home/python/Quote')
ROOT = REPO / 'data/QuoteBak/company-profile-6gv-fallback-fix-20261205'
ORIGINAL = REPO / 'data/QuoteBak/company-profile-6gv-runtime-20261205'
sys.path.insert(0, str(REPO))

def denied(*args, **kwargs):
    raise AssertionError('B4: network and live model calls forbidden')

socket.getaddrinfo = denied
socket.create_connection = denied
socket.socket.connect = denied

from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactStore
from research.company_profile import workpaper_review as owner
from research.company_profile.workpaper import CompanyProfileWorkpaper

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def load_cases():
    namespace = ORIGINAL / 'output/company_profile_common_core.v1'
    assets = json.loads((ORIGINAL / 'source/assets.json').read_text())
    cache = json.loads((ORIGINAL / 'source/cache-index.json').read_text())['assets']
    for symbol, wid, bad in (
        ('601555.SH', '3de40b445ae282daa90852da', 'source-0009'),
        ('600548.SH', 'b139f5c18e065c7a6164bda9', 'source-0045'),
        ('001979.SZ', '38a55dc60aa65fbe9920e454', 'source-0010'),
    ):
        cp_path = namespace / 'checkpoints' / f'bp-work-{wid}.json'
        cp = json.loads(cp_path.read_text())
        seed = CompanyProfileWorkpaper.model_validate(cp['review_seed'])
        assert seed.report.instrument_id == symbol and seed.quality_review is None
        drafts = []
        for path in namespace.glob('*.json'):
            raw = json.loads(path.read_text())
            if raw['report']['instrument_id'] == symbol:
                drafts.append((path, raw))
        assert len(drafts) == 1
        first_path, first = drafts[0]
        assert first['workpaper'] == cp['review_seed']
        first_cp_path = namespace / 'checkpoints' / first_path.name
        first_cp = json.loads(first_cp_path.read_text())
        assert first_cp['workpaper'] == cp['review_seed']
        packet = owner.SectionPacket.model_validate(first_cp['workpaper_packet'])
        assert packet.evidence == seed.evidence and packet.reading_scope == seed.reading_scope
        entry = cache[symbol]
        assert digest(entry['artifact_path']) == entry['artifact_sha256']
        pdf = Path(assets[symbol]['path'])
        assert digest(pdf) == entry['content_hash'] == seed.report.document_version
        artifact = BusinessProfilePdfArtifactStore().read_artifact(
            entry['artifact_path'], expected_content_hash=entry['content_hash'],
            expected_extractor_version=entry['owner_version'],
            expected_parameter_hash=entry['parameter_hash'])
        native = tuple({'page': p.page_number, 'text': p.text,
                        'readable': p.native_text_status in {'usable', 'low_text'}} for p in artifact.pages)
        assert [(p['page'], p['text']) for p in native] == [(p['page'], p['text']) for p in cp['pages']]
        seed.validate_pages(first_cp['pages'])
        yield dict(symbol=symbol, seed=seed, pdf=pdf, native=native, cp=cp,
            packet=packet, first=first, first_cp=first_cp, bad=bad,
            paths=[cp_path, first_path, first_cp_path, pdf, Path(entry['artifact_path'])],
            entry=entry)

def old_seed_material():
    path = ORIGINAL / 'app/research/company_profile/workpaper_review.py'
    node = next(n for n in ast.parse(path.read_text()).body
                if isinstance(n, ast.FunctionDef) and n.name == 'seed_material')
    scope = dict(vars(owner))
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), 'exec'), scope)
    return scope['seed_material']

def main():
    results = []
    old = old_seed_material()
    for case in load_cases():
        try:
            old(case['seed'], report=case['seed'].report, source_pdf_path=case['pdf'],
                real=True, native_pages=case['native'])
        except ValueError as exc:
            assert str(exc) == 'source span does not match supplied page: ' + case['bad'], str(exc)
            error = str(exc)
        else:
            raise AssertionError('original failure did not reproduce')
        result = dict(symbol=case['symbol'], original_failure=error,
            seed_sha256=owner.workpaper_hash(case['seed']),
            protected_inputs={str(p): digest(p) for p in case['paths']},
            native_owner=case['entry'], evidence=len(case['seed'].evidence),
            selected_pages=sorted({s.page for e in case['seed'].evidence for s in e.source_spans}),
            saved_initial_review_responses=0)
        results.append(result)
        print(case['symbol'], error, flush=True)
    (ROOT / 'reproduction.json').write_text(json.dumps(results, ensure_ascii=False, indent=2))

def verify_fixed():
    from tests.unit.test_research.test_company_profile_6gv_fallback_review import exercise_saved_runtime
    originals = json.loads((ROOT / 'reproduction.json').read_text())
    frozen_manifest = json.loads((ORIGINAL / 'source/snapshot-files.json').read_text())
    frozen_before = {n: digest(ORIGINAL / 'app' / n) for n in frozen_manifest}
    assert frozen_before == frozen_manifest
    results = []
    for case, original in zip(load_cases(), originals):
        assert case['symbol'] == original['symbol']
        assert all(digest(p) == h for p, h in original['protected_inputs'].items())
        seed, packet, pages = owner.seed_material(case['seed'], report=case['seed'].report,
            source_pdf_path=case['pdf'], real=True, native_pages=case['native'])
        assert owner.workpaper_hash(seed) == original['seed_sha256']
        assert packet.report == case['packet'].report
        assert packet.evidence == case['packet'].evidence
        assert packet.reading_scope == case['packet'].reading_scope
        assert packet.model_text() == case['packet'].model_text()
        by_page = {p['page']: p['text'] for p in pages}
        spans = [dict(evidence_id=e.evidence_id, page=s.page, start=s.start, end=s.end,
            quote_sha256=hashlib.sha256(s.quote.encode()).hexdigest(),
            exact_match=by_page[s.page][s.start:s.end] == s.quote)
            for e in seed.evidence for s in e.source_spans]
        assert all(s['exact_match'] for s in spans)
        result = dict(original, exact_matches=spans, seed_hash_preserved=True,
            original_model_source_text_equal=True,
            packet_envelope=dict(original_transcription=case['packet'].transcription_version,
                seeded_transcription=packet.transcription_version,
                original_limitations=len(case['packet'].limitations),
                seeded_limitations=len(packet.limitations),
                note='Existing seed envelope defaults retained; source_text uses reading_scope/evidence unchanged.'),
            extraction_methods={str(p['page']): p.get('extraction_method') for p in pages},
            runtime=exercise_saved_runtime(case, ROOT / 'controlled' / case['symbol']))
        results.append(result)
        print(case['symbol'], 'fixed + runtime', result['runtime']['resolution'], flush=True)
        # One real saved case directly challenges this same source/final path.
        if case['symbol'] == '601555.SH':
            result['bad_finals'] = [exercise_saved_runtime(case,
                ROOT / 'controlled' / ('bad-final-' + mode), mode)
                for mode in ('reject', 'missing_check', 'unknown_evidence')]
            for mutation in ('quote', 'offset', 'index'):
                bad = seed.model_dump(mode='json')
                if mutation == 'quote':
                    span = bad['evidence'][8]['source_spans'][0]
                    span['quote'] = 'X' + span['quote'][1:]
                elif mutation == 'offset':
                    bad['evidence'][8]['source_spans'][0]['start'] += 1
                    bad['evidence'][8]['source_spans'][0]['end'] += 1
                else:
                    bad['reading_scope']['sections'][0]['section_id'] = 'section-999999'
                try:
                    owner.seed_material(bad, report=seed.report, source_pdf_path=case['pdf'],
                        real=True, native_pages=case['native'])
                except ValueError as exc:
                    result.setdefault('rejections', {})[mutation] = str(exc)
                else:
                    raise AssertionError('accepted changed ' + mutation)
            changed = [dict(p) for p in case['native']]
            span = seed.evidence[8].source_spans[0]
            page = next(p for p in changed if p['page'] == span.page)
            page['text'] = page['text'].replace(span.quote, '篡改原生缓存正文', 1)
            assert page['text'] != next(p for p in case['native'] if p['page'] == span.page)['text']
            try:
                owner.seed_material(seed, report=seed.report, source_pdf_path=case['pdf'],
                    real=True, native_pages=changed)
            except ValueError as exc:
                result.setdefault('rejections', {})['native_text'] = str(exc)
            else:
                raise AssertionError('accepted changed native page')
        assert all(digest(p) == h for p, h in original['protected_inputs'].items())
        (ROOT / 'fixed-progress.json').write_text(json.dumps(results, ensure_ascii=False, indent=2))
    # An actual saved v9 draft, not a downgraded v10 clone.
    fixture = REPO / 'tests/fixtures/company_profile/review_owner_hint_jinhua_6gu.json.gz'
    old_seed = CompanyProfileWorkpaper.model_validate(json.loads(gzip.decompress(fixture.read_bytes()))['review_seed'])
    version = old_seed.report.document_version
    blob = REPO / 'data/filings/announcements/blobs' / version[:2]
    pdf = blob / (version + '.pdf')
    artifacts = list((blob / 'derived/business_profile_pdfium_recovery.v4').glob(version + '_*.json.gz'))
    assert len(artifacts) == 1
    artifact = BusinessProfilePdfArtifactStore().read_artifact(artifacts[0], expected_content_hash=version,
        expected_extractor_version='business_profile_pdfium_recovery.v4',
        expected_parameter_hash=case['entry']['parameter_hash'])
    native = tuple({'page': p.page_number, 'text': p.text} for p in artifact.pages)
    kwargs = dict(report=old_seed.report, source_pdf_path=pdf, real=True, native_pages=native)
    before = old_seed.model_dump_json()
    prior = old_seed_material()(old_seed, **kwargs)
    current = owner.seed_material(old_seed, **kwargs)
    assert prior == current and before == old_seed.model_dump_json()
    v9 = dict(symbol=old_seed.report.instrument_id, fixture=str(fixture), fixture_sha256=digest(fixture),
        native_path=str(artifacts[0]), native_sha256=digest(artifacts[0]), pdf_sha256=digest(pdf),
        seed_sha256=owner.workpaper_hash(old_seed), prior_and_current_equal=True,
        pages=len(current[2]), transcription=old_seed.reading_scope.transcription_version)
    assert {n: digest(ORIGINAL / 'app' / n) for n in frozen_manifest} == frozen_before
    result = dict(phase='6.GV P1 B4 offline only', cases=results, v9_control=v9,
        frozen_original_snapshot=dict(manifest=str(ORIGINAL / 'source/snapshot-files.json'),
            manifest_sha256=digest(ORIGINAL / 'source/snapshot-files.json'),
            file_count=len(frozen_manifest), all_hashes_preserved=True,
            workpaper_review_sha256=frozen_before['research/company_profile/workpaper_review.py']),
        repaired_source_snapshot={n: digest(REPO / n) for n in (
            'research/company_profile/workpaper_review.py',
            'tests/unit/test_research/test_company_profile_6gv_fallback_review.py')},
        live_model_calls=0, network_calls=0, business_database_operations=0,
        real_initial_review_responses=0, semantic_acceptance='not evaluated',
        protected_inputs_unchanged=True)
    (ROOT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print('v9 control equal; frozen app unchanged; result.json written', flush=True)

def recheck_literal_binding():
    result = json.loads((ROOT / 'result.json').read_text())
    case = next(load_cases())
    for mutation in ('quote', 'offset'):
        bad = case['seed'].model_dump(mode='json')
        span = bad['evidence'][8]['source_spans'][0]
        if mutation == 'quote':
            span['quote'] = 'X' + span['quote'][1:]
        else:
            span['start'] += 1
            span['end'] += 1
        # These payloads satisfy the span length and generation contracts.
        changed = CompanyProfileWorkpaper.model_validate(bad)
        try:
            owner.seed_material(changed, report=changed.report, source_pdf_path=case['pdf'],
                real=True, native_pages=case['native'])
        except ValueError as exc:
            assert str(exc) == 'source span does not match supplied page: source-0009'
            result['cases'][0]['rejections'][mutation] = str(exc)
        else:
            raise AssertionError('equal-length source mutation was accepted')
    result['equal_length_literal_mutations_rejected_by_validate_pages'] = True
    result['repaired_source_snapshot'] = {n: digest(REPO / n) for n in result['repaired_source_snapshot']}
    (ROOT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print('Equal-length quote and shifted offsets rejected by actual validate_pages', flush=True)

if __name__ == '__main__':
    if '--literal' in sys.argv:
        recheck_literal_binding()
    elif '--fixed' in sys.argv:
        verify_fixed()
    else:
        main()
