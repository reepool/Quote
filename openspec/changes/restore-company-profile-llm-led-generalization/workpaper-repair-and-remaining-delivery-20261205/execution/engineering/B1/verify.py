"""Local 6.GV B1 diagnosis only; never repair historical source or facts."""
import hashlib
import json
import os
from collections import defaultdict
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parents[2]
BASE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-high-output-fixed20-20261205'
os.environ['QUOTE_DEV_LOG_DIR'] = str(ROOT / 'logs')
os.environ['XDG_CACHE_HOME'] = str(ROOT / 'cache')
os.environ['OPENSPEC_TELEMETRY'] = '0'
os.environ['DO_NOT_TRACK'] = '1'
sys.path.insert(0, str(REPO))
tempfile.tempdir = str(ROOT)
network_attempts = []


def audit(event, args):
    if event in ('socket.connect', 'socket.getaddrinfo', 'socket.sendto'):
        network_attempts.append(event)
        raise RuntimeError('6.GV B1 is strictly offline')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    sys.addaudithook(audit)
    started = time.monotonic()
    assets_path = BASE / 'source/assets.json'
    record_path = BASE / 'execution/delivery/records/bp-work-cd554105366cb69a041d3aa4.json'
    archive = BASE / 'execution/original-execution.tar.gz'
    asset = json.loads(assets_path.read_text())['600131.SH']
    pdf = Path(asset['path'])
    protected = [assets_path, record_path, archive, pdf,
        BASE / 'execution/audits/images/600131-p207.png',
        REPO / 'research/company_profile/core_evidence_selection.py',
        REPO / 'research/company_profile/core_skeleton.py',
        REPO / 'research/company_profile/workpaper_llm.py',
        REPO / 'research/company_profile/workpaper_sections.py']
    before = {str(p): digest(p) for p in protected}
    baseline = subprocess.check_output(['git', 'status', '--short', '--branch'], cwd=REPO, text=True)
    from pypdf import PdfReader
    from research.company_profile.workpaper_sections import SectionPacket, extract_selected_layout

    record = json.loads(record_path.read_text())
    with tarfile.open(archive) as source:
        member = 'output/company_profile_common_core.v1/checkpoints/bp-work-cd554105366cb69a041d3aa4.json'
        checkpoint_bytes = source.extractfile(member).read()
        checkpoint = json.loads(checkpoint_bytes)
    packet = SectionPacket.model_validate(checkpoint['workpaper_packet'])
    saved = {e['evidence_id']: e for e in record['workpaper']['evidence']}
    page = extract_selected_layout(pdf.read_bytes(), (207,), preserve_note_markers=True)[0]
    span = saved['source-0016']['source_spans'][0]
    assert digest(pdf) == asset['content_hash']
    assert page['text'][span['start']:span['end']] == span['quote']
    assert packet.evidence[15].model_dump(mode='json') == saved['source-0016']
    assert packet.evidence[16].model_dump(mode='json') == saved['source-0017']
    debug = ROOT / 'pdf-debug'
    debug.mkdir(exist_ok=True)
    # Diagnostic only: pypdf's top-level debug font serializer fails on this
    # installed version. Use its existing operator debug output, no new parser.
    from pypdf._text_extraction import _layout_mode
    from pypdf.generic import ContentStream
    raw_page = PdfReader(pdf).pages[206]
    _layout_mode.text_show_operations(
        iter(ContentStream(raw_page['/Contents'].get_object(), raw_page.pdf, 'bytes').operations),
        raw_page._layout_mode_fonts(), debug_path=debug)
    tjs = json.loads((debug / 'tjs.json').read_text())
    lines = defaultdict(list)
    for t in tjs:
        lines[round(t['ty'], 2)].append(t)
    selected_ops = [
        {'text': ''.join(t['txt'] for t in ops), 'y': y,
         'glyphs': [{k: t[k] for k in ('txt', 'tx', 'displaced_tx')} for t in ops]}
        for y, ops in lines.items()
        if '直接间接' in ''.join(t['txt'] for t in ops)
        or '水电开发40' in ''.join(t['txt'] for t in ops)
    ]
    print('PDF_TEXT_OPERATIONS', json.dumps(selected_ops, ensure_ascii=False))
    findings = record['workpaper']['quality_review']['findings']
    finding = next(f for f in findings if f.get('affected_fact_id') == 'F-REV-002')
    run = {
        'status': 'root_cause_verified_pdf_owner_change_outside_b1_scope',
        'git_baseline_at_verification': baseline,
        'historical_checkpoint_member': member,
        'historical_checkpoint_sha256': hashlib.sha256(checkpoint_bytes).hexdigest(),
        'actual_packet_transcription': packet.transcription_version,
        'source_span_0016_sha256': hashlib.sha256(span['quote'].encode()).hexdigest(),
        'source_span_0017_sha256': hashlib.sha256(saved['source-0017']['source_spans'][0]['quote'].encode()).hexdigest(),
        'layout_page_sha256': page['text_hash'],
        'layout_page_diagnostics': page.get('layout_limitation'),
        'reextraction_equals_saved_span': True,
        'saved_packet_equals_delivery_evidence': True,
        'pdf_text_operations': selected_ops,
        'original_fact': finding['original_fact']['text'],
        'revised_fact': finding['revised_fact']['text'],
        'existing_use_decision': record['workpaper']['use_review']['decisions'][0],
        'saved_calls': [{k: c.get(k) for k in ('purpose', 'response_hash', 'model', 'source_label')}
                        for c in record['workpaper_receipts']],
        'new_business_network_requests': 0, 'new_model_requests': 0,
        'network_attempts_during_guarded_verification': network_attempts,
        'protected_before': before,
    }
    import pytest
    code = pytest.main(['--noconftest', '-o', 'cache_dir=' + str(ROOT / 'cache/pytest'),
        '--basetemp=' + str(ROOT / 'pytest'),
        '--junitxml=' + str(ROOT / 'junit.xml'), '-q',
        'tests/unit/test_research/test_company_profile_6gv_table_context.py',
        'tests/unit/test_research/test_company_profile_6gm_processing_policy.py::test_omitted_field_keeps_serialization_and_hash_exact',
        'tests/unit/test_research/test_company_profile_6gk_dual_pool_plan.py::test_v1_shape_and_processing_defaults_stay_exact'])
    after = {str(p): digest(p) for p in protected}
    run.update(test_exit_code=code, protected_after=after,
        protected_unchanged=before == after, elapsed_seconds=time.monotonic()-started)
    (ROOT / 'verification.json').write_text(json.dumps(run, ensure_ascii=False, indent=2) + '\n')
    print('VERIFY', code, 'PROTECTED_UNCHANGED', before == after)
    return code


def verify_v10():
    """Reuse proven PDF diagnosis; verify only the versioned source frame."""
    sys.addaudithook(audit)
    run_root = ROOT / 'v10'
    run_root.mkdir(exist_ok=True)
    os.environ['QUOTE_DEV_LOG_DIR'] = str(run_root / 'logs')
    os.environ['XDG_CACHE_HOME'] = str(run_root / 'cache')
    tempfile.tempdir = str(run_root)
    baseline = json.loads((ROOT / 'verification.json').read_text())
    own = ('workpaper_llm.py', 'workpaper_sections.py')
    protected = {p: h for p, h in baseline['protected_before'].items()
                 if Path(p).name not in own}
    assert all(digest(Path(p)) == h for p, h in protected.items())
    started = time.monotonic()
    import pytest
    code = pytest.main(['--noconftest', '-o', 'cache_dir=' + str(run_root / 'cache/pytest'),
        '--basetemp=' + str(run_root / 'pytest'), '--junitxml=' + str(ROOT / 'junit-v10.xml'), '-q',
        'tests/unit/test_research/test_company_profile_6gv_table_context.py',
        'tests/unit/test_research/test_company_profile_6gm_processing_policy.py::test_omitted_field_keeps_serialization_and_hash_exact',
        'tests/unit/test_research/test_company_profile_6gk_dual_pool_plan.py::test_v1_shape_and_processing_defaults_stay_exact'])
    result = {
        'kind': 'versioned_source_frame_offline_only', 'exit_code': code,
        'elapsed_seconds': time.monotonic()-started,
        'source_diagnosis_reused': 'verification.json',
        'protected_before': protected,
        'protected_after': {p: digest(Path(p)) for p in protected},
        'protected_unchanged': all(digest(Path(p)) == h for p, h in protected.items()),
        'code_sha256': {name: digest(REPO / 'research/company_profile' / name) for name in own},
        'test_sha256': digest(REPO / 'tests/unit/test_research/test_company_profile_6gv_table_context.py'),
        'network_attempts': network_attempts,
        'new_model_requests': 0, 'new_business_tasks': 0,
    }
    (ROOT / 'verification-v10.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print('V10_VERIFY', code, 'PROTECTED_UNCHANGED', result['protected_unchanged'])
    return code


if __name__ == '__main__':
    raise SystemExit(verify_v10() if '--v10' in sys.argv else main())
