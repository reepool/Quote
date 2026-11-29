"""Finish only the two exact approved appends after a partial local publication.

No model calls, no semantic edits, no overwrite; bounded same-report read checks
avoid keeping several complete 79-company validated snapshots in one process.
"""
import hashlib
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
BASE = ROOT / 'data/QuoteBak/company-profile-6gc-a-jfMoldgZ/baseline.json'


def read(path):
    return json.loads(path.read_text())


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def jd(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def main():
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.reads import CompanyProfileReadService
    assert all(os.environ.get(k) == str(ROOT / 'data/QuoteBak') for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    approval, preview, plan = (read(HERE / name) for name in ('a-publication-approval.json', 'b-publication-check.json', 'b-plan.json'))
    assert approval['authorized'] and approval['source_review_complete'] and preview['state'] == 'checked_not_published'
    assert sha(HERE / 'b-plan.json') == approval['b_plan_sha256']
    assert sha(HERE / 'a-publication-approval.json') == preview['approval_sha256']
    assert read(HERE / 'b-publication-result.json')['state'] == 'started', 'only finish the preserved partial attempt'
    baseline = read(BASE)['research_files']
    assert all(sha(ROOT / path) == value for path, value in baseline.items())
    targets = approval['targets']
    assert {t['instrument_id'] for t in targets} == {'601818.SH', '300059.SZ'}
    writer = CompanyProfileResearchWriter(MAIN)
    out = HERE / 'a-publication-continuation.json'
    assert not out.exists(), 'do not restart a consumed continuation'
    out.write_text(json.dumps({'task': '6.GC', 'state': 'started', 'model_calls': 0}) + '\n')
    verified = []
    for target in targets:
        stock, raw = target['instrument_id'], Path(target['record_path'])
        assert sha(raw) == target['sha256']
        record = CompanyProfileRuntimeRecordV3.model_validate_json(raw.read_text())
        assert record.report.instrument_id == stock
        assert record.execution.input_identity.processing_identity['workpaper_enrichment']
        destination = writer.output_root / raw.name
        existed = destination.exists()
        if existed:
            assert sha(destination) == target['sha256'], 'never overwrite an existing different record'
        else:
            writer.persist(record)
        assert sha(destination) == target['sha256']
        row = next(row for row in plan['cases'] if row['instrument_id'] == stock)
        with TemporaryDirectory(prefix='company-profile-6gc-local-read-') as temporary:
            local = CompanyProfileResearchWriter(temporary)
            for seed in row['seed_files']:
                original = Path(seed['original_path'])
                assert sha(original) == seed['sha256']
                local.persist(CompanyProfileRuntimeRecordV3.model_validate_json(original.read_text()))
            local.persist(record)
            reader = CompanyProfileReadService(temporary)
            profile = reader.research_profile(stock)
            expected = next(item['preview_profile_sha256'] for item in preview['targets'] if item['instrument_id'] == stock)
            assert jd(profile) == expected
            query = reader.query((stock,))['profiles']
            exported = reader.export((stock,), export_directory=Path(temporary) / 'export')
            assert exported['profiles'] == query
            assert read(Path(exported['export_directory']) / 'annual_profiles.json')['profiles'] == [profile]
            assert CompanyProfileReadService(temporary).research_profile(stock) == profile
        verified.append({'instrument_id': stock, 'path': str(destination), 'sha256': target['sha256'],
            'already_written_exactly': existed, 'new_append': not existed, 'profile_sha256': expected})
    assert all(sha(ROOT / path) == value for path, value in baseline.items())
    result = {'task': '6.GC', 'state': 'published', 'model_calls': 0, 'targets': verified,
        'approval_sha256': sha(HERE / 'a-publication-approval.json'),
        'original_501_files_unchanged': True, 'local_query_export_fresh_equal': True,
        'old_partial_attempt_preserved': 'b-publication-result.json',
        'deployed_HTTP': 'separate verify_deployed_api.py', 'ninghu_not_published': True}
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
