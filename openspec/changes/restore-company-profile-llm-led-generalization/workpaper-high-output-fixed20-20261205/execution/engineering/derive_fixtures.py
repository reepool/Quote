"""Derive only the four GU regression responses and two review seeds, offline."""
import gzip
import hashlib
import json
from pathlib import Path


REPO = Path('/home/python/Quote')
ROOT = REPO / 'data/QuoteBak/company-profile-6gu-fix-b-20261205'
RUNTIME = REPO / 'data/QuoteBak/company-profile-6gu-b2-runtime-20261205'
DEST = REPO / 'tests/fixtures/company_profile'
CASES = {
    'jinhua': ('profile-http-889d13e9688765a41cb2e69a428322b5', 'bp-work-7a247da9ea5b29709a7afa4f', (3,)),
    'tielong': ('profile-http-f0d21d27be6fc2207d744d90578e9ad2', 'bp-work-3fc7063233a3928e0ba2cf26', (3, 4, 5)),
}


def digest(content):
    return hashlib.sha256(content).hexdigest()


def main():
    DEST.mkdir(parents=True, exist_ok=True)
    report = {}
    for name, (task, work, numbers) in CASES.items():
        output = RUNTIME / 'output/company_profile_common_core.v1'
        sources = {
            'review_checkpoint': output / 'checkpoints' / (work + '.json'),
            'review_record': output / (work + '.json'),
            **{f'receipt_{n:03}': RUNTIME / 'checkpoints/executions' / task / 'receipts' / f'{n:03}.json'
               for n in numbers},
        }
        before = {key: digest(path.read_bytes()) for key, path in sources.items()}
        state = json.loads(sources['review_checkpoint'].read_bytes())
        record = json.loads(sources['review_record'].read_bytes())
        responses = []
        for n in numbers:
            response = json.loads(sources[f'receipt_{n:03}'].read_bytes())['response']
            raw = response['choices'][0]['message']['content']
            response_hash = digest(raw.encode('utf-8'))
            assert response_hash == record['workpaper']['quality_review']['calls'][numbers.index(n)]['response_hash']
            responses.append({'receipt_number': n, 'response': response, 'raw_content_sha256': response_hash})
        fixture = {
            'schema_version': 'company_profile_review_owner_hint_fixture.v1',
            'provenance': {
                'kind': 'derived_real_response_regression_input',
                'authority': 'Original GU authority archive maintained by A; this fixture is not an authority record or a new result.',
                'original_runtime': str(RUNTIME), 'task_id': task, 'review_work_id': work,
                'original_files': {key: {'relative_path': str(path.relative_to(RUNTIME)), 'sha256': before[key]}
                                   for key, path in sources.items()},
            },
            'review_seed': state['review_seed'],
            'responses': responses,
            'expected_quality_review': record['workpaper']['quality_review'],
            # Persistence tests replace workpaper and receipts with the reviewed
            # result. Keep only the other original fields, not duplicate bodies.
            'record_metadata': {key: value for key, value in record.items()
                                if key not in {'workpaper', 'workpaper_receipts'}},
        }
        content = json.dumps(fixture, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
        compressed = gzip.compress(content, compresslevel=9, mtime=0)
        path = DEST / f'review_owner_hint_{name}_6gu.json.gz'
        if path.exists():
            assert path.read_bytes() == compressed, 'Refusing to overwrite different fixture bytes'
        else:
            with path.open('xb') as stream:
                stream.write(compressed)
        assert before == {key: digest(path.read_bytes()) for key, path in sources.items()}
        report[name] = {'fixture': str(path), 'gzip_sha256': digest(compressed), 'gzip_bytes': len(compressed),
                        'uncompressed_bytes': len(content), 'responses': [
                            {'receipt_number': x['receipt_number'], 'raw_content_sha256': x['raw_content_sha256']}
                            for x in responses], 'original_files': fixture['provenance']['original_files'],
                        'original_files_unchanged': True}
    (ROOT / 'fixture-derivation.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
