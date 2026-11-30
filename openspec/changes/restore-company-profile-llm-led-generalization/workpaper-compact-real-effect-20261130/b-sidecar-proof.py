"""Zero-model sidecar checks; actual saved6.GH outputs are mechanical fixtures.

Empty fixture UseReview decisions make no source judgment. No actual6.GH
semantic result or approved publication is synthesized. All staging is temporary.
"""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

HERE = Path(__file__).resolve().parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


pub = load('sixgh_mechanical_publication_check', HERE / 'b-publication.py')
post = load('sixgh_mechanical_postrun_check', HERE / 'b-postrun.py')


def main():
    started = time.monotonic()
    with pub.op.offline():
        from research.company_profile.reads import CompanyProfileReadService
        pub.protect_originals()
        reader = CompanyProfileReadService(pub.op.MAIN)
        records = reader._validated_snapshot()[0]
        cases, bindings = [], []
        pending = []
        with TemporaryDirectory(prefix='company-profile-6gh-b-sidecar-') as directory:
            for stock in pub.op.STOCKS:
                run = pub.op.CHECKPOINT / stock / 'run'
                if not all((run / name).is_file() for name in ('result.json', 'first-api.json', 'automatic-final-api.json')):
                    pending.append(stock)
                    continue
                first_work_id = pub.read(run / 'first-api.json')['latest_reading_work_id']
                last_work_id = pub.read(run / 'automatic-final-api.json')['latest_reading_work_id']
                namespace = pub.op.OUTPUT / 'company_profile_common_core.v1'
                first_path, final_path = namespace / (first_work_id + '.json'), namespace / (last_work_id + '.json')
                first, automatic = pub.record_at(first_path), pub.record_at(final_path)
                previous, before = pub.current_bindings(reader, records, stock)
                target = dict(instrument_id=stock, automatic_record_sha256=pub.sha(final_path),
                    audit_sha256=pub.sha(__file__), use_review=dict(
                        report=automatic.report.model_dump(mode='json'),
                        reviewer='B mechanical fixture ONLY, no semantic source decision',
                        reference=str(Path(__file__).resolve()), reference_sha256=pub.sha(__file__), decisions=[]))
                safe = pub.safe_successor(first, automatic, target, previous)
                same_report = [r for r in records if r.report == automatic.report]
                preview = pub.stage_target(Path(directory) / stock, same_report, first, safe)
                release = safe.execution.input_identity.processing_identity['independent_research_release']
                assert all(release[k] == previous[k] for k in ('previous_root_work_id', 'previous_root_workpaper_sha256',
                    'previous_reading_work_id', 'previous_reading_workpaper_sha256'))
                assert pub.jd(reader.research_profile(stock)) == previous['before_profile_sha256']
                bindings.append(previous)
                cases.append(dict(instrument_id=stock, original_root=before['base_work_id'],
                    original_latest=before['latest_reading_work_id'], fixture_safe_work_id=safe.work_id,
                    staged_latest=preview['latest_reading_work_id'], exact_four_predecessor_fields=True,
                    query_export_fresh_equal=True, main_root_unchanged=True,
                    input_policy=automatic.workpaper.quality_review.policy_version,
                    first_record_sha256=pub.sha(first_path), automatic_record_sha256=pub.sha(final_path),
                    source_review_status=automatic.workpaper.quality_review.status,
                    source_verdicts_created=0))
            refused = Path(directory) / 'not-approved.json'
            refused.write_text(json.dumps(dict(task='6.GH', authorized=False)), encoding='utf-8')
            try:
                pub.publish(refused, apply=True)
            except AssertionError:
                pass
            else:
                raise AssertionError('Unapproved publication unexpectedly passed')
        pub.protect_originals()
        assert cases, 'No actual terminal6.GH input available for mechanical proof yet'
        result = dict(task='6.GH', state='actual_saved_output_mechanical_proof', cases=cases,
            pending_actual_inputs=pending,
            current_predecessors=bindings, models=0, network=0, main_writes=0,
            original544_and_GF404_hashes='passed', unapproved_publish_refused=True,
            new_v17_actual_metadata='actual terminal input accepted locally with original review state/metadata; deployment/HTTP not assessed',
            mechanical_use_review='empty decisions; no fact truth adjudication or approved publication',
            earlier_checks='Corrected query-vs-annual-profile test projection; same-first historicalGF sibling fixture was unsuitable for fresh-run publication, so actual6.GH distinct first-read lineage is exercised instead. No runtime code changed.',
            temporary_stage_removed=True, elapsed_seconds=time.monotonic() - started,
            publisher_sha256=pub.sha(HERE / 'b-publication.py'), collector_sha256=pub.sha(HERE / 'b-postrun.py'),
            proof_sha256=pub.sha(__file__))
        pub.op.save(HERE / 'b-sidecar-proof.json', result)
        print(json.dumps({k: v for k, v in result.items() if k not in ('cases', 'current_predecessors')}, ensure_ascii=False))


if __name__ == '__main__':
    main()
