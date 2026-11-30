"""6.GH exact same-report research successor, via original writer/reader only.

bindings is read-only. check stages A's exact decisions in QuoteBak. publish
requires A's completed source audit and exact target/previous reading hashes.
No model, service restart, semantic decision or metadata removal is performed.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('sixgh_publication_parameters', HERE / 'b_operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)
read, sha, jd = op.read, op.sha, op.jd


def record_at(path, expected=None):
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    if expected is not None:
        assert sha(path) == expected, 'approved record changed'
    return CompanyProfileRuntimeRecordV3.model_validate_json(Path(path).read_text())


def current_bindings(reader, records, stock):
    from research.company_profile.workpaper_review import workpaper_hash
    profile = reader.research_profile(stock)
    by_id = {r.work_id: r for r in records if r.report.instrument_id == stock}
    root, last = by_id[profile['base_work_id']], by_id[profile['latest_reading_work_id']]
    return dict(instrument_id=stock, before_profile_sha256=jd(profile),
        previous_root_work_id=root.work_id, previous_root_workpaper_sha256=workpaper_hash(root.workpaper),
        previous_reading_work_id=last.work_id, previous_reading_workpaper_sha256=workpaper_hash(last.workpaper)), profile


def protect_originals():
    baseline = read(op.BASELINE)
    assert len(baseline['research']) == 544
    assert all(sha(ROOT / path) == value for path, value in baseline['research'].items())
    assert all(sha(ROOT / path) == value for path, value in baseline['original_GF_manifest'].items())


def safe_successor(first, automatic, target, previous):
    """Bind A decisions and exact publication pointers; no model fact edits."""
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import WorkpaperUseReview
    from research.company_profile.workpaper_delivery import bind_workpaper_use_review
    from research.company_profile.workpaper_review import ReviewRecoveryLink, workpaper_hash
    assert first.report == automatic.report and automatic.workpaper.quality_review is not None
    assert first.workpaper.use_review is None and automatic.workpaper.use_review is None
    assert automatic.report.instrument_id == target['instrument_id']
    identity = automatic.execution.input_identity.processing_identity
    link = ReviewRecoveryLink.model_validate(identity['workpaper_review_recovery'])
    assert link.report == automatic.report and link.base_work_id == first.work_id
    assert link.base_workpaper_sha256 == workpaper_hash(first.workpaper)
    review = WorkpaperUseReview.model_validate_json(json.dumps(target['use_review'], ensure_ascii=False))
    assert review.reference_sha256 == target['audit_sha256']
    paper = bind_workpaper_use_review(automatic.workpaper, review)
    after = paper.model_dump(mode='json')
    after.pop('use_review', None)
    assert after == automatic.workpaper.model_dump(mode='json'), 'authored/model-reviewed content must not change'
    payload = automatic.model_dump(mode='json')
    payload['workpaper'] = paper.model_dump(mode='json')
    release = dict(task='6.GH', source_work_id=automatic.work_id,
        source_record_sha256=target['automatic_record_sha256'], A_audit_sha256=target['audit_sha256'],
        new_model_calls=0, independent_limitations_only=True, automatic_scores_unchanged=True)
    release.update({k: previous[k] for k in ('previous_root_work_id', 'previous_root_workpaper_sha256',
        'previous_reading_work_id', 'previous_reading_workpaper_sha256')})
    payload['execution']['input_identity']['processing_identity']['independent_research_release'] = release
    payload['work_id'] = 'bp-work-' + jd(dict(source=automatic.work_id, audit=target['audit_sha256'],
        use_review=target['use_review'], publication=release))[:24]
    return CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(payload, ensure_ascii=False))


def stage_target(root, existing_records, first, safe):
    """Use same-report records only; assert actual successor selection, not order."""
    from research.company_profile.runtime import CompanyProfileResearchWriter
    from research.company_profile.reads import CompanyProfileReadService
    writer = CompanyProfileResearchWriter(root)
    for record in existing_records:
        assert record.report == safe.report
        writer.persist(record)
    first_path = writer.output_root / (first.work_id + '.json')
    if first_path.exists():
        assert record_at(first_path).model_dump(mode='json') == first.model_dump(mode='json')
    else:
        writer.persist(first)
    assert not (writer.output_root / (safe.work_id + '.json')).exists()
    writer.persist(safe)
    reader = CompanyProfileReadService(root)
    profile = reader.research_profile(safe.report.instrument_id)
    assert profile['latest_reading_work_id'] == safe.work_id, 'exact release was not selected'
    assert all(row['reading_work_id'] == safe.work_id for row in profile['facts'] if row['fact'] is not None)
    stock = safe.report.instrument_id
    queried = reader.query((stock,))['profiles']
    assert reader.research_profiles([stock])['profiles'] == [profile]
    exported = reader.export((stock,), export_directory=Path(root) / 'export')
    assert exported['profiles'] == queried
    assert read(Path(exported['export_directory']) / 'annual_profiles.json')['profiles'] == [profile]
    assert CompanyProfileReadService(root).research_profile(stock) == profile
    assert CompanyProfileReadService(root).query((stock,))['profiles'] == queried
    return profile


def bindings():
    from research.company_profile.reads import CompanyProfileReadService
    protect_originals()
    reader = CompanyProfileReadService(op.MAIN)
    records = reader._validated_snapshot()[0]
    return dict(task='6.GH', state='current_predecessors_read_only', targets=[
        current_bindings(reader, records, stock)[0] for stock in op.STOCKS],
        model_calls=0, main_writes=0, b_plan_sha256=sha(op.PLAN), publisher_sha256=sha(__file__))


def publish(approval_path, *, apply):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter
    approval = read(approval_path)
    assert approval.get('task') == '6.GH' and approval.get('authorized') is True
    assert approval.get('independent_source_audit_complete') is True
    assert approval['b_plan_sha256'] == sha(op.PLAN) and approval['publisher_sha256'] == sha(__file__)
    assert (op.CHECKPOINT / 'group-result.json').is_file(), 'actual run must be terminal'
    assert sha(HERE / 'b-original-run-seal.json') == approval['original_run_seal_sha256']
    sealed = read(HERE / 'b-original-run-seal.json')['manifest']
    assert all(sha(ROOT / path) == value for path, value in sealed.items())
    targets = approval['companies']
    assert 1 <= len(targets) <= 4 and len({t['instrument_id'] for t in targets}) == len(targets)
    assert {t['instrument_id'] for t in targets} <= set(op.STOCKS)
    protect_originals()
    reader = CompanyProfileReadService(op.MAIN)
    records = reader._validated_snapshot()[0]
    prepared, appended = [], []
    with TemporaryDirectory(prefix='company-profile-6gh-b-publication-') as temporary:
        for target in targets:
            assert sha(target['audit_path']) == target['audit_sha256']
            first = record_at(target['first_record_path'], target['first_record_sha256'])
            automatic = record_at(target['automatic_record_path'], target['automatic_record_sha256'])
            for path in (target['first_record_path'], target['automatic_record_path']):
                assert Path(path).resolve().parent == op.OUTPUT / 'company_profile_common_core.v1'
            previous, before = current_bindings(reader, records, target['instrument_id'])
            assert all(target[k] == value for k, value in previous.items()), 'current predecessor drift'
            same_report = [r for r in records if r.report == automatic.report]
            assert same_report and before['report'] == automatic.report.model_dump(mode='json')
            safe = safe_successor(first, automatic, target, previous)
            preview = stage_target(Path(temporary) / target['instrument_id'], same_report, first, safe)
            prepared.append((target, first, safe, preview))
        # Stage every A-approved target before the first main-root write.
        if apply:
            writer = CompanyProfileResearchWriter(op.MAIN)
            for target, first, safe, preview in prepared:
                assert jd(reader.research_profile(target['instrument_id'])) == target['before_profile_sha256']
                for record in (first, safe):
                    path = writer.output_root / (record.work_id + '.json')
                    assert not path.exists(), 'never overwrite main history or replay a partial publication'
                    saved = writer.persist(record)
                    appended.append(dict(work_id=record.work_id, path=str(saved), sha256=sha(saved)))
                assert reader.research_profile(target['instrument_id']) == preview
            stocks = tuple(t['instrument_id'] for t, _, _, _ in prepared)
            expected = [p for _, _, _, p in prepared]
            queried = reader.query(stocks)['profiles']
            assert reader.research_profiles(stocks)['profiles'] == expected
            exported = reader.export(stocks, export_directory=Path(temporary) / 'main-export')
            assert exported['profiles'] == queried
            assert read(Path(exported['export_directory']) / 'annual_profiles.json')['profiles'] == expected
            fresh = CompanyProfileReadService(op.MAIN)
            assert fresh.query(stocks)['profiles'] == queried
            assert fresh.research_profiles(stocks)['profiles'] == expected
        protect_originals()
        assert all(sha(ROOT / path) == value for path, value in sealed.items())
        return dict(task='6.GH', state='published' if apply else 'checked_not_published',
            approval_sha256=sha(approval_path), publisher_sha256=sha(__file__), model_calls=0,
            old544_files_unchanged=True, original_run_unchanged=True, deployed_HTTP='A_decision_pending',
            companies=[dict(instrument_id=t['instrument_id'], first_work_id=f.work_id, safe_work_id=s.work_id,
                profile_sha256=jd(p), visible_facts=sum(row['fact'] is not None for row in p['facts']),
                visible_metrics=sum(len(row['fact']['metrics']) for row in p['facts'] if row['fact'] is not None),
                exact_previous_links=True, local_query_export_fresh_equal=True) for t, f, s, p in prepared],
            appended=appended, service_restart=False, model_metadata_removed=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('bindings', 'check', 'publish'))
    parser.add_argument('--approval', type=Path)
    parser.add_argument('--result', type=Path, required=True)
    args = parser.parse_args()
    result_path = args.result.resolve()
    assert result_path.parent == HERE and result_path.name.startswith('b-') and not result_path.exists()
    with op.offline():
        if args.action == 'bindings':
            result = bindings()
        else:
            assert args.approval is not None
            # Durable started receipt precedes possible main-root publication.
            with result_path.open('x', encoding='utf-8') as stream:
                json.dump(dict(task='6.GH', state='started', action=args.action, model_calls=0), stream)
            try:
                result = publish(args.approval, apply=args.action == 'publish')
            except BaseException as exc:
                op.save(result_path, dict(task='6.GH', state='failed', error_type=type(exc).__name__,
                    error=str(exc)[:600], publication_may_be_partial=args.action == 'publish', automatic_retry=False))
                raise
        op.save(result_path, result)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
