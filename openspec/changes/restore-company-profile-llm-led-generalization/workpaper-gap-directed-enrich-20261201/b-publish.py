"""6.GI A-approved safe enrichment only; check never writes the main root.

Approval: task, authorized, source_review_complete, b_plan_sha256,
publisher_sha256, original_run_seal_sha256, targets. Each target has stock,
raw_record_path/raw_record_sha256, audit_path/audit_sha256, before_profile_sha256,
use_review (including A's optional exact gap_decisions).
"""
from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('six_gi_publication_parameters', HERE / 'b_operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)
read, sha, jd = op.read, op.sha, op.jd
sys.path.insert(0, str(op.ROOT))


def safe_enrichment(raw, target, row):
    """Attach only A's exact independent review; authored/model content is immutable."""
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import WorkpaperUseReview, workpaper_elements
    from research.company_profile.workpaper_delivery import bind_workpaper_use_review
    from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan

    assert raw.report.model_dump(mode='json') == row['report']
    assert raw.workpaper.use_review is None
    identity = raw.execution.input_identity.processing_identity
    assert not identity.get('independent_research_release'), 'enrich cannot replace the original company root'
    link = WorkpaperEnrichmentPlan.model_validate(identity['workpaper_enrichment'])
    assert link.model_dump(mode='json') == read(row['plan_path'])
    review = WorkpaperUseReview.model_validate_json(json.dumps(target['use_review'], ensure_ascii=False))
    assert review.reference_sha256 == target['audit_sha256']
    authored = {fact.fact_id for element in workpaper_elements(raw.workpaper).values() for fact in element.facts}
    assert {decision.fact_id for decision in review.decisions} == authored, 'A must assess every new object'
    assert len(review.gap_decisions) <= 1, 'this card assesses one specific prior gap per company'
    for decision in review.gap_decisions:
        assert decision.parent_report == raw.report
        assert decision.parent_work_id == row['base_work_id']
        assert decision.parent_workpaper_sha256 == row['parent_workpaper_sha256']
        assert decision.parent_gap_sha256 == row['target_gap_sha256']
    paper = bind_workpaper_use_review(raw.workpaper, review)
    check = paper.model_dump(mode='json')
    check.pop('use_review')
    assert check == raw.workpaper.model_dump(mode='json'), 'publication must not rewrite model facts or reviews'
    payload = raw.model_dump(mode='json')
    payload['workpaper'] = paper.model_dump(mode='json')
    payload['work_id'] = 'bp-work-' + jd(dict(task='6.GI', source_work_id=raw.work_id,
        source_record_sha256=target['raw_record_sha256'], use_review=review.model_dump(mode='json')))[:24]
    return CompanyProfileRuntimeRecordV3.model_validate_json(json.dumps(payload, ensure_ascii=False))


def verify_increment(before, after, safe, row):
    """Compare exact objects and explicit decisions; never infer a semantic answer."""
    from research.company_profile.workpaper_enrichment import workpaper_gap_hash
    assert before['base_work_id'] == after['base_work_id']
    assert after['latest_reading_work_id'] == safe.work_id
    old = {(f['reading_work_id'], f['element'], f['fact_id']): f for f in before['facts']}
    now = {(f['reading_work_id'], f['element'], f['fact_id']): f for f in after['facts']}
    assert all(now.get(key) == value for key, value in old.items()), 'old fact/use restriction changed'
    new = [f for f in after['facts'] if f['reading_work_id'] == safe.work_id and f['fact'] is not None]
    assert new, 'no usable new content; do not publish an empty increment'
    gaps = {(g['reading_work_id'], workpaper_gap_hash(g)): g for g in after['information_gaps']}
    desired = {(d.parent_work_id, d.parent_gap_sha256): d for d in safe.workpaper.use_review.gap_decisions}
    for prior in before['information_gaps']:
        key = (prior['reading_work_id'], workpaper_gap_hash(prior))
        current = gaps[key]
        if key not in desired:
            assert current.get('active', True) == prior.get('active', True), 'unrelated gap was closed'
            assert current.get('gap_resolution') == prior.get('gap_resolution'), 'unrelated gap judgment changed'
            continue
        decision = desired[key]
        assert current['gap_resolution']['status'] == decision.status
        assert current['active'] is (decision.status != 'resolved')
        assert current['gap_resolution']['remaining_questions'] == list(decision.remaining_questions)
        assert set(current['gap_resolution']['supporting_fact_ids']) == set(decision.supporting_fact_ids)
        assert current['gap_resolution']['reading_work_id'] == safe.work_id
        visible = {f['fact_id'] for f in new if f['state'] in {'reviewed', 'limited'}
                   and f['review_basis'] == 'independent_source_check'}
        assert set(decision.supporting_fact_ids) <= visible
        if decision.status == 'partial':
            assert decision.remaining_questions and current['active'], 'partial cannot close the dual-question gap'
    assert not after.get('gap_follow_up_errors'), 'stale gap decision cannot be published as effective'
    return dict(new_visible_facts=len(new), new_visible_metrics=sum(len(f['fact']['metrics']) for f in new),
        old_facts_and_restrictions_unchanged=True, other_gap_active_states_unchanged=True,
        exact_gap_status=next((d.status for d in desired.values()), 'no_independent_closure'),
        question_answers_are_A_judgments=True)


def stage(root, row, safe):
    from research.company_profile.runtime import CompanyProfileResearchWriter
    from research.company_profile.reads import CompanyProfileReadService
    op.seed(row, root)
    reader = CompanyProfileReadService(root)
    before = reader.research_profile(row['instrument_id'])
    assert jd(before) == row['before_profile_sha256']
    writer = CompanyProfileResearchWriter(root)
    assert not (writer.output_root / (safe.work_id + '.json')).exists()
    writer.persist(safe)
    after = reader.research_profile(row['instrument_id'])
    proof = verify_increment(before, after, safe, row)
    stock = row['instrument_id']
    query = reader.query((stock,))['profiles']
    export = reader.export((stock,), export_directory=Path(root).parent / (stock + '-export'))
    assert export['profiles'] == query
    assert read(Path(export['export_directory']) / 'annual_profiles.json')['profiles'] == [after]
    fresh = CompanyProfileReadService(root)
    assert fresh.query((stock,))['profiles'] == query and fresh.research_profile(stock) == after
    return after, {**proof, 'query_export_fresh_equal': True}


def publication(approval_path, *, apply):
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.reads import CompanyProfileReadService

    approval = read(approval_path)
    assert approval.get('task') == '6.GI' and approval.get('authorized') is True
    assert approval.get('source_review_complete') is True
    assert approval['b_plan_sha256'] == sha(op.PLAN) and approval['publisher_sha256'] == sha(__file__)
    seal_path = HERE / 'b-original-run-seal.json'
    assert approval['original_run_seal_sha256'] == sha(seal_path)
    sealed = read(seal_path)['manifest']
    assert all(sha(op.ROOT / p) == h for p, h in sealed.items())
    assert (HERE / 'b-result.json').is_file(), 'actual model run must be terminal'
    op.protected()  # Before staging or any main write: exact old552 and old504.
    plan = read(op.PLAN)
    rows = {r['instrument_id']: r for r in plan['sources']}
    targets = approval['targets']
    assert 1 <= len(targets) <= 3 and len({t['instrument_id'] for t in targets}) == len(targets)
    assert {t['instrument_id'] for t in targets} <= set(op.PARENTS)
    prepared, appended = [], []
    with TemporaryDirectory(prefix='company-profile-6gi-b-publish-') as temporary:
        for target in targets:
            row = rows[target['instrument_id']]
            raw_path = Path(target['raw_record_path']).resolve()
            assert raw_path.parent == HERE / 'raw3' / row['instrument_id'] / 'company_profile_common_core.v1'
            assert sha(raw_path) == target['raw_record_sha256'] == sealed[str(raw_path.relative_to(op.ROOT))]
            assert sha(target['audit_path']) == target['audit_sha256']
            assert target['before_profile_sha256'] == row['before_profile_sha256']
            raw = CompanyProfileRuntimeRecordV3.model_validate_json(raw_path.read_text())
            safe = safe_enrichment(raw, target, row)
            preview, proof = stage(Path(temporary) / row['instrument_id'], row, safe)
            prepared.append((row, raw, safe, preview, proof))
        expected = dict(task='6.GI', research_only=True, profiles=[p for _, _, _, p, _ in prepared])
        expected_path = HERE / 'b-safe-api3.json'
        if expected_path.exists():
            assert read(expected_path) == expected, 'do not overwrite a different approved safe projection'
        else:
            op.save(expected_path, expected)
        # Every target is validated/staged before the first main write.
        if apply:
            writer = CompanyProfileResearchWriter(op.MAIN)
            for row, raw, safe, preview, proof in prepared:
                output = writer.output_root / (safe.work_id + '.json')
                assert not output.exists(), 'never overwrite published history or hide a partial publication'
                assert not (writer.output_root / (raw.work_id + '.json')).exists(), 'raw automatic paper stays isolated'
                path = writer.persist(safe)
                appended.append(dict(instrument_id=row['instrument_id'], path=str(path), sha256=sha(path), work_id=safe.work_id))
            reader = CompanyProfileReadService(op.MAIN)
            stocks = tuple(row['instrument_id'] for row, _, _, _, _ in prepared)
            assert reader.research_profiles(stocks)['profiles'] == expected['profiles']
            query = reader.query(stocks)['profiles']
            exported = reader.export(stocks, export_directory=Path(temporary) / 'main-export')
            assert exported['profiles'] == query
            assert read(Path(exported['export_directory']) / 'annual_profiles.json')['profiles'] == expected['profiles']
            fresh = CompanyProfileReadService(op.MAIN)
            assert fresh.query(stocks)['profiles'] == query
            assert fresh.research_profiles(stocks)['profiles'] == expected['profiles']
        baseline = read(op.BASELINE)
        assert all(sha(op.ROOT / p) == h for p, h in baseline['research'].items())
        assert all(sha(op.ROOT / p) == h for p, h in baseline['original_artifacts'].items())
        assert all(sha(op.ROOT / p) == h for p, h in sealed.items())
        return dict(task='6.GI', state='published' if apply else 'checked_no_main_writes',
            approval_sha256=sha(approval_path), publisher_sha256=sha(__file__), model_calls=0,
            appended=appended, main_writes=len(appended), original552_unchanged=True, original504_unchanged=True,
            original_model_papers_unchanged=True, deployed_HTTP='A pending, no network performed here',
            expected_API=dict(path=str(expected_path), sha256=sha(expected_path)),
            companies=[dict(instrument_id=row['instrument_id'], original_work_id=raw.work_id, safe_work_id=safe.work_id,
                profile_sha256=jd(preview), **proof) for row, raw, safe, preview, proof in prepared])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('check', 'publish'))
    parser.add_argument('--approval', type=Path, required=True)
    parser.add_argument('--result', type=Path, required=True)
    args = parser.parse_args()
    result_path = args.result.resolve()
    assert result_path.parent == HERE and result_path.name.startswith('b-') and not result_path.exists()
    with op.offline():
        with result_path.open('x') as stream:
            json.dump(dict(task='6.GI', state='started', action=args.action, main_writes=0, model_calls=0), stream)
        try:
            result = publication(args.approval, apply=args.action == 'publish')
        except BaseException as exc:
            op.save(result_path, dict(task='6.GI', state='failed', error_type=type(exc).__name__, error=str(exc)[:900],
                main_publication_may_be_partial=args.action == 'publish', automatic_retry=False))
            raise
        op.save(result_path, result)
    print(json.dumps({k: v for k, v in result.items() if k not in {'companies'}}, ensure_ascii=False))
