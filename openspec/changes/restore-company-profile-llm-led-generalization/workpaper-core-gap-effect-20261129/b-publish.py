"""6.GC mechanical publication; NEVER call models or synthesize source verdicts.

Commands (all paths absolute):
  python b-publish.py diff-ninghu --record <actual-new-record> --sha256 <A-hash>
  python b-publish.py check-enrich --approval <A-publication-approval.json> --result <this-card/b-enrich-check.json>
  python b-publish.py publish-enrich --approval <same-A-approved-file> --result <this-card/b-enrich-publication.json>
  python b-publish.py continue-enrich --approval <A-continuation.json> --result <this-card/b-publication-continuation.json>

Only the two enrich stocks can be published. Ninghu only emits a comparison for
A's successor decision: this script never merges its facts or publishes it.

A's approval JSON must contain authorized=true, source_review_complete=true,
b_plan_sha256, publisher_sha256 (this script), and targets. Each target contains:
instrument_id, record_path, sha256, before_profile_sha256, previous_root_work_id,
previous_root_workpaper_sha256, previous_reading_work_id,
previous_reading_workpaper_sha256, and optional lineage_files=[{path,sha256}].
record_path is the exact A-approved raw runtime. No use_review is required when
A has approved all actual content; the script never invents/binds decisions.
Missing ancestry is supplied only by
the exact lineage_files; existing main files are never overwritten.

check-enrich stages only the necessary same-report lineage in a fresh QuoteBak
directory. It returns preview hashes and proves old fact protections unchanged.
publish-enrich repeats that check before any main write, appends via the original
writer, then compares the original research API projection, query/export/fresh
reads. Actual HTTP route/deployment verification belongs to A; this command does
not duplicate the asynchronous route call in a restricted local IPC environment.
No command is run by B before A's actual source review and explicit approval.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
PLAN = HERE / 'b-plan.json'
BASELINE = ROOT / 'data/QuoteBak/company-profile-6gc-a-jfMoldgZ/baseline.json'
ENRICH = {'601818.SH', '300059.SZ'}


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def jd(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def record_at(path, expected=None):
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    if expected is not None and sha(path) != expected:
        raise ValueError('A-approved record hash changed: ' + str(path))
    return CompanyProfileRuntimeRecordV3.model_validate_json(Path(path).read_text())


def ninghu_diff(path, expected):
    """Pure comparison: no new record, decision, merged fact or successor marker."""
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper import workpaper_elements
    record = record_at(path, expected)
    assert record.report.instrument_id == '600377.SH'
    reader = CompanyProfileReadService(MAIN)
    before = reader.research_profile('600377.SH')
    assert before['report'] == record.report.model_dump(mode='json')
    old = {(f['element'], f['fact_id']): f for f in before['facts']
        if f['reading_work_id'] == before['latest_reading_work_id']}
    new = {(element, fact.fact_id): fact.model_dump(mode='json')
        for element, body in workpaper_elements(record.workpaper).items() for fact in body.facts}
    # Let the existing reader decide the same-parent coexistence, without
    # changing a model fact/identity or constructing a replacement policy.
    from research.company_profile.runtime import CompanyProfileResearchWriter
    with TemporaryDirectory(prefix='company-profile-6gc-ninghu-read-') as directory:
        writer = CompanyProfileResearchWriter(directory)
        for existing in reader._validated_snapshot()[0]:
            if existing.report == record.report:
                writer.persist(existing)
        assert not (writer.output_root/(record.work_id+'.json')).exists()
        writer.persist(record)
        natural = CompanyProfileReadService(directory).research_profile('600377.SH')
    old_visible = [row for row in before['facts'] if row['fact'] is not None]
    new_visible = [row for row in natural['facts'] if row['fact'] is not None]
    missing_old = [row for row in old_visible if not any(
        candidate['element'] == row['element'] and candidate['fact'] == row['fact']
        for candidate in new_visible)]
    emitted_new = [row for row in new_visible if row['reading_work_id'] == record.work_id]
    return dict(task='6.GC', state='ninghu_diff_only_A_successor_decision_required',
        current_profile_sha256=jd(before), previous_root_work_id=before['base_work_id'],
        previous_reading_work_id=before['latest_reading_work_id'], current_readings=before['readings'],
        new_work_id=record.work_id, new_record_path=str(Path(path).resolve()), new_record_sha256=expected,
        differences=[dict(element=key[0], fact_id=key[1], current=old.get(key), actual_new=new.get(key))
            for key in sorted(old.keys() | new.keys()) if (old.get(key) or {}).get('fact') != new.get(key)],
        original_current_visible_content=before['facts'],
        new_quality_review=record.workpaper.quality_review.model_dump(mode='json')
            if record.workpaper.quality_review else None,
        natural_reader_preview=dict(base_work_id=natural['base_work_id'],
            latest_reading_work_id=natural['latest_reading_work_id'],
            readings=natural['readings'], facts=natural['facts'],
            missing_previously_visible_facts=missing_old, actual_new_visible_facts=emitted_new,
            all_previous_visible_content_retained=not missing_old,
            exact_visible_fact_duplicates=len(new_visible)-len({jd(row['fact']) for row in new_visible}),
            decision='A may accept natural coexistence or keep the new record as independent delivery'),
        publication_executed=False, automatic_merge=False, model_calls=0)


def enrich(approval_path, *, apply):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan
    from research.company_profile.workpaper_review import ReviewRecoveryLink, workpaper_hash
    approval = read(approval_path)
    assert approval.get('authorized') is True and approval.get('source_review_complete') is True
    assert approval['b_plan_sha256'] == sha(PLAN) and approval['publisher_sha256'] == sha(__file__)
    targets = approval['targets']
    assert 1 <= len(targets) <= 2
    stocks = [t['instrument_id'] for t in targets]
    assert len(set(stocks)) == len(stocks) and set(stocks) <= ENRICH
    protected = read(BASELINE)['research_files']
    assert len(protected) == 501
    assert all(sha(ROOT/name) == expected for name, expected in protected.items())
    reader = CompanyProfileReadService(MAIN)
    main_records = reader._validated_snapshot()[0]
    prepared = []
    # Preview ALL targets before the first real write. No all-research copy.
    with TemporaryDirectory(prefix='company-profile-6gc-publish-') as temporary:
        for target in targets:
            stock = target['instrument_id']
            record = record_at(target['record_path'], target['sha256'])
            assert record.report.instrument_id == stock
            identity = record.execution.input_identity.processing_identity
            assert 'independent_research_release' not in identity, 'enrich must not replace the current root'
            link = WorkpaperEnrichmentPlan.model_validate(identity['workpaper_enrichment'])
            assert link.report == record.report
            before = reader.research_profile(stock)
            assert jd(before) == target['before_profile_sha256'], 'current full profile drift'
            assert before['base_work_id'] == target['previous_root_work_id']
            assert before['latest_reading_work_id'] == target['previous_reading_work_id']
            by_id = {r.work_id: r for r in main_records if r.report == record.report}
            assert workpaper_hash(by_id[before['base_work_id']].workpaper) == target['previous_root_workpaper_sha256']
            assert workpaper_hash(by_id[before['latest_reading_work_id']].workpaper) == target['previous_reading_workpaper_sha256']
            supplied = {}
            for row in target.get('lineage_files', []):
                ancestor = record_at(row['path'], row['sha256'])
                assert ancestor.report == record.report and ancestor.work_id not in supplied
                supplied[ancestor.work_id] = ancestor
            assert record.work_id not in by_id and record.work_id not in supplied, 'never overwrite existing history'
            supplied[record.work_id] = record
            ordered, visiting = [], set()
            def require_ancestry(item):
                if item.work_id in visiting:
                    raise ValueError('cyclic lineage')
                if any(r.work_id == item.work_id for r in ordered):
                    return
                visiting.add(item.work_id)
                policy = item.execution.input_identity.processing_identity
                raw = policy.get('workpaper_review_recovery') or policy.get('workpaper_enrichment')
                assert raw, 'missing original owner lineage'
                model = ReviewRecoveryLink if policy.get('workpaper_review_recovery') else WorkpaperEnrichmentPlan
                parent_link = model.model_validate(raw)
                parent = by_id.get(parent_link.base_work_id) or supplied.get(parent_link.base_work_id)
                assert parent is not None and parent.report == item.report
                assert workpaper_hash(parent.workpaper) == parent_link.base_workpaper_sha256
                if parent.work_id not in by_id:
                    require_ancestry(parent)
                visiting.remove(item.work_id)
                ordered.append(item)
            require_ancestry(record)
            assert {r.work_id for r in ordered} == set(supplied), 'only necessary ancestry may be appended'
            stage_root = Path(temporary)/stock
            stage_writer = CompanyProfileResearchWriter(stage_root)
            for existing in by_id.values():
                stage_writer.persist(existing)
            for item in ordered:
                stage_writer.persist(item)
            preview_reader = CompanyProfileReadService(stage_root)
            preview = preview_reader.research_profile(stock)
            assert preview['base_work_id'] == before['base_work_id']
            assert preview['latest_reading_work_id'] == record.work_id, 'original reader did not fuse the new lineage'
            old_facts = {(r['reading_work_id'], r['element'], r['fact_id']): r for r in before['facts']}
            new_facts = {(r['reading_work_id'], r['element'], r['fact_id']): r for r in preview['facts']}
            assert all(new_facts.get(key) == value for key, value in old_facts.items()), 'old facts/use restrictions changed'
            prepared.append((target, record, ordered, preview,
                preview_reader.query((stock,))['profiles']))

        appended, verified = [], []
        if apply:
            writer = CompanyProfileResearchWriter(MAIN)
            for target, record, ordered, preview, expected_query in prepared:
                stock = target['instrument_id']
                assert jd(CompanyProfileReadService(MAIN).research_profile(stock)) == target['before_profile_sha256']
                for item in ordered:
                    path = writer.output_root/(item.work_id+'.json')
                    assert not path.exists(), 'never overwrite original or an earlier publication'
                    output = writer.persist(item)
                    appended.append(dict(instrument_id=stock, work_id=item.work_id, path=str(output), sha256=sha(output)))
                fresh = CompanyProfileReadService(MAIN)
                assert fresh.research_profile(stock) == preview
                queried = fresh.query((stock,))['profiles']
                assert queried == expected_query
                exported = fresh.export((stock,), export_directory=Path(temporary)/('export-'+stock))
                assert exported['profiles'] == queried
                assert read(Path(exported['export_directory'])/'annual_profiles.json')['profiles'] == [preview]
                assert fresh.research_profiles([stock])['profiles'] == [preview]
                assert CompanyProfileReadService(MAIN).research_profile(stock) == preview
                verified.append(stock)
        assert all(sha(ROOT/name) == expected for name, expected in protected.items())
        return dict(task='6.GC', state='published' if apply else 'checked_not_published',
            approval_sha256=sha(approval_path), publisher_sha256=sha(__file__),
            targets=[dict(instrument_id=r.report.instrument_id, work_id=r.work_id,
                preview_profile_sha256=jd(p), necessary_new_records=[i.work_id for i in ordered])
                for _, r, ordered, p, _ in prepared], appended=appended,
            original_501_files_unchanged=True, API_projection_query_export_fresh_verified=verified,
            deployed_HTTP='A_verifies_separately', in_process_async_route='not_repeated',
            ninghu_publication=False, model_calls=0,
            temporary_lineage_and_exports_removed_on_exit=True)


def continue_enrich(approval_path):
    """Exact 6.GC partial-write continuation: accept light, append East once.

    No full-main reader, staging copy, API coroutine or semantic transformation.
    The continuation manifest repeats both original targets unchanged, adds
    continuation=true and continued_from={path,sha256} for the original approval,
    and binds this publisher's new hash. A handles actual HTTP/read verification.
    """
    from research.company_profile.runtime import CompanyProfileResearchWriter
    from research.company_profile.workpaper_enrichment import WorkpaperEnrichmentPlan
    from research.company_profile.workpaper_review import workpaper_hash
    approval = read(approval_path)
    assert approval.get('authorized') is True and approval.get('source_review_complete') is True
    assert approval.get('continuation') is True
    assert approval['publisher_sha256'] == sha(__file__) and approval['b_plan_sha256'] == sha(PLAN)
    previous = approval['continued_from']
    assert sha(previous['path']) == previous['sha256']
    original = read(previous['path'])
    assert original.get('authorized') is True and original.get('source_review_complete') is True
    targets = {row['instrument_id']: row for row in approval['targets']}
    original_targets = {row['instrument_id']: row for row in original['targets']}
    assert len(approval['targets']) == 2 and set(targets) == ENRICH
    assert targets == original_targets, 'original approved target hashes/lineage must not change'
    protected = read(BASELINE)['research_files']
    assert len(protected) == 501
    assert all(sha(ROOT/name) == expected for name, expected in protected.items())
    namespace = MAIN/'company_profile_common_core.v1'
    light, east = targets['601818.SH'], targets['300059.SZ']
    light_record = record_at(light['record_path'], light['sha256'])
    light_path = namespace/(light_record.work_id+'.json')
    assert sha(light_path) == light['sha256'], 'already-written light differs from exact approved raw'
    del light_record
    record = record_at(east['record_path'], east['sha256'])
    assert record.report.instrument_id == '300059.SZ'
    output = namespace/(record.work_id+'.json')
    assert not output.exists(), 'East already exists; never replay or overwrite it'
    original_namespace = {Path(name).name for name in protected
        if (ROOT/name).parent == namespace}
    assert {p.name for p in namespace.glob('*.json')} == original_namespace | {light_path.name}
    policy = record.execution.input_identity.processing_identity
    assert 'independent_research_release' not in policy
    link = WorkpaperEnrichmentPlan.model_validate(policy['workpaper_enrichment'])
    assert link.report == record.report and not east.get('lineage_files'), 'this continuation needs no missing parent'
    parent = record_at(namespace/(link.base_work_id+'.json'))
    assert parent.report == record.report and workpaper_hash(parent.workpaper) == link.base_workpaper_sha256
    del parent
    for key, expected_key in (('previous_root_work_id', 'previous_root_workpaper_sha256'),
        ('previous_reading_work_id', 'previous_reading_workpaper_sha256')):
        predecessor = record_at(namespace/(east[key]+'.json'))
        assert predecessor.report == record.report and workpaper_hash(predecessor.workpaper) == east[expected_key]
        del predecessor
    assert hashlib.sha256(record.model_dump_json(indent=2).encode()).hexdigest() == east['sha256']
    # The only research write in this command; light and old501 are untouched.
    saved = CompanyProfileResearchWriter(MAIN).persist(record)
    assert saved == output and sha(saved) == east['sha256']
    assert sha(light_path) == light['sha256']
    assert all(sha(ROOT/name) == expected for name, expected in protected.items())
    return dict(task='6.GC', state='continued_east_appended_once',
        approval_sha256=sha(approval_path), publisher_sha256=sha(__file__),
        original_approval_sha256=previous['sha256'],
        accepted_already_written=[dict(instrument_id='601818.SH', path=str(light_path), sha256=light['sha256'], rewritten=False)],
        appended=[dict(instrument_id='300059.SZ', work_id=record.work_id, path=str(saved), sha256=sha(saved))],
        original_501_files_unchanged=True, exact_raw_model_restrictions_preserved=True,
        full_main_reader_created=False, staging_or_full_validation_repeated=False,
        API_query_export_fresh='A_independent_read_HTTP_verification',
        ninghu_publication=False, model_calls=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('action', choices=('diff-ninghu', 'check-enrich', 'publish-enrich', 'continue-enrich'))
    parser.add_argument('--record', type=Path)
    parser.add_argument('--sha256')
    parser.add_argument('--approval', type=Path)
    parser.add_argument('--result', type=Path, help='Fresh b-*.json receipt in this card directory; required for enrich')
    args = parser.parse_args()
    assert all(os.environ.get(k) == str(ROOT/'data/QuoteBak') for k in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'))
    assert os.path.ismount(ROOT/'data/QuoteBak') and os.access(ROOT/'data/QuoteBak', os.W_OK)
    if args.action == 'diff-ninghu':
        if args.record is None or args.sha256 is None:
            parser.error('diff-ninghu requires the actual record and A-verified --sha256')
        result = ninghu_diff(args.record, args.sha256)
    else:
        if args.approval is None:
            parser.error('enrich requires the exact A --approval manifest')
        if args.result is None:
            parser.error('enrich requires --result; stdout is not the authoritative receipt')
        result_path = args.result.resolve()
        if result_path.parent != HERE or not result_path.name.startswith('b-') or result_path.suffix != '.json':
            parser.error('--result must be a b-*.json file in this card directory')
        if result_path.exists():
            parser.error('--result must be fresh; prior evidence is never overwritten')
        started = dict(task='6.GC', action=args.action, state='started', model_calls=0,
            approval_path=str(args.approval.resolve()), publisher_sha256=sha(__file__))
        # Reserve a writable durable receipt BEFORE any possible research write.
        with result_path.open('x', encoding='utf-8') as stream:
            json.dump(started, stream, ensure_ascii=False, indent=2)
        from research.company_profile.task_entry import _save_result
        try:
            result = continue_enrich(args.approval) if args.action == 'continue-enrich' else enrich(
                args.approval, apply=args.action == 'publish-enrich')
        except BaseException as exc:
            _save_result(result_path, dict(started, state='failed', error_type=type(exc).__name__,
                error=str(exc)[:600], publication_may_be_partial=args.action in {'publish-enrich', 'continue-enrich'},
                automatic_retry=False, original_receipt_retained=True))
            raise
        result['receipt_path'] = str(result_path)
        _save_result(result_path, result)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    def deny_network(*args, **kwargs):
        raise RuntimeError('6.GC mechanical publication forbids network/model calls')
    with patch('socket.getaddrinfo', deny_network), patch('socket.create_connection', deny_network), patch('socket.socket.connect', deny_network):
        main()
