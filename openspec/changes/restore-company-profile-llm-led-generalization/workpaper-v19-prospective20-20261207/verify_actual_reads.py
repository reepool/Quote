"""Verify fixed20 terminal query/export/disk/fresh reads, not semantic quality.

Source scripts/quote_dev_env.sh, then run with the Quote Python. Exit 2 means
the group is not terminal (no imports, exports, receipt or polling). Undispatched
stocks require an explicit final stop_reason and must have no profile/entry.
All actual deliveries, including failed partial drafts, are checked. Temporary
exports/logs are automatically removed; only hashes/counts/terminal diagnostics
are saved once to execution/actual-read-consistency-final.json. Never run tasks.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import sys
import tempfile

sys.dont_write_bytecode = True
from inspect_result import (BAK, HERE, TERMINAL, bootstrap, company_terminal, digest,
                            lineage_audit, load_plan, load_runtime, protect_io, read,
                            read_views, reference, require, sha, snapshot)

RECEIPT = HERE / 'execution/actual-read-consistency-final.json'


def verify_delivery(plan, code, root):
    from research.company_profile.annual_render import render_annual_profiles
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_element_payloads
    from research.company_profile.workpaper_delivery import project_workpaper_delivery
    from research.company_profile.workpaper_review import initial_review_models

    query, annual, exported = read_views(plan, code, root)
    require(query['production_authorization'] == 'not_authorized', 'production boundary changed')
    if annual is None:
        require(query['state'] == exported['state'] == 'not_found'
                and query['missing_instrument_ids'] == [code] and not exported['files'], 'invalid no-profile read')
        require(not list((Path(plan['output_root']) / 'company_profile_common_core.v1').glob('*.json')),
                'saved record silently omitted by reader')
        return dict(no_profile=True, query_sha256=digest(query), disk_fresh_equal=True)
    require(query['delivered'] == 1 and exported['state'] == 'completed', 'actual delivery missing')
    profile, = query['profiles']
    target = Path(exported['export_directory'])
    require(read(target / 'annual_profiles.json')['profiles'] == [annual], 'full annual export mismatch')
    require((target / 'annual_profiles.md').read_text(encoding='utf-8') == render_annual_profiles([annual]),
            'annual markdown mismatch')
    profiles = [read(p) for p in exported['files'] if Path(p).suffix == '.json' and Path(p).name not in
                {'annual_profiles.json', 'research_profiles.json', 'export_manifest.json'}]
    require(profiles == [profile], 'full query disk mismatch')
    require([Path(p).read_text(encoding='utf-8') for p in exported['files']
             if Path(p).suffix == '.md' and Path(p).name not in {'annual_profiles.md', 'profiles.md'}]
            == [profile['workpaper_markdown']], 'workpaper markdown mismatch')
    research = read(target / 'research_profiles.json')
    safe, = research['profiles']
    path = Path(plan['output_root']) / 'company_profile_common_core.v1' / (profile['work_id'] + '.json')
    record = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text(encoding='utf-8'))
    paper = record.workpaper.model_dump(mode='json')
    delivery = project_workpaper_delivery(record.workpaper)
    require(profile['workpaper'] == paper and profile['workpaper_receipts'] == list(record.workpaper_receipts)
            and profile['workpaper_delivery'] == safe['delivery'] == delivery, 'raw/delivery restrictions differ')
    review = record.workpaper.quality_review
    models = initial_review_models(review)
    require(profile['workpaper_summary'].get('review_models', []) == models, 'review_models lost')
    require(safe['limitations'] == paper['limitations'] and safe['reading_scope'] == paper['reading_scope']
            and safe['generation'] == paper.get('generation')
            and safe['source_element_statuses'] == {n: {k: e.get(k, []) for k in ('status', 'limitations')}
                for n, e in workpaper_element_payloads(paper).items()}
            and safe['review']['calls'] == ([c.model_dump(mode='json') for c in review.calls] if review else [])
            and safe['review']['status'] == (review.status if review else None), 'limits/gaps/review attribution lost')
    require(research['research_only'] and research['formal_acceptance'] == 'not_assessed'
            and all(a['production_authorization'] == 'not_authorized' for a in
                    (profile, annual, research, read(target / 'annual_profiles.json'))), 'research boundary changed')
    lineage = lineage_audit(plan, annual)
    require(annual['base_work_id'] in {r['work_id'] for r in lineage}
            and profile['work_id'] in {r['work_id'] for r in lineage}, 'query/annual lineage mismatch')
    return dict(no_profile=False, query_work_id=profile['work_id'], base_work_id=annual['base_work_id'],
        latest_reading_work_id=annual['latest_reading_work_id'], review_models=models,
        query_sha256=digest(query), annual_sha256=digest(annual), delivery_sha256=digest(delivery),
        gap_count=len(annual['information_gaps']), limitations_sha256=digest(safe['limitations']),
        lineage=[dict(work_id=r['work_id'], kind=r['kind'], record=r['record']) for r in lineage],
        export_hashes={Path(p).name: sha(p) for p in exported['files']}, disk_fresh_equal=True)


def main():
    runtime = load_runtime()
    final_path = HERE / 'execution/final-status.json'
    if not final_path.is_file():
        print(json.dumps(dict(state='waiting_for_group_terminal', reason='no final-status.json')))
        return 2
    final = read(final_path)
    codes = [r['instrument_id'] for r in final['results']]
    undispatched = final['undispatched']
    if final['state'] != 'terminal' or final['in_flight']:
        print(json.dumps(dict(state='waiting_for_group_terminal', reason='group still active')))
        return 2
    require(len(codes) == len(set(codes)) and len(undispatched) == len(set(undispatched))
            and not set(codes) & set(undispatched)
            and set(codes) | set(undispatched) == set(runtime['order'])
            and all(r['state'] in TERMINAL for r in final['results'])
            and (not undispatched or final.get('stop_reason')), 'all20 must be terminal or explicitly undispatched')
    require(read(Path(runtime['root']) / 'status.json') == final, 'final/root status mismatch')
    require(not RECEIPT.exists(), 'existing final receipt protected; do not repeat exports')
    plans = {code: load_plan(runtime, code) for code in runtime['order']}
    before = {code: snapshot(plan) for code, plan in plans.items()}
    evidence = dict(schema_version='company_profile_6gz_actual_read_consistency.v1',
        checked_at=datetime.now(timezone.utc).isoformat(), semantic_quality='not_assessed',
        formal_acceptance='not_assessed', production_authorization='not_authorized',
        runtime=reference(HERE / 'execution/runtime.json'), final_status=reference(final_path),
        helper_sha256=sha(Path(__file__)), inspect_helper_sha256=sha(HERE / 'inspect_result.py'), companies=[])
    with tempfile.TemporaryDirectory(prefix='company-profile-6gz-read-verify-', dir=BAK) as directory:
        root = Path(directory).resolve()
        protect_io(root, RECEIPT)
        try:
            bootstrap(runtime, root)
            for code in runtime['order']:
                row = dict(instrument_id=code)
                try:
                    if code in undispatched:
                        require(not (Path(runtime['root']) / 'entries' / (code + '.json')).exists(),
                                'undispatched company has an entry')
                        require(not list((Path(runtime['root']) / 'terminals').glob(code + '.*json')),
                                'undispatched company has terminal artifacts')
                        terminal = dict(state='undispatched', stop_reason=final['stop_reason'])
                        terminal_files = []
                    else:
                        terminal, terminal_files = company_terminal(runtime, code, plans[code])
                        require(terminal == next(r for r in final['results'] if r['instrument_id'] == code),
                                'company terminal summary changed')
                    row.update(terminal=terminal, terminal_files=[reference(p) for p in terminal_files])
                    row.update(verify_delivery(plans[code], code, root))
                    require(code not in undispatched or row['no_profile'], 'undispatched stock has a profile')
                    require(not row['no_profile'] or code in undispatched or not terminal['success'],
                            'successful company has no profile')
                    if not row['no_profile']:
                        item = terminal.get('item') or {}
                        follow = item.get('source_gap_follow_up') or {}
                        expected = set(terminal.get('first_work_ids') or [])
                        expected.update(wid for wid in (item.get('work_id'), follow.get('work_id')) if wid)
                        require(expected <= {r['work_id'] for r in row['lineage']},
                                'actual terminal work IDs absent from reader lineage')
                    row['state'] = 'passed'
                except Exception as exc:
                    row.update(state='failed', error_type=type(exc).__name__, error=str(exc))
                evidence['companies'].append(row)
            require(before == {code: snapshot(plan) for code, plan in plans.items()}, 'company inputs changed')
            require(read(final_path) == final and read(Path(runtime['root']) / 'status.json') == final,
                    'group changed during verification')
            evidence['input_hashes_unchanged'] = True
        except Exception as exc:
            evidence.update(error_type=type(exc).__name__, error=str(exc))
        finally:
            logging.shutdown()
        evidence['state'] = ('passed' if not evidence.get('error') and len(evidence['companies']) == 20
                             and all(r['state'] == 'passed' for r in evidence['companies']) else 'failed')
    evidence.update(temporary_exports_removed=not root.exists(), temporary_root=str(root),
        network_requests=0, database_opens=0, business_entries_executed=0, model_requests=0)
    with RECEIPT.open('x', encoding='utf-8') as stream:
        json.dump(evidence, stream, ensure_ascii=False, indent=2)
    print(json.dumps(dict(state=evidence['state'], receipt=str(RECEIPT))))
    return 0 if evidence['state'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
