"""6.HI four planned inputs only; no authority, host, network or model calls."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tarfile

REPO = Path('/home/python/Quote')
CHANGE = REPO/'openspec/changes/restore-company-profile-llm-led-generalization'
HERE = Path(__file__).resolve().parent
HG = CHANGE/'workpaper-original-eleven-research-delivery-20261208'
HC = CHANGE/'workpaper-hosted-prospective20-20261207'
GZ = CHANGE/'workpaper-v19-prospective20-20261207/engineering'
ORDER = ['002797.SZ', '603197.SH', '600919.SH', '000090.SZ']
QUESTIONS = {
    '600919.SH': '营业收入中除利息净收入和手续费及佣金净收入以外的主要组成及对应业务活动、原文明示口径是什么？',
    '000090.SZ': '工程施工、房地产销售、物业出租及其他服务的收入分别由何种交付/履约形成，报告如何说明确认时点或进度？',
}
BUDGET = dict(seconds=18000, tokens=15000000, physical_requests=35, recoveries=8,
    logical_seconds=2700, priced_cost_cny='10', billing_mode='development_unpriced', max_per_logical_request=1)


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def put(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = (json.dumps(value, ensure_ascii=False, indent=2)+'\n').encode()
    if path.exists() and path.read_bytes() != encoded:
        raise FileExistsError('refuse replacing prepared input: '+str(path))
    path.write_bytes(encoded)
    return dict(path=str(path), sha256=sha(path))


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def offline(event, args):
    if event in {'socket.getaddrinfo', 'socket.connect', 'socket.connect_ex', 'socket.sendto'}:
        raise AssertionError('HI B1 preparation forbids network')


def bootstrap(root):
    helper = module('hi_original_source_owner', GZ/'live_operator.py')
    helper.bootstrap(REPO, root)
    return helper


def prepare(root):
    from research.company_profile.runtime import CompanyProfileResearchWriter
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.task_entry import CompanyProfileTaskPlan, logical_route_snapshot, _validate_route_snapshot
    from research.company_profile.workpaper_review import CURRENT_DRAFT_REVIEW_POLICY, workpaper_hash
    from utils.llm.models import LlmConfig

    config_path = REPO/'config/13_llm.json'
    config = LlmConfig.from_mapping(read(config_path)['llm'])
    source_cohort = read(HC/'source/cohort.json')
    companies = {c['instrument_id']: c for c in source_cohort['companies']}
    cohort = dict(order=ORDER, companies=[companies[c] for c in ORDER], knowledge_cutoff='2026-12-08',
        source_cohort=dict(path=str(HC/'source/cohort.json'), sha256=sha(HC/'source/cohort.json')),
        actions={c: 'enrich' if c in QUESTIONS else 'review_batch' for c in ORDER}, questions=QUESTIONS,
        state='planned_no_human_authority')
    cohort_ref = put(HERE/'cohort.json', cohort)
    cache = read(HC/'source/cache-index.json')
    assets = {c: dict(cache['assets'][c]) for c in ORDER}
    # Three private HC caches were archived; only Balong is in this four.
    hc_index = read(HC/'execution/original-evidence-index.json')
    archive = HC/'execution/original-execution.tar.gz'
    restored = {}
    for code, native in assets.items():
        if not Path(native['artifact_path']).exists():
            member = 'native/'+code+'.json.gz'
            row = next(r for r in hc_index['files'] if r['path'] == member)
            assert sha(archive) == hc_index['sha256']
            with tarfile.open(archive) as saved:
                item = saved.getmember(member)
                assert item.isfile()
                content = saved.extractfile(item).read()
            assert hashlib.sha256(content).hexdigest() == row['sha256'] == native['artifact_sha256']
            target = HERE/'inputs/native'/f'{code}.json.gz'
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists() and target.read_bytes() != content:
                raise FileExistsError(target)
            target.write_bytes(content)
            native.update(artifact_path=str(target), sealed_path=str(target))
            restored[str(target)] = dict(archive=str(archive), archive_sha256=sha(archive), member=member,
                sha256=row['sha256'])
        assert sha(native['artifact_path']) == native['artifact_sha256']
        assert sha(companies[code]['source_pdf']) == companies[code]['document_version']
    cache_ref = put(HERE/'cache-index.json', dict(input_cohort_sha256=cohort_ref['sha256'], assets=assets,
        original_cache_index=dict(path=str(HC/'source/cache-index.json'), sha256=sha(HC/'source/cache-index.json')),
        restored=restored))
    source_reader = CompanyProfileReadService(HG/'delivery')
    records, _ = source_reader._validated_snapshot()
    index_rows, files, parents = [], {}, {}
    for code in ORDER:
        chosen = [r for r in records if r.report.instrument_id == code]
        assert chosen
        output = HERE/'inputs/companies'/code/'output'
        writer = CompanyProfileResearchWriter(output)
        stock_files = []
        for record in chosen:
            target = writer.persist(record)
            original = source_reader.namespace_root/(record.work_id+'.json')
            assert target.read_bytes() == original.read_bytes()
            row = dict(path=str(target), sha256=sha(target), work_id=record.work_id,
                source_path=str(original), source_sha256=sha(original),
                runtime_relative_path=f'companies/{code}/output/company_profile_common_core.v1/{record.work_id}.json')
            stock_files.append(row)
            files[str(target)] = row['sha256']
        reader = CompanyProfileReadService(output)
        profile = reader.research_profile(code)
        assert profile == source_reader.research_profile(code)
        base = reader._latest_by_instrument(work_id=profile['latest_reading_work_id'], include_enrichments=True)[code]
        assert base.work_id == profile['latest_reading_work_id']
        parents[code] = dict(seed_output_root=str(output), records=stock_files, report=profile['report'],
            reading_work_id=base.work_id, workpaper_sha256=workpaper_hash(base.workpaper),
            current_profile_sha256=hashlib.sha256(json.dumps(profile, ensure_ascii=False, sort_keys=True).encode()).hexdigest(),
            current_fact_count=sum(row['fact'] is not None for row in profile['facts']))
        raw = read(HC/'engineering/plans'/f'{code}.planned.json')
        raw.update(run_id='6hi-'+code, action=cohort['actions'][code], authorization_status='planned', approval_reference='',
            knowledge_cutoff='2026-12-08', output_root=str(root/'pending/companies'/code/'output'),
            checkpoint_root=str(root/'pending/companies'/code/'checkpoints'), budget=BUDGET,
            extract=logical_route_snapshot(config, 'semantic_extraction', member_timeout_envelope=True),
            review=logical_route_snapshot(config, 'workpaper_review', member_timeout_envelope=True),
            workpaper_semantic_boundary_policy='company_profile_semantic_boundary.v2',
            source_gap_follow_up=False, review_plans=[], enrichment_plan=None)
        raw.pop('saved_selection', None)
        if code in QUESTIONS:
            raw['enrichment_plan'] = reader.plan_enrichment(code, request_id='6hi-enrich-'+code,
                base_work_id=base.work_id, targets=[dict(element='revenue_model', question=QUESTIONS[code])])['enrichment_plan']
        else:
            raw['review_plans'] = [reader.plan_review_recovery(code, request_id='6hi-current-review-'+code,
                reading_work_id=base.work_id, source_recheck_policy=CURRENT_DRAFT_REVIEW_POLICY)]
            assert not raw['review_plans'][0]['review_follow_up']['retained_stages']
        typed = CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
        assert typed.high_output_compact_mode and typed.workpaper_review_policy.endswith('v19.focused-source-review')
        for route in (typed.extract, typed.review):
            _validate_route_snapshot(config, route)
        path = HERE/'plans'/f'{code}.planned.json'
        ref = put(path, typed.model_dump(mode='json'))
        index_rows.append(dict(instrument_id=code, path=str(path.relative_to(HERE)), sha256=ref['sha256'],
            action=typed.action, report=profile['report'], reading_work_id=base.work_id,
            workpaper_sha256=workpaper_hash(base.workpaper), seed_output_root=str(output)))
    for native in assets.values():
        if Path(native['artifact_path']).is_relative_to(HERE):
            files[native['artifact_path']] = native['artifact_sha256']
    parent_ref = put(HERE/'parents-index.json', dict(stocks=parents, original_hg_delivery=str(HG/'delivery'),
        input_files=files, preserve_independent_limits=True, old_review_answers_not_model_input=True))
    result = dict(schema_version='company_profile_6hi_plans_index.v1', root=str(root/'pending'),
        state='planned_no_human_authority', order=ORDER, plans=index_rows, input_files=files,
        cohort_file=cohort_ref['path'], cohort_sha256=cohort_ref['sha256'],
        cache_index_file=cache_ref['path'], cache_index_sha256=cache_ref['sha256'], parents_index=parent_ref,
        shared_llm_config=dict(path=str(config_path), sha256=sha(config_path)),
        budget=BUDGET, source_gap_follow_up=False, authorized_bindings_created=0,
        b2_instruction='Copy each exact parent record to runtime_relative_path in fresh root; rebind only task output/checkpoint paths; original policies/review binding/report/hash unchanged. No reference or authority is included.')
    put(HERE/'plans-index.json', result)
    return dict(planned=4, authorized=0, records=sum(len(v['records']) for v in parents.values()),
        native_restored=len(restored), supplier_calls=0, state=result['state'])


if __name__ == '__main__':
    root = Path(sys.argv[1]).resolve(strict=True)
    assert root.parent == REPO/'data/QuoteBak' and root.name.startswith('company-profile-6hi-b1-')
    assert all(os.environ.get(key) == str(REPO/'data/QuoteBak') for key in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    sys.addaudithook(offline)
    bootstrap(root)
    print(json.dumps(prepare(root), ensure_ascii=False))
