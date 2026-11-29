"""6.FZ four known-report observation: parameter adapter, no semantic loop.

prepare is offline. Only the main thread runs `run` in its approved network
environment after A writes the exact plan/method/reference freeze. Never resume
or rerun this group's consumed marker. FY/FN helpers are imported unchanged.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import fcntl
from functools import lru_cache
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
FY = HERE.parent / 'workpaper-prospective20-closeout-20261128'
FY_OPERATOR = FY / 'prospective20_operator.py'
CARD = HERE.parent / 'company-profile-automatic-delivery-check-card.md'
PLAN = HERE / 'b-plan.json'
BASELINE = HERE / 'b-protection-baseline.json'
A_BASELINE = ROOT / 'data/QuoteBak/company-profile-6fz-a-WDe9Nx03/baseline.json'
OUTPUT = HERE / 'raw4'
CHECKPOINT = HERE / 'execution'
STOCKS = ('002463.SZ', '603605.SH', '002807.SZ', '601156.SH')
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
LIMITS = dict(company_seconds=6000, company_tokens=1000000, company_physical=10,
    company_recoveries=3, per_logical_recovery=1, company_priced_cny='10',
    group_seconds=12600, group_tokens=4000000, group_physical=40, concurrency=4)


@lru_cache(maxsize=1)
def adapter():
    spec = importlib.util.spec_from_file_location('six_fz_imported_fy', FY_OPERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # These are parameter seams in the operator, never edits to FY or app code.
    module.HERE, module.PLAN = HERE, PLAN
    module.OUTPUT, module.CHECKPOINT = OUTPUT, CHECKPOINT
    module.identity, module.guard, module.protected = identity, guard, protected
    module.ready_reference = reference_for
    module.runtime_binding = runtime_binding
    return module


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def digest(path):
    import hashlib
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, value):
    from research.company_profile.task_entry import _save_result
    path = Path(path)
    assert path.resolve().is_relative_to(HERE), 'evidence outside B write set'
    path.parent.mkdir(parents=True, exist_ok=True)
    _save_result(path, value)


def identity():
    from research.company_profile.workpaper import BUSINESS_ROLE_REVIEW_POLICY
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_metric_format import (
        GROUPED_DECIMAL_METRIC_FORMAT_POLICY, METRIC_FORMAT_FLAG,
    )
    value = workpaper_processing_identity(real=True, review=True,
        review_profile='semantic_extraction__scorpio_grok', subject_scope_limits=True,
        business_role_review_policy=BUSINESS_ROLE_REVIEW_POLICY)
    value[METRIC_FORMAT_FLAG] = GROUPED_DECIMAL_METRIC_FORMAT_POLICY
    value.update(logical_request_timeout_seconds=2450.0,
        review_max_output_tokens=16384, repair_profile='semantic_extraction__deepseek')
    assert value['prompt_version'].endswith('.v22')
    assert value['workpaper_review_policy'] == 'company_profile_workpaper_review.v16'
    assert value['workpaper_subject_scope_limit_policy'] == 'source_review_exact_subject_limits.v1'
    return value


def rows():
    source = {r['instrument_id']: r for r in read(FY / 'a-sample-manifest.json')['companies']}
    return [{**source[stock], 'document_version': source[stock]['pdf_sha256']} for stock in STOCKS]


def protected():
    baseline = read(BASELINE)
    authority = read(A_BASELINE)
    assert len(authority['protected_research']) == 453
    assert {str(ROOT / p): h for p, h in authority['protected_research'].items()} == baseline['main_writer']
    changed = [p for p, h in baseline['main_writer'].items() if not Path(p).is_file() or digest(p) != h]
    current = {str(p) for p in MAIN.rglob('*') if p.is_file()}
    assert not changed and current == set(baseline['main_writer']), 'original59 writer changed'
    seal = read(FY / 'a-original-run-seal.json')
    assert seal['manifest_count'] == len(seal['manifest']) == 393
    assert all(digest(ROOT / p) == h for p, h in seal['manifest'].items()), 'FY393 changed'
    return dict(main_writer_files=len(current), main_writer_same=True,
        FY_sealed_files=393, FY_sealed_same=True, original59_writes=0,
        git_mutations=0)


def runtime_binding(config):
    from dataclasses import asdict
    import hashlib
    from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactExtractor
    paths = set()
    for directory in ('research', 'utils', 'config'):
        paths.update(p for p in (ROOT / directory).rglob('*') if p.is_file()
            and (p.suffix == '.py' or directory == 'config')
            and '__pycache__' not in p.parts)
    paths.update((ROOT / '.env', Path(__file__), FY_OPERATOR,
        adapter().ORIGINAL, BASELINE, A_BASELINE, FY / 'a-sample-manifest.json',
        FY / 'b1-grouped-metric-self-check.json'))
    hashes = {str(p): digest(p) for p in sorted(paths) if p.is_file()}
    profiles = {k: asdict(v) for k, v in config.profiles.items()}
    actual = []
    for name, p in config.profiles.items():
        actual.append(dict(profile=name, model=p.model,
            logical_seconds=p.timeout_seconds, physical_seconds=p.attempt_timeout_seconds,
            reasoning_effort=p.reasoning_effort, max_retries=p.max_retries,
            max_schema_repair_attempts=p.max_schema_repair_attempts))
    return dict(files_sha256=hashes, bundle_sha256=adapter().jd(hashes),
        profiles_sha256=adapter().jd(profiles), identity=identity(),
        identity_sha256=adapter().jd(identity()), actual_models=actual,
        extractor_version=BusinessProfilePdfArtifactExtractor().extractor_version,
        credential_present={hashlib.sha256(k.encode()).hexdigest():
            bool(os.environ.get(v.api_key_env)) for k, v in config.profiles.items()})


def check_reuse():
    path = FY / 'b1-grouped-metric-self-check.json'
    receipt = read(path)
    expected = {**receipt['files_sha256'],
        **receipt['final_source_semantic_alignment']['latest_source_hashes']}
    assert all(digest(ROOT / p) == h for p, h in expected.items()), '102+7 tested source drift'
    old_roots = [Path(receipt['cleanup']['own_root']),
        Path(receipt['business_role_review_followup']['cleanup']['own_root']),
        Path(receipt['final_source_semantic_alignment']['cleanup']['own_root'])]
    old_roots += [Path(r['path']) for r in read(FY / 'a-final-close.json')['cleanup']]
    assert all(not p.exists() for p in old_roots), 'ended FY private root remains; report owner first'
    return dict(receipt=str(path), receipt_sha256=digest(path), exact_source_hashes=expected,
        reused_distinct_cases='102 grouped-format + 7 final source-alignment',
        semantic_effect='not measured by offline engineering checks',
        previous_roots=[dict(path=str(p), absent=True) for p in old_roots],
        predevelopment_deleted_bytes=0)


def prepare(temp_root):
    module = adapter(); module.environment()
    assert not (CHECKPOINT / 'group-started.json').exists()
    assert not PLAN.exists() or read(PLAN)['state'] == 'planned_waiting_A_freeze'
    assert temp_root.parent == ROOT / 'data/QuoteBak' and temp_root.name.startswith('company-profile-6fz-b-')
    assert temp_root.is_dir() and os.access(temp_root, os.W_OK)
    reuse = check_reuse()
    assert MAIN.is_dir()
    # Hashes only: no old answers are loaded to prepare a new model input.
    if not BASELINE.exists():
        save(BASELINE, dict(main_writer={str(p): digest(p) for p in sorted(MAIN.rglob('*')) if p.is_file()},
            FY_seal_sha256=digest(FY / 'a-original-run-seal.json'),
            git_status=subprocess.check_output(['git', 'status', '--short', '--branch'], cwd=ROOT, text=True),
            head=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()))
    _, config, access = module.configuration()
    binding = runtime_binding(config)
    assert all(binding['credential_present'].values())
    from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactExtractor, BusinessProfilePdfArtifactStore
    extractor, store = BusinessProfilePdfArtifactExtractor(), BusinessProfilePdfArtifactStore()
    sources = []
    for row in rows():
        asset = access.get_effective_asset(row['instrument_id'], fiscal_year=2025, knowledge_cutoff=module.CUTOFF)
        keys = ('instrument_id', 'fiscal_year', 'report_period', 'source', 'source_announcement_id', 'published_at', 'content_hash')
        assert asset and all(asset.get(k) == row[k] for k in keys), 'official metadata drift'
        assert digest(row['pdf']) == row['document_version']
        parameters = extractor._parameter_hash(set(), ocr_mode='none', recovery_policy='native_first')
        cache = store.artifact_path(row['pdf'], source_content_hash=row['document_version'],
            extractor_version=extractor.extractor_version, parameter_hash=parameters)
        assert cache.is_file(), 'required existing FY PDF cache missing'
        artifact = store.read_artifact(cache, source_file_id=None, source_pdf_path=row['pdf'],
            expected_content_hash=row['document_version'], expected_extractor_version=extractor.extractor_version,
            expected_parameter_hash=parameters)
        assert artifact.page_count == row['page_count'] and artifact.status != 'parse_failed'
        typed = module.typed_plan(row).model_dump(mode='json')
        typed['run_id'] = '6fz-' + row['instrument_id'].replace('.', '-')
        plan_path = HERE / 'b-plans' / (row['instrument_id'] + '.json')
        save(plan_path, typed)
        sources.append(dict(**row, qualification_current='known_material_strategy_observation_not_unseen',
            resolved_asset_id=asset['asset_id'], cache_path=str(cache), cache_sha256=digest(cache),
            cache_page_count=artifact.page_count, plan_path=str(plan_path), plan_sha256=digest(plan_path)))
    plan = dict(task='6.FZ', state='planned_waiting_A_freeze', model_sends=0, network_calls=0,
        sources=sources, ordered_stocks=list(STOCKS), knowledge_cutoff=module.CUTOFF,
        runtime=binding, protection=protected(), reuse=reuse, limits=LIMITS,
        roots=dict(output=str(OUTPUT), checkpoint=str(CHECKPOINT), temporary_db=str(temp_root)),
        single_run_lock=str(temp_root / 'b-run.lock'),
        existing_helpers=dict(fy=str(FY_OPERATOR), fn=str(module.ORIGINAL),
            functions=['run_company', 'shared_phases', 'GroupState', 'original_phases', 'seed_official_frontier', 'bound_config'],
            legacy_prefixes='FN reason/review request prefixes and FY started.allowance string inherited unchanged; only new6.FZ roots/identity/budget are active'),
        provenance='Fresh actual selection only; old answers/reviews/A references are never provider input; known material and not controlled causal identification',
        A_freeze_format=dict(authorized=True, approval_reference='A explicit6.FZ frozen send instruction',
            task='6.FZ', plan_sha256='<exact b-plan SHA256>',
            method=dict(path='<A method/contract absolute file>', sha256='<exact hash>'),
            references={stock: dict(path='<A frozen file containing companies[]>', sha256='<exact hash>') for stock in STOCKS},
            runtime_stop_file=str(HERE / 'a-stop.json')),
        references='A freeze references[stock] binds an A file with task6.FZ/status source_frozen_before_new_model_input/companies[] and exact document_version. Reference content never enters provider input.',
        fees='unknown where no price; priced part <= CNY10/company; no total currency claim',
        completion='first complete automatic output before A manual restrictions; first-read diagnostics retained; A independent semantic assessment required')
    save(PLAN, plan)
    print(json.dumps(dict(state=plan['state'], model_sends=0, sources=len(sources),
        plan_sha256=digest(PLAN), main_files=plan['protection']['main_writer_files'])))


def guard(freeze):
    assert freeze.get('authorized') is True and freeze.get('task') == '6.FZ'
    assert freeze.get('approval_reference', '').strip()
    assert freeze.get('runtime_stop_file') == str(HERE / 'a-stop.json')
    assert digest(PLAN) == freeze['plan_sha256'], 'plan changed after A freeze'
    plan = read(PLAN)
    assert plan['ordered_stocks'] == list(STOCKS) and plan['limits'] == LIMITS
    assert all(digest(p) == h for p, h in plan['runtime']['files_sha256'].items()), 'code/config drift'
    assert digest(freeze['method']['path']) == freeze['method']['sha256'], 'A method drift'
    for row in plan['sources']:
        assert digest(row['plan_path']) == row['plan_sha256']
        assert digest(row['pdf']) == row['document_version']
        assert digest(row['cache_path']) == row['cache_sha256']


def reference_for(freeze, row):
    binding = freeze['references'][row['instrument_id']]
    path = Path(binding['path']).resolve()
    assert path.is_relative_to(HERE) and path.name.startswith('a-')
    assert digest(path) == binding['sha256'], 'A source reference drift'
    value = read(path)
    assert value['task'] == '6.FZ' and value['status'] == 'source_frozen_before_new_model_input'
    companies = [r for r in value['companies'] if r['instrument_id'] == row['instrument_id']]
    assert len(companies) == 1 and companies[0]['document_version'] == row['document_version']
    return dict(path=str(path), sha256=binding['sha256'], instrument_id=row['instrument_id'])


def run(freeze_path):
    module = adapter(); module.environment()
    freeze = read(freeze_path); guard(freeze); protected()
    plan = read(PLAN); temp_root = Path(plan['roots']['temporary_db'])
    assert temp_root.is_dir() and temp_root.parent == ROOT / 'data/QuoteBak'
    assert not (CHECKPOINT / 'group-started.json').exists(), 'one observation already consumed'
    with Path(plan['single_run_lock']).open('a+') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert not (CHECKPOINT / 'group-started.json').exists()
        references = {r['instrument_id']: module.ready_reference(freeze, r) for r in plan['sources']}
        assert all(references.values()), 'A exact source references are not ready'
        research, config, access = module.configuration()
        assert runtime_binding(config)['profiles_sha256'] == plan['runtime']['profiles_sha256']
        module.preflight()  # Same main-thread approved network process; no model request.
        guard(freeze)
        CHECKPOINT.mkdir(parents=True, exist_ok=True)
        with (CHECKPOINT / 'group-started.json').open('x', encoding='utf-8') as stream:
            json.dump(dict(task='6.FZ', plan_sha256=digest(PLAN), freeze_sha256=digest(freeze_path),
                started_epoch=time.time(), allowance='independent6.FZ-only'), stream)
        started = time.monotonic(); state = module.GroupState(freeze, started + LIMITS['group_seconds'])
        results = []
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix='6fz-original-owner') as pool:
            futures = {pool.submit(module.run_company, row, references[row['instrument_id']],
                state, config, research, access, temp_root): row['instrument_id'] for row in plan['sources']}
            for future in as_completed(futures):
                results.append(future.result())
                save(HERE / 'b-run-progress.json', dict(results=results,
                    elapsed_seconds=time.monotonic() - started, stop_reason=state.check()))
        save(HERE / 'b-execution-result.json', dict(task='6.FZ', state='finished_pending_A_assessment',
            results=results, elapsed_seconds=time.monotonic() - started,
            stop_reason=state.check(), protection=protected(),
            old_scores='unchanged', automatic_quality='A source assessment required'))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('prepare', 'run'))
    parser.add_argument('--temp-root', type=Path)
    parser.add_argument('--freeze', type=Path)
    args = parser.parse_args()
    if args.mode == 'prepare':
        if not args.temp_root: parser.error('prepare requires owned --temp-root')
        prepare(args.temp_root.resolve())
    else:
        if not args.freeze: parser.error('run requires A --freeze')
        run(args.freeze.resolve())
