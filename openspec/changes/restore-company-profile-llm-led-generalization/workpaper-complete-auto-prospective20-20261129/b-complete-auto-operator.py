"""6.GA parameter adapter; semantic phases remain unchanged FY/FN TaskService.

prepare is offline. A alone invokes run in the approved network environment.
One fixed cohort, no resume, no semantic reuse, no main research-root writes.
"""
from __future__ import annotations

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import asdict
import fcntl
from functools import lru_cache
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import time

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
FY = HERE.parent / 'workpaper-prospective20-closeout-20261128'
FZ = HERE.parent / 'workpaper-automatic-delivery-check-20261129'
MANIFEST = HERE / 'a-sample-manifest.json'
PLAN = HERE / 'b-plan.json'
BASELINE = HERE / 'b-protection-baseline.json'
A_BASELINE = ROOT / 'data/QuoteBak/company-profile-6ga-a-d6eNEx5g/baseline.json'
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
OUTPUT, CHECKPOINT = HERE / 'raw20', HERE / 'execution'
LIMITS = dict(company_seconds=6000, company_tokens=1000000, company_physical=10,
    company_recoveries=3, per_logical_recovery=1, company_priced_cny='10',
    group_seconds=30600, group_tokens=20000000, group_physical=200,
    group_priced_cny='200', concurrency=4)


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@lru_cache(maxsize=1)
def previous():
    return load('six_ga_existing_fz', FZ / 'b-automatic-delivery-operator.py')


@lru_cache(maxsize=1)
def adapter():
    module = load('six_ga_existing_fy', FY / 'prospective20_operator.py')
    module.HERE, module.PLAN = HERE, PLAN
    module.MANIFEST, module.OUTPUT, module.CHECKPOINT = MANIFEST, OUTPUT, CHECKPOINT
    module.identity, module.guard, module.protected = previous().identity, guard, protected
    module.runtime_binding = runtime_binding
    return module


def save(path, value):
    from research.company_profile.task_entry import _save_result
    path = Path(path).resolve()
    assert path.is_relative_to(HERE)
    relative = path.relative_to(HERE)
    assert relative.parts[0].startswith('b-') or relative.parts[0] in {'plans', 'execution', 'raw20'}
    path.parent.mkdir(parents=True, exist_ok=True)
    _save_result(path, value)


def protection_manifest():
    authority = read(A_BASELINE)
    assert len(authority['protected_research']) == 459 and len(authority['dirty']) == 20
    files = {str(ROOT / p): h for p, h in authority['protected_research'].items()}
    seals = {}
    for directory, count in ((FY, 393), (FZ, 79)):
        path = directory / 'a-original-run-seal.json'
        seal = read(path)
        assert len(seal['manifest']) == count
        files.update({str(ROOT / p): h for p, h in seal['manifest'].items()})
        seals[str(path)] = digest(path)
    return dict(files_sha256=files, main_files=459, FY_files=393, FZ_files=79,
        seals_sha256=seals, main_paths=sorted(str(ROOT / p) for p in authority['protected_research']),
        A_baseline_path=str(A_BASELINE), A_baseline_sha256=digest(A_BASELINE),
        baseline_head=authority['head'], existing_dirty_files=20, git_commands=0)


def protected():
    baseline = read(BASELINE)
    assert digest(A_BASELINE) == baseline['A_baseline_sha256']
    assert all(digest(p) == h for p, h in baseline['files_sha256'].items()), 'protected originals changed'
    assert all(digest(p) == h for p, h in baseline['seals_sha256'].items())
    assert sorted(str(p) for p in MAIN.rglob('*') if p.is_file()) == baseline['main_paths']
    return dict(main_files=459, main_original59_same=True, FY393_same=True, FZ79_same=True,
        main_writes=0, git_commands=0, existing_dirty_files=20)


def check_reuse():
    reuse = previous().check_reuse()
    readiness = read(FZ / 'b-readiness.json')
    assert digest(FZ / readiness['operator']) == readiness['operator_sha256']
    assert digest(FZ / 'b-offline-check.py') == readiness['test_sha256']
    final = read(FZ / 'a-final-close.json')
    assert all(digest(ROOT / p) == h for p, h in final['source_code_sha256'].items())
    original_runtime = read(FZ / 'b-plan.json')['runtime']['files_sha256']
    current_chain = {p: h for p, h in original_runtime.items()
        if any(Path(p).is_relative_to(ROOT / directory) for directory in ('research', 'utils', 'config'))
        or p == str(ROOT / '.env')}
    current_chain.update({str(ROOT / p): h for p, h in final['source_code_sha256'].items()})
    assert all(digest(p) == h for p, h in current_chain.items()), 'FZ tested application/config chain drift'
    old_root = Path(final['cleanup']['B']['root'])
    assert not old_root.exists(), 'ended FZ private root remains'
    return dict(FY_102_plus_7=reuse, FZ_5_receipt_sha256=digest(FZ / 'b-readiness.json'),
        FZ_9_receipt_sha256=digest(FZ / 'a-final-close.json'),
        FZ_9_source_sha256=final['source_code_sha256'], FZ_root_absent=str(old_root),
        FZ_tested_chain_files=len(current_chain), FZ_tested_chain_sha256=adapter().jd(current_chain),
        repeated_old_tests=0, predevelopment_deleted_bytes=0)


def runtime_binding(config):
    paths = {p for directory in ('research', 'utils', 'config')
        for p in (ROOT / directory).rglob('*') if p.is_file()
        and (p.suffix == '.py' or directory == 'config') and '__pycache__' not in p.parts}
    paths.update((ROOT / '.env', Path(__file__), HERE / 'b-offline-check.py',
        FY / 'prospective20_operator.py', FZ / 'b-automatic-delivery-operator.py',
        adapter().ORIGINAL, MANIFEST, BASELINE))
    hashes = {str(p): digest(p) for p in sorted(paths) if p.is_file()}
    profiles = {k: asdict(v) for k, v in config.profiles.items()}
    return dict(files_sha256=hashes, bundle_sha256=adapter().jd(hashes),
        profiles_sha256=adapter().jd(profiles), identity=adapter().identity(),
        identity_sha256=adapter().jd(adapter().identity()),
        actual_models=[dict(profile=k, model=v.model, logical_seconds=v.timeout_seconds,
            physical_seconds=v.attempt_timeout_seconds, reasoning_effort=v.reasoning_effort,
            max_retries=v.max_retries, max_schema_repair_attempts=v.max_schema_repair_attempts)
            for k, v in config.profiles.items()],
        credential_present={hashlib.sha256(k.encode()).hexdigest(): bool(os.environ.get(v.api_key_env))
            for k, v in config.profiles.items()})


def prepare(temp_root):
    module = adapter(); module.environment()
    assert not (CHECKPOINT / 'group-started.json').exists()
    assert not (HERE / 'a-execution-freeze.json').exists(), 'prepare cannot rewrite an A-frozen plan'
    assert temp_root.parent == ROOT / 'data/QuoteBak' and temp_root.name.startswith('company-profile-6ga-b-')
    assert temp_root.is_dir() and os.access(temp_root, os.W_OK)
    # Only A's final twenty are read. No market-wide PDF/cache walk or candidate selection.
    required = ('instrument_id', 'group', 'group_position', 'document_version', 'pdf_sha256',
        'pdf', 'page_count', 'asset_id', 'fiscal_year', 'report_period', 'source',
        'source_announcement_id', 'published_at', 'content_hash')
    values = [{key: row[key] for key in required} for row in module.rows()]
    reuse = check_reuse()
    if not BASELINE.exists():
        save(BASELINE, protection_manifest())
    proof = protected()
    research, config, access = module.configuration()
    from research.business_profile_pdf_artifacts import (
        BusinessProfilePdfArtifactExtractor, BusinessProfilePdfArtifactStore,
        ensure_archived_pdf_page_artifact,
    )
    extractor, store = BusinessProfilePdfArtifactExtractor(), BusinessProfilePdfArtifactStore()
    parameters = extractor._parameter_hash(set(), ocr_mode='none', recovery_policy='native_first')
    sources = []
    for row in values:
        asset = access.get_effective_asset(row['instrument_id'], fiscal_year=2025, knowledge_cutoff=module.CUTOFF)
        keys = ('instrument_id', 'fiscal_year', 'report_period', 'source', 'source_announcement_id', 'published_at', 'content_hash')
        assert asset and all(asset.get(k) == row[k] for k in keys), 'official metadata drift: ' + row['instrument_id']
        assert digest(row['pdf']) == row['document_version']
        cache = store.artifact_path(row['pdf'], source_content_hash=row['document_version'],
            extractor_version=extractor.extractor_version, parameter_hash=parameters)
        # A explicitly permits the existing shared native parser to create missing caches.
        cache_state, parse_timings = 'existing_verified', {}
        if not cache.is_file():
            parsed = ensure_archived_pdf_page_artifact({**asset, 'archive_path': row['pdf']},
                extractor=extractor, store=store)
            assert Path(parsed['artifact_path']) == cache
            cache_state, parse_timings = parsed['cache_status'], parsed['timings']
        artifact = store.read_artifact(cache, source_file_id=None, source_pdf_path=row['pdf'],
            expected_content_hash=row['document_version'], expected_extractor_version=extractor.extractor_version,
            expected_parameter_hash=parameters)
        assert artifact.status != 'parse_failed' and artifact.page_count == row['page_count']
        typed = module.typed_plan(row).model_dump(mode='json')
        typed['run_id'] = '6ga-' + row['instrument_id'].replace('.', '-')
        path = HERE / 'plans' / (row['instrument_id'] + '.json'); save(path, typed)
        sources.append(dict(**row, resolved_asset_id=asset['asset_id'], cache_path=str(cache),
            cache_sha256=digest(cache), cache_page_count=artifact.page_count,
            cache_preparation=cache_state, cache_preparation_timings=parse_timings,
            plan_path=str(path), plan_sha256=digest(path)))
    binding = runtime_binding(config)
    assert all(binding['credential_present'].values())
    save(PLAN, dict(task='6.GA', state='planned_waiting_A_freeze', model_sends=0,
        sources=sources, ordered_stocks=[r['instrument_id'] for r in sources],
        knowledge_cutoff=module.CUTOFF, execution_date='2026-11-29', runtime=binding,
        protection=proof, reuse=reuse, limits=LIMITS,
        roots=dict(output=str(OUTPUT), checkpoint=str(CHECKPOINT), temporary_db=str(temp_root)),
        single_run_lock=str(temp_root / 'b-run.lock'),
        first_quality_object='first_complete_automatic_output_before_A_intervention',
        first_read='pending diagnostic, no separate99percent prerequisite',
        extra_remedy_sends=0, fixed_denominator=20, semantic_reuse=False,
        group_caps='20 once-only company markers times1M/10/CNY10 <=20M/200/CNY200; unknown prices remain unknown',
        original_helpers=dict(FY=str(FY / 'prospective20_operator.py'), FN=str(module.ORIGINAL),
            FZ_identity=str(FZ / 'b-automatic-delivery-operator.py'),
            legacy_strings='FN request/reason and FY company allowance strings inherited; new6.GA marker/roots/identity only'),
        A_freeze_format=dict(task='6.GA', authorized=True, approval_reference='A frozen send instruction',
            plan_sha256='<exact b-plan SHA256>', method=dict(path='<A contract>', sha256='<exact hash>'),
            runtime_stop_file=str(HERE / 'a-stop.json')),
        reference_contract='a-reference-<stock>.json status source_frozen_before_new_model_input; FY exact report/pdf metadata schema; first ready hash frozen by exclusive dispatch marker, checked at every send; never provider input',
        wait_contract='Skip unready references without consuming a company attempt/deadline; pure idle source-wait excluded from group business time',
        fees='Unknown price stays unknown; known-price part capped10/company200/group; no total RMB commitment'))
    print(json.dumps(dict(task='6.GA', state='prepared', companies=len(sources), model_sends=0,
        plan_sha256=digest(PLAN), protection=proof)))


def guard(freeze):
    assert freeze.get('task') == '6.GA' and freeze.get('authorized') is True
    assert freeze.get('approval_reference', '').strip()
    assert freeze.get('runtime_stop_file') == str(HERE / 'a-stop.json')
    assert digest(PLAN) == freeze['plan_sha256'], 'plan changed after A freeze'
    plan = read(PLAN)
    assert plan['limits'] == LIMITS and plan['fixed_denominator'] == 20
    assert all(digest(p) == h for p, h in plan['runtime']['files_sha256'].items()), 'code/config drift'
    assert digest(freeze['method']['path']) == freeze['method']['sha256'], 'A contract drift'
    for row in plan['sources']:
        assert digest(row['plan_path']) == row['plan_sha256']
        assert digest(row['pdf']) == row['document_version']
        assert digest(row['cache_path']) == row['cache_sha256']


def available_reference(todo):
    """Return the first ready source contract, without creating a company budget."""
    for index, row in enumerate(todo):
        reference = adapter().ready_reference(row)
        if reference is not None:
            return index, row, reference
    return None


def group_state(freeze, deadline):
    state = adapter().GroupState(freeze, deadline)
    # A pending first draft with a failed whole source-review chain is not a completed automatic chain.
    state.complete = lambda result: state.base.complete({**result, 'execution_root_key':
        result.get('execution_root_key') if result.get('state') != 'completed' else None})
    return state


def run(freeze_path):
    module = adapter(); module.environment()
    freeze = read(freeze_path); guard(freeze); protected()
    plan = read(PLAN); temp_root = Path(plan['roots']['temporary_db'])
    assert temp_root.is_dir() and temp_root.parent == ROOT / 'data/QuoteBak'
    marker = CHECKPOINT / 'group-started.json'
    assert not marker.exists(), 'fixed first cohort already consumed; no resume/replay'
    with Path(plan['single_run_lock']).open('a+') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert not marker.exists()
        research, config, access = module.configuration()
        assert runtime_binding(config)['profiles_sha256'] == plan['runtime']['profiles_sha256']
        assert all(runtime_binding(config)['credential_present'].values())
        module.preflight()  # A main process only: DNS/TLS under the same approved network as sends.
        guard(freeze)
        CHECKPOINT.mkdir(parents=True, exist_ok=True)
        with marker.open('x', encoding='utf-8') as stream:
            json.dump(dict(task='6.GA', plan_sha256=digest(PLAN), freeze_sha256=digest(freeze_path),
                started_epoch=time.time(), allowance='one_new_fixed20_complete_automatic_cohort'), stream)
        started = time.monotonic(); state = group_state(freeze, started + LIMITS['group_seconds'])
        todo, pending, results, idle_wait = list(plan['sources']), {}, [], 0.0
        with ThreadPoolExecutor(max_workers=4, thread_name_prefix='6ga-original-owner') as pool:
            while todo or pending:
                while todo and len(pending) < 4 and not state.check():
                    try:
                        available = available_reference(todo)
                    except (AssertionError, ValueError, OSError):
                        state.cancel_all('invalid_frozen_company_reference'); break
                    if available is None: break
                    index, row, reference = available; todo.pop(index)
                    pending[pool.submit(module.run_company, row, reference, state,
                        config, research, access, temp_root)] = row['instrument_id']
                if pending:
                    done, _ = wait(pending, timeout=1, return_when=FIRST_COMPLETED)
                    for future in done:
                        stock = pending.pop(future)
                        try: results.append(future.result())
                        except Exception as exc:
                            results.append(dict(instrument_id=stock, state='failed', error_type=type(exc).__name__))
                elif todo and not state.check():
                    before = time.monotonic(); time.sleep(1)
                    elapsed = time.monotonic() - before
                    idle_wait += elapsed; state.deadline += elapsed; state.base.deadline += elapsed
                save(CHECKPOINT / 'group-progress.json', dict(task='6.GA', results=results,
                    unstarted=[r['instrument_id'] for r in todo], in_flight=list(pending.values()),
                    stop_reason=state.check(), wall_seconds=time.monotonic()-started,
                    source_idle_wait_seconds=idle_wait, business_seconds=time.monotonic()-started-idle_wait))
                if state.check() and not pending: break
        save(CHECKPOINT / 'group-result.json', dict(task='6.GA', state='finished_pending_A_assessment',
            results=results, unstarted=[r['instrument_id'] for r in todo], fixed_denominator=20,
            stop_reason=state.check(), wall_seconds=time.monotonic()-started,
            source_idle_wait_seconds=idle_wait, business_seconds=time.monotonic()-started-idle_wait,
            automatic_quality='A independent source assessment required', protection=protected()))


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
