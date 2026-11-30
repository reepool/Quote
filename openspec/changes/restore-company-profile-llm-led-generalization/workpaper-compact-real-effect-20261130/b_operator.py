"""6.GH four seen-company calibration; prepare/check are strictly offline.

Reuses GA's dispatcher, FY's shared client/budget and FN's two TaskService
calls. No semantic loop or production owner is implemented here. Only A may
invoke run after freezing references and checking the approved network.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from functools import lru_cache
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
CHANGE = HERE.parent
GF = CHANGE / 'workpaper-independent-core-prospective20-plan-20261130'
GG = CHANGE / 'workpaper-constraint-simplification-20261130'
GA = CHANGE / 'workpaper-complete-auto-prospective20-20261129'
CARD = CHANGE / 'company-profile-compact-real-effect-card.md'
MANIFEST = HERE / 'b-source-manifest.json'
PLAN = HERE / 'b-plan.json'
BASELINE = HERE / 'b-protection-baseline.json'
SOURCE_FREEZE = HERE / 'a-source-freeze.json'
OUTPUT, CHECKPOINT = HERE / 'raw4', HERE / 'execution'
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
STOCKS = ('601688.SH', '000750.SZ', '000058.SZ', '600820.SH')
CUTOFF = '2026-11-25'
LIMITS = dict(company_seconds=6000, company_tokens=1000000, company_physical=10,
    company_recoveries=3, per_logical_recovery=1, company_priced_cny='10',
    group_seconds=7200, group_tokens=4000000, group_physical=40,
    group_priced_cny='40', concurrency=4)


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def jd(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def save(path, value):
    from research.company_profile.task_entry import _save_result
    path = Path(path).resolve()
    assert path.is_relative_to(HERE), 'B writes stay in the 6.GH evidence directory'
    path.parent.mkdir(parents=True, exist_ok=True)
    _save_result(path, value)


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@contextmanager
def offline():
    """Fail closed on DNS/connections/model construction, including preparation."""
    from utils.llm import LlmClient
    def denied(*args, **kwargs):
        raise AssertionError('6.GH B preparation forbids network and model construction')
    with patch.object(socket, 'getaddrinfo', denied), patch.object(socket.socket, 'connect', denied), \
            patch.object(socket.socket, 'connect_ex', denied), patch.object(LlmClient, '__init__', denied):
        yield


def identity():
    from research.company_profile.workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, GROUPED_DECIMAL_METRIC_FORMAT_POLICY
    value = workpaper_processing_identity(real=True, review=True,
        review_profile='semantic_extraction__scorpio_grok', subject_scope_limits=True,
        business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY)
    value.update(logical_request_timeout_seconds=2450, review_max_output_tokens=16384,
        repair_profile='semantic_extraction__deepseek', **{METRIC_FORMAT_FLAG: GROUPED_DECIMAL_METRIC_FORMAT_POLICY})
    assert value['prompt_version'].endswith('.v23')
    assert value['workpaper_review_policy'] == 'company_profile_workpaper_review.v17.context-evidence'
    assert value['workpaper_business_role_review_policy'] == BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    return value


def protection_manifest():
    research = {str(p.relative_to(ROOT)): sha(p) for p in sorted(MAIN.rglob('*')) if p.is_file()}
    assert len(research) == 544, 'current 99-company research baseline differs'
    seal = GF / 'a-original-run-seal.json'
    original = read(seal)['manifest']
    assert len(original) == 404
    assert all(sha(ROOT / p) == value for p, value in original.items())
    return dict(task='6.GH', head=subprocess.check_output(['git', 'rev-parse', 'HEAD'],
        cwd=ROOT, text=True).strip(), research=research,
        original_GF_seal=dict(path=str(seal), sha256=sha(seal), files=404),
        original_GF_manifest=original,
        git_baseline=subprocess.check_output(['git', 'status', '--short', '--branch'],
            cwd=ROOT, text=True), main_writes=0, old_GF_scores_changed=False)


def protected():
    baseline = read(BASELINE)
    assert len(baseline['research']) == 544
    assert {str(p.relative_to(ROOT)) for p in MAIN.rglob('*') if p.is_file()} == set(baseline['research'])
    assert all(sha(ROOT / p) == h for p, h in baseline['research'].items())
    seal = baseline['original_GF_seal']
    assert sha(seal['path']) == seal['sha256']
    assert all(sha(ROOT / p) == h for p, h in baseline['original_GF_manifest'].items())
    return dict(research_companies=99, old_research_files_unchanged=544,
        original_GF_files_unchanged=404, main_writes=0, old_GF_scores_changed=False)


def runtime_binding(config):
    # Reuse the existing runtime hasher; only adapt the identity and added paths.
    result = schedule().runtime_binding_base(config)
    files = result['files_sha256']
    for path in (Path(__file__), HERE / 'b-offline-check.py', CARD, MANIFEST, BASELINE,
                 GG / 'verification.json', GF / 'a-sample-manifest.json'):
        files[str(path)] = sha(path)
    result.update(bundle_sha256=jd(files), identity=identity(), identity_sha256=jd(identity()))
    return result


def guard(freeze):
    assert freeze.get('task') == '6.GH' and freeze.get('authorized') is True
    assert freeze.get('approval_reference', '').strip()
    assert freeze.get('runtime_stop_file') == str(HERE / 'a-stop.json')
    assert freeze['plan_sha256'] == sha(PLAN)
    assert Path(freeze['method']['path']).resolve().is_relative_to(HERE)
    assert sha(freeze['method']['path']) == freeze['method']['sha256']
    plan = read(PLAN)
    assert plan['task'] == '6.GH' and plan['fixed_denominator'] == 4 and plan['limits'] == LIMITS
    assert tuple(row['instrument_id'] for row in plan['sources']) == STOCKS
    assert all(sha(p) == value for p, value in plan['runtime']['files_sha256'].items())
    assert freeze.get('full_group_source_references_frozen') is True
    assert sha(SOURCE_FREEZE) == freeze['source_freeze_sha256']
    references = reference_bindings()
    for row in plan['sources']:
        assert sha(row['pdf']) == row['document_version']
        assert sha(row['cache_path']) == row['cache_sha256']
        assert sha(row['plan_path']) == row['plan_sha256']
        # B hashes only; A owns source judgments, which never enter model input.
        binding = references[row['instrument_id']]
        assert sha(binding['path']) == binding['sha256']


def reference_bindings():
    """Read only A's pointer/hash index; never parse the referenced source answers."""
    references = read(SOURCE_FREEZE)['references']
    assert set(references) == set(STOCKS)
    for stock, binding in references.items():
        path = Path(binding['path']).resolve()
        assert path == GF / ('a-reference-' + stock + '.json')
        assert sha(path) == binding['sha256']
    return references


def labels(value):
    """Adapt inherited dispatcher receipts, not execution/semantic results."""
    value = dict(value)
    if value.get('task') == '6.GA':
        value['task'] = '6.GH'
    if 'fixed_denominator' in value:
        value['fixed_denominator'] = 4
    if value.get('allowance') == 'one_new_fixed20_complete_automatic_cohort':
        value['allowance'] = 'one_seen4_compact_contract_business_calibration'
    return value


def phase_save(path, value):
    """Round-trip the original saved review plan before its next TaskService call."""
    save(path, value)
    if Path(path).name == 'review-plan.json':
        restored = read(path)
        assert restored == value
        value.clear()
        value.update(restored)
        save(Path(path).with_name('b-review-plan-disk-read.json'), dict(
            path=str(path), sha256=sha(path), reloaded_before_review_batch=True,
            same_saved_plan=True, model_input_added=False))


@lru_cache(maxsize=1)
def schedule():
    ga = load('six_gh_reused_ga', GA / 'b-complete-auto-operator.py')
    ga.HERE, ga.PLAN, ga.MANIFEST, ga.BASELINE = HERE, PLAN, MANIFEST, BASELINE
    ga.OUTPUT, ga.CHECKPOINT, ga.LIMITS = OUTPUT, CHECKPOINT, LIMITS
    ga.runtime_binding_base = ga.runtime_binding
    ga.runtime_binding, ga.protected, ga.guard = runtime_binding, protected, guard
    ga.save = lambda path, value: save(path, labels(value))
    # GA writes its exclusive started marker directly through json.dump.
    ga.json = SimpleNamespace(loads=json.loads, dumps=json.dumps,
        dump=lambda value, *args, **kwargs: json.dump(labels(value), *args, **kwargs))
    module = ga.adapter()
    module.HERE, module.PLAN, module.MANIFEST = HERE, PLAN, MANIFEST
    module.OUTPUT, module.CHECKPOINT, module.CUTOFF = OUTPUT, CHECKPOINT, CUTOFF
    module.identity, module.guard, module.protected = identity, guard, protected
    module.runtime_binding = runtime_binding
    module.original().save = phase_save
    def ready_reference(row):
        binding = reference_bindings()[row['instrument_id']]
        return dict(path=binding['path'], sha256=binding['sha256'], instrument_id=row['instrument_id'])
    module.ready_reference = ready_reference
    return ga


def prepare():
    module = schedule().adapter()
    module.environment()
    assert not PLAN.exists() and not BASELINE.exists()
    assert not (CHECKPOINT / 'group-started.json').exists()
    assert not (HERE / 'a-execution-freeze.json').exists()
    tested = read(GG / 'verification.json')
    assert all(sha(ROOT / p) == h for p, h in tested['source_hashes'].items())
    save(BASELINE, protection_manifest())
    # Only source metadata is read from GF, never its old navigation/answers.
    source_rows = read(GF / 'a-sample-manifest.json')['companies']
    allowed = ('instrument_id', 'name', 'exchange', 'group', 'asset_id', 'fiscal_year',
        'report_period', 'source', 'source_announcement_id', 'published_at', 'content_hash',
        'document_version', 'pdf', 'pdf_sha256', 'title', 'variant')
    selected = {r['instrument_id']: {k: r[k] for k in allowed} for r in source_rows
        if r['instrument_id'] in STOCKS}
    assert set(selected) == set(STOCKS)
    _, config, access = module.configuration()
    from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactExtractor, BusinessProfilePdfArtifactStore
    extractor, store = BusinessProfilePdfArtifactExtractor(), BusinessProfilePdfArtifactStore()
    parameters = extractor._parameter_hash(set(), ocr_mode='none', recovery_policy='native_first')
    sources = []
    for stock in STOCKS:
        row = selected[stock]
        assert sha(row['pdf']) == row['document_version'] == row['pdf_sha256']
        asset = access.get_effective_asset(stock, fiscal_year=2025, knowledge_cutoff=CUTOFF)
        keys = ('instrument_id', 'fiscal_year', 'report_period', 'source',
            'source_announcement_id', 'published_at', 'content_hash')
        assert asset and all(asset.get(k) == row[k] for k in keys), 'official metadata drift: ' + stock
        cache = store.artifact_path(row['pdf'], source_content_hash=row['document_version'],
            extractor_version=extractor.extractor_version, parameter_hash=parameters)
        assert cache.is_file(), 'existing PDF cache required; no cache writes during B preparation'
        artifact = store.read_artifact(cache, source_file_id=None, source_pdf_path=row['pdf'],
            expected_content_hash=row['document_version'], expected_extractor_version=extractor.extractor_version,
            expected_parameter_hash=parameters)
        assert artifact.status != 'parse_failed'
        row.update(group_position=1, page_count=artifact.page_count, resolved_asset_id=asset['asset_id'],
            cache_path=str(cache), cache_sha256=sha(cache), cache_preparation='existing_verified')
        typed = module.typed_plan(row).model_dump(mode='json')
        typed['run_id'] = '6gh-' + stock.replace('.', '-')
        path = HERE / 'plans' / (stock + '.json')
        save(path, typed)
        sources.append({**row, 'plan_path': str(path), 'plan_sha256': sha(path)})
    save(MANIFEST, dict(task='6.GH', companies=sources, seen_calibration=True,
        knowledge_cutoff=CUTOFF, source='GF official metadata only; no semantic fields copied'))
    binding = runtime_binding(config)
    assert all(binding['credential_present'].values())
    save(PLAN, dict(task='6.GH', state='offline_prepared_waiting_A_frozen_send',
        authorized=False, supplier_sends=0, fixed_denominator=4, limits=LIMITS,
        knowledge_cutoff=CUTOFF, sources=sources, runtime=binding, protection=protected(),
        roots=dict(output=str(OUTPUT), checkpoint=str(CHECKPOINT),
            temporary_db='caller_supplied_fresh_QuoteBak_company-profile-6gh-b-root'),
        single_run_lock='caller_supplied_private_root/run.lock',
        semantic_reuse=False, independent_references_are_model_input=False,
        source_reference_status='one a-source-freeze.json references index; four old GF paths/hashes required before any group send',
        reused_checks=dict(receipt=str(GG / 'verification.json'), sha256=sha(GG / 'verification.json'),
            B_checks=136, A_challenges=2, source_hashes_exact=True, repeated_tests=0),
        legacy_cutoff='2026-11-25 retained by original frontier and both TaskService phases; not Nov30 freshness',
        legacy_helper_labels='FY per-company allowance/FN request-reason prefixes retained only as provenance; '
            'new 6.GH roots/plan/markers govern four seen companies, not GF/GA/S2 formal acceptance',
        first_quality_object='first_complete_automatic_output_before_A_intervention',
        extra_remedy_sends=0, production_authorized=False,
        fees='unknown without reliable prices; known-price part10/company40/group, no total RMB claim'))
    print(json.dumps(dict(task='6.GH', state='offline_prepared', companies=4, supplier_sends=0,
        plan_sha256=sha(PLAN), runtime_sha256=binding['bundle_sha256']), ensure_ascii=False))


def run(freeze_path, private):
    """A invocation only; no new scheduler or business loop."""
    guard(read(freeze_path))  # Before client construction, DNS or attempt markers.
    assert private.parent == ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gh-b-')
    assert private.is_dir() and os.access(private, os.W_OK) and not any(private.iterdir())
    ga = schedule()
    def runtime_read(path):
        value = read(path)
        if Path(path).resolve() == PLAN.resolve():
            value['roots']['temporary_db'] = str(private)
            value['single_run_lock'] = str(private / 'run.lock')
        return value
    ga.read = runtime_read
    # Existing preflight runs under exactly A's network permission context.
    ga.run(freeze_path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'run'))
    parser.add_argument('--freeze', type=Path)
    parser.add_argument('--private-root', type=Path)
    args = parser.parse_args()
    if args.action == 'prepare':
        with offline():
            prepare()
    else:
        if not args.freeze or not args.private_root:
            parser.error('run requires A --freeze and fresh --private-root')
        run(args.freeze.resolve(), args.private_root.resolve())


if __name__ == '__main__':
    main()
