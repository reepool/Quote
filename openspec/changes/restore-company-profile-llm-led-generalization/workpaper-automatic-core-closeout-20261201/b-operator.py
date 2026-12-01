"""6.GJ parameter adapter over GH/GA/FY's original two-stage TaskService.

prepare/check are offline. Only A may invoke run in the approved network.
No enrichment inputs, semantic loop, main-root publication or new scheduler.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
CHANGE = HERE.parent
GH = CHANGE / 'workpaper-compact-real-effect-20261130'
GI = CHANGE / 'workpaper-gap-directed-enrich-20261201'
GF = CHANGE / 'workpaper-independent-core-prospective20-plan-20261130'
CARD = CHANGE / 'company-profile-automatic-core-closeout-card.md'
PLAN, MANIFEST = HERE / 'b-plan.json', HERE / 'b-source-manifest.json'
BASELINE, SOURCE_FREEZE = HERE / 'b-protection-baseline.json', HERE / 'a-source-freeze.json'
OUTPUT, CHECKPOINT = HERE / 'raw6', HERE / 'execution'
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
STOCKS = ('601688.SH', '000750.SZ', '000058.SZ', '600820.SH', '600977.SH', '000069.SZ')
CUTOFF = '2026-11-25'
LIMITS = dict(company_seconds=6000, company_tokens=1000000, company_physical=10,
    company_recoveries=3, per_logical_recovery=1, company_priced_cny='10',
    group_seconds=12600, group_tokens=6000000, group_physical=60,
    group_priced_cny='60', concurrency=4)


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
    assert path.is_relative_to(HERE)
    assert path.relative_to(HERE).parts[0].startswith('b-') or path.relative_to(HERE).parts[0] in {'plans', 'execution', 'raw6'}
    path.parent.mkdir(parents=True, exist_ok=True)
    _save_result(path, value)


def identity():
    from research.company_profile.workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY, WORKPAPER_STAGE_PROMPT_VERSION, WORKPAPER_STAGE_REVIEW_POLICY
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, GROUPED_DECIMAL_METRIC_FORMAT_POLICY
    value = workpaper_processing_identity(real=True, review=True,
        review_profile='semantic_extraction__scorpio_grok', subject_scope_limits=True,
        business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY)
    value.update(logical_request_timeout_seconds=2450, review_max_output_tokens=16384,
        repair_profile='semantic_extraction__deepseek', **{METRIC_FORMAT_FLAG: GROUPED_DECIMAL_METRIC_FORMAT_POLICY})
    assert value['prompt_version'] == WORKPAPER_STAGE_PROMPT_VERSION
    assert value['workpaper_review_policy'] == WORKPAPER_STAGE_REVIEW_POLICY
    assert not {'workpaper_enrichment', 'targeted_reading', 'previous_profile'} & value.keys()
    return value


def protection_manifest():
    research = {str(p.relative_to(ROOT)): sha(p) for p in sorted(MAIN.rglob('*')) if p.is_file()}
    assert len(research) == 555
    originals, seals = {}, {}
    for directory, name, count in ((GF, 'a-original-run-seal.json', 404),
            (GH, 'b-original-run-seal.json', 98), (GI, 'b-original-run-seal.json', 44)):
        seal = directory / name
        manifest = read(seal)['manifest']
        assert len(manifest) == count
        originals.update(manifest)
        seals[str(seal)] = sha(seal)
    assert all(sha(ROOT / p) == h for p, h in originals.items())
    excluded = ('research/company_profile/core_evidence_selection.py',
        'research/company_profile/core_skeleton.py',
        'tests/unit/test_research/test_company_profile_core_skeleton.py',
        'tests/unit/test_research/test_company_profile_owned_page_facts.py')
    return dict(task='6.GJ', head=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
        research=research, originals=originals, seals=seals,
        excluded_dirty_sha256={p: sha(ROOT / p) for p in excluded},
        git_baseline=subprocess.check_output(['git', 'status', '--short', '--branch'], cwd=ROOT, text=True))


def protected():
    base = read(BASELINE)
    assert len(base['research']) == 555
    assert {str(p.relative_to(ROOT)) for p in MAIN.rglob('*') if p.is_file()} == set(base['research'])
    assert all(sha(ROOT / p) == h for key in ('research', 'originals', 'excluded_dirty_sha256') for p, h in base[key].items())
    assert all(sha(p) == h for p, h in base['seals'].items())
    return dict(research_companies=99, old_research_files_unchanged=555,
        original_GF_GH_GI_files_unchanged=len(base['originals']), excluded_dirty_unchanged=True,
        main_writes=0, old_scores_changed=False)


def reference_bindings():
    # Only the pointer/hash index is parsed; referenced answers are never loaded.
    freeze = read(SOURCE_FREEZE)
    references = {row['instrument_id']: dict(path=row['reference_path'], sha256=row['reference_sha256'])
        for row in freeze['sources']} if 'sources' in freeze else freeze['references']
    assert set(references) == set(STOCKS)
    for binding in references.values():
        path = Path(binding['path']).resolve()
        assert path.is_relative_to(HERE) or path.is_relative_to(GF)
        assert sha(path) == binding['sha256']
    return references


def runtime_binding(config):
    result = gh.schedule().runtime_binding_base(config)
    files = result['files_sha256']
    for p in (Path(__file__), HERE / 'b-offline-check.py', HERE / 'b-saved-input-check.py', CARD, MANIFEST, BASELINE,
            GH / 'b_operator.py', ROOT / 'tests/unit/test_research/test_company_profile_6gj_automatic_core.py'):
        files[str(p)] = sha(p)
    result.update(bundle_sha256=jd(files), identity=identity(), identity_sha256=jd(identity()))
    return result


def guard(freeze):
    assert freeze.get('task') == '6.GJ' and freeze.get('authorized') is True
    assert freeze.get('approval_reference', '').strip()
    assert freeze.get('runtime_stop_file') == str(HERE / 'a-stop.json')
    assert freeze['plan_sha256'] == sha(PLAN) and freeze['card_sha256'] == sha(CARD)
    plan = read(PLAN)
    assert plan['task'] == '6.GJ' and plan['fixed_denominator'] == 6 and plan['limits'] == LIMITS
    assert tuple(r['instrument_id'] for r in plan['sources']) == STOCKS
    assert all(sha(p) == h for p, h in plan['runtime']['files_sha256'].items())
    assert freeze.get('full_group_source_references_frozen') is True
    assert freeze['source_freeze_sha256'] == sha(SOURCE_FREEZE)
    references = reference_bindings()
    for row in plan['sources']:
        for key, digest_key in (('pdf', 'document_version'), ('cache_path', 'cache_sha256'), ('plan_path', 'plan_sha256')):
            assert sha(row[key]) == row[digest_key]
        assert row['instrument_id'] in references


def labels(value):
    value = dict(value)
    if value.get('task') == '6.GA':
        value['task'] = '6.GJ'
    if 'fixed_denominator' in value:
        value['fixed_denominator'] = 6
    if value.get('allowance') == 'one_new_fixed20_complete_automatic_cohort':
        value['allowance'] = 'one_seen6_ordinary_automatic_core_diagnostic'
    return value


spec = importlib.util.spec_from_file_location('six_gj_reused_gh', GH / 'b_operator.py')
gh = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gh)
for key in ('HERE', 'CARD', 'PLAN', 'MANIFEST', 'BASELINE', 'SOURCE_FREEZE', 'OUTPUT', 'CHECKPOINT', 'STOCKS', 'CUTOFF', 'LIMITS',
            'identity', 'save', 'protected', 'guard', 'runtime_binding', 'reference_bindings', 'labels'):
    setattr(gh, key, globals()[key])


def prepare():
    module = gh.schedule().adapter()
    module.environment()
    assert not PLAN.exists() and not BASELINE.exists() and not (CHECKPOINT / 'group-started.json').exists()
    assert not (HERE / 'a-execution-freeze.json').exists()
    save(BASELINE, protection_manifest())
    allowed = ('instrument_id', 'name', 'exchange', 'group', 'asset_id', 'fiscal_year',
        'report_period', 'source', 'source_announcement_id', 'published_at', 'content_hash',
        'document_version', 'pdf', 'pdf_sha256', 'title', 'variant')
    metadata = {r['instrument_id']: {k: r[k] for k in allowed}
        for r in read(GF / 'a-sample-manifest.json')['companies'] if r['instrument_id'] in STOCKS}
    assert set(metadata) == set(STOCKS)
    _, config, access = module.configuration()
    from research.business_profile_pdf_artifacts import BusinessProfilePdfArtifactExtractor, BusinessProfilePdfArtifactStore
    extractor, store = BusinessProfilePdfArtifactExtractor(), BusinessProfilePdfArtifactStore()
    parameters = extractor._parameter_hash(set(), ocr_mode='none', recovery_policy='native_first')
    sources = []
    for stock in STOCKS:
        row = metadata[stock]
        assert sha(row['pdf']) == row['document_version'] == row['pdf_sha256']
        asset = access.get_effective_asset(stock, fiscal_year=2025, knowledge_cutoff=CUTOFF)
        keys = ('instrument_id', 'fiscal_year', 'report_period', 'source', 'source_announcement_id', 'published_at', 'content_hash')
        assert asset and all(asset.get(k) == row[k] for k in keys), 'official metadata drift: ' + stock
        cache = store.artifact_path(row['pdf'], source_content_hash=row['document_version'],
            extractor_version=extractor.extractor_version, parameter_hash=parameters)
        assert cache.is_file(), 'existing cache required; B does not reparse or write source cache'
        artifact = store.read_artifact(cache, source_file_id=None, source_pdf_path=row['pdf'],
            expected_content_hash=row['document_version'], expected_extractor_version=extractor.extractor_version,
            expected_parameter_hash=parameters)
        assert artifact.status != 'parse_failed'
        row.update(group_position=1, page_count=artifact.page_count, resolved_asset_id=asset['asset_id'],
            cache_path=str(cache), cache_sha256=sha(cache), cache_preparation='existing_verified')
        typed = module.typed_plan(row).model_dump(mode='json')
        typed['run_id'] = '6gj-' + stock.replace('.', '-')
        path = HERE / 'plans' / (stock + '.json')
        save(path, typed)
        sources.append({**row, 'plan_path': str(path), 'plan_sha256': sha(path)})
    save(MANIFEST, dict(task='6.GJ', companies=sources, seen_diagnostic=True, knowledge_cutoff=CUTOFF,
        source='GF official metadata whitelist only; no navigation, draft, gap reason or review reused'))
    binding = runtime_binding(config)
    assert all(binding['credential_present'].values())
    save(PLAN, dict(task='6.GJ', state='offline_prepared_waiting_A_freeze', authorized=False,
        supplier_sends=0, fixed_denominator=6, limits=LIMITS, knowledge_cutoff=CUTOFF,
        sources=sources, runtime=binding, protection=protected(), semantic_reuse=False,
        independent_references_are_model_input=False, enrichment_targets=False,
        roots=dict(output=str(OUTPUT), checkpoint=str(CHECKPOINT), temporary_db='caller_supplied_fresh_QuoteBak_root'),
        single_run_lock='caller_supplied_private_root/run.lock',
        first_quality_object='first_complete_automatic_output_before_A_intervention',
        fees='unknown without reliable prices; priced part10/company60/group, no total RMB guarantee',
        production_authorized=False))
    return dict(task='6.GJ', state='offline_prepared', companies=6, supplier_sends=0,
        plan_sha256=sha(PLAN), runtime_sha256=binding['bundle_sha256'])


def check():
    assert not (CHECKPOINT / 'group-started.json').exists()
    assert not (HERE / 'a-execution-freeze.json').exists(), 'check cannot refresh A-frozen code'
    plan = read(PLAN)
    assert tuple(row['instrument_id'] for row in plan['sources']) == STOCKS
    for row in plan['sources']:
        assert sha(row['pdf']) == row['document_version']
        assert sha(row['cache_path']) == row['cache_sha256']
        assert sha(row['plan_path']) == row['plan_sha256']
        typed = read(row['plan_path'])
        assert typed['action'] == 'first_read' and typed['instrument_ids'] == [row['instrument_id']]
        assert not {'workpaper_enrichment', 'targeted_reading'} & typed.keys()
    _, config, _ = gh.schedule().adapter().configuration()
    plan.update(runtime=runtime_binding(config), protection=protected(), state='offline_ready_waiting_A_freeze')
    assert all(plan['runtime']['credential_present'].values())
    references = reference_bindings()
    save(PLAN, plan)
    return dict(task='6.GJ', state=plan['state'], companies=6, source_references_hashed=len(references),
        supplier_sends=0, plan_sha256=sha(PLAN), runtime_sha256=plan['runtime']['bundle_sha256'],
        card_sha256=sha(CARD), source_freeze_sha256=sha(SOURCE_FREEZE), protection=plan['protection'])


def run(freeze, private):
    guard(read(freeze))
    assert private.parent == ROOT / 'data/QuoteBak' and private.name.startswith('company-profile-6gj-')
    assert private.is_dir() and os.access(private, os.W_OK) and not any(private.iterdir())
    scheduler = gh.schedule()
    def runtime_read(path):
        value = read(path)
        if Path(path).resolve() == PLAN.resolve():
            value['roots']['temporary_db'] = str(private)
            value['single_run_lock'] = str(private / 'run.lock')
        return value
    scheduler.read = runtime_read
    scheduler.run(freeze)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'check', 'run'))
    parser.add_argument('--freeze', type=Path)
    parser.add_argument('--private-root', type=Path)
    args = parser.parse_args()
    if args.action in ('prepare', 'check'):
        with gh.offline():
            result = prepare() if args.action == 'prepare' else check()
        print(json.dumps(result, ensure_ascii=False))
    else:
        if not args.freeze or not args.private_root:
            parser.error('run requires A --freeze and fresh --private-root')
        run(args.freeze.resolve(), args.private_root.resolve())
