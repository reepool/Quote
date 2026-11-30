"""6.GE proposed v3 fixed20 parameter adapter; prepare is offline only.

The reused GA scheduler and FY/FN TaskService phases keep their original
2026-11-25 knowledge cutoff, explicitly recorded in this new proposal. No model
or network is permitted without a separately approved exact group freeze.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import asdict
from functools import lru_cache
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys

ROOT = Path('/home/python/Quote')
sys.path.insert(0, str(ROOT))
HERE = Path(__file__).resolve().parent
CHANGE = HERE.parent
GA = CHANGE / 'workpaper-complete-auto-prospective20-20261129'
GD = CHANGE / 'workpaper-independent-core-20261129'
CARD = CHANGE / 'company-profile-v3-prospective-acceptance-card.md'
MANIFEST = HERE / 'a-sample-manifest.json'
PLAN = HERE / 'a-execution-proposal.json'
BASELINE = HERE / 'a-protection-baseline.json'
OUTPUT, CHECKPOINT = HERE / 'raw20', HERE / 'execution'
CUTOFF = '2026-11-25'
MAIN = ROOT / 'data/research/company_profile_research_v1_20261123'
LIMITS = {'company_seconds': 6000, 'company_tokens': 1000000, 'company_physical': 10,
    'company_recoveries': 3, 'per_logical_recovery': 1, 'company_priced_cny': '10',
    'group_seconds': 30600, 'group_tokens': 20000000, 'group_physical': 200,
    'group_priced_cny': '200', 'concurrency': 4}


def read(path):
    return json.loads(Path(path).read_text())


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def jd(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def save(path, value):
    from research.company_profile.task_entry import _save_result
    path = Path(path)
    assert path.resolve().is_relative_to(HERE)
    path.parent.mkdir(parents=True, exist_ok=True)
    _save_result(path, value)


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def identity():
    from research.company_profile.workpaper import BUSINESS_ROLE_INDEPENDENT_CORE_POLICY
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, GROUPED_DECIMAL_METRIC_FORMAT_POLICY
    value = workpaper_processing_identity(real=True, review=True,
        review_profile='semantic_extraction__scorpio_grok', subject_scope_limits=True,
        business_role_review_policy=BUSINESS_ROLE_INDEPENDENT_CORE_POLICY)
    value.update(logical_request_timeout_seconds=2450, review_max_output_tokens=16384,
        repair_profile='semantic_extraction__deepseek', **{METRIC_FORMAT_FLAG: GROUPED_DECIMAL_METRIC_FORMAT_POLICY})
    return value


def protected():
    frozen = read(BASELINE)
    assert len(frozen['research']) == 504
    assert all(sha(ROOT / name) == value for name, value in frozen['research'].items())
    assert {str(path.relative_to(ROOT)) for path in MAIN.rglob('*') if path.is_file()} == set(frozen['research'])
    for filename, value in frozen['old_seals'].items():
        assert sha(filename) == value
        seal = read(filename)
        assert all(sha(ROOT / name) == expected for name, expected in seal['manifest'].items())
    return {'old_research_files_unchanged': 504, 'old_seals_unchanged': True, 'new_main_writes': 0}


def runtime_binding(config):
    files = [*sorted((ROOT / 'research/company_profile').glob('*.py')),
        *sorted((ROOT / 'utils/llm').glob('*.py')), *sorted((ROOT / 'research').glob('business_profile*.py')),
        ROOT / 'research/storage.py', ROOT / 'utils/config_manager.py',
        ROOT / 'config/13_llm.json', ROOT / 'config/10_research.json',
        ROOT / '.env', Path(__file__), MANIFEST, BASELINE,
        GA / 'b-complete-auto-operator.py', CHANGE / 'workpaper-prospective20-closeout-20261128/prospective20_operator.py',
        CHANGE / 'workpaper-current-version-acceptance-20261125/acceptance-operator-corrected.py']
    values = {str(path): sha(path) for path in files}
    return {'files_sha256': values, 'bundle_sha256': jd(values), 'identity': identity(),
        'profiles_sha256': jd({name: asdict(p) for name, p in config.profiles.items()}),
        'credential_present': {hashlib.sha256(name.encode()).hexdigest(): bool(os.environ.get(p.api_key_env))
            for name, p in config.profiles.items()},
        'actual_models': [{'profile': name, 'model': p.model, 'physical_seconds': p.attempt_timeout_seconds,
            'logical_seconds': p.timeout_seconds, 'reasoning_effort': p.reasoning_effort} for name, p in config.profiles.items()]}


def guard(freeze):
    assert freeze.get('task') == '6.GE' and freeze.get('authorized') is True
    assert freeze.get('approval_reference', '').strip()
    assert freeze.get('runtime_stop_file') == str(HERE / 'a-stop.json')
    assert freeze['plan_sha256'] == sha(PLAN) and freeze['method']['sha256'] == sha(freeze['method']['path'])
    plan = read(PLAN)
    assert plan['limits'] == LIMITS and plan['fixed_denominator'] == 20
    assert all(sha(path) == value for path, value in plan['runtime']['files_sha256'].items())
    assert freeze['full_group_source_references_frozen'] is True
    for row in plan['sources']:
        assert sha(row['pdf']) == row['document_version']
        assert sha(row['plan_path']) == row['plan_sha256']
        reference = HERE / ('a-reference-' + row['instrument_id'] + '.json')
        assert reference.is_file() and sha(reference) == freeze['source_references'][row['instrument_id']]


@lru_cache(maxsize=1)
def schedule():
    """Bind parameters only; all phases, budget/deadline and scheduling are reused."""
    ga = load('six_ge_reused_ga', GA / 'b-complete-auto-operator.py')
    ga.HERE, ga.PLAN, ga.MANIFEST = HERE, PLAN, MANIFEST
    ga.OUTPUT, ga.CHECKPOINT, ga.LIMITS = OUTPUT, CHECKPOINT, LIMITS
    ga.protected, ga.guard, ga.runtime_binding = protected, guard, runtime_binding
    module = ga.adapter()
    module.HERE, module.PLAN, module.MANIFEST = HERE, PLAN, MANIFEST
    module.OUTPUT, module.CHECKPOINT, module.CUTOFF = OUTPUT, CHECKPOINT, CUTOFF
    module.identity, module.guard, module.protected, module.runtime_binding = identity, guard, protected, runtime_binding
    # Reuse the existing dispatcher, but finish the four-class first wave before
    # admitting later companies. No second scheduler or semantic loop.
    state_factory, select_ready = ga.group_state, ga.available_reference
    first_wave = {'stocks': set(), 'finished': set(), 'failure': False}
    def group_state(freeze, deadline):
        state = state_factory(freeze, deadline)
        first_wave['stocks'] = {row['instrument_id'] for row in read(PLAN)['sources'] if row['group_position'] == 1}
        original_complete, original_check = state.complete, state.check
        def complete(result):
            original_complete(result)
            stock = result.get('instrument_id')
            if stock in first_wave['stocks']:
                with state.lock:
                    first_wave['finished'].add(stock)
                    if result.get('state') != 'completed':
                        first_wave['failure'] = True
        def check():
            reason = original_check()
            if reason:
                return reason
            return 'first_four_complete_chain_failure_no_remaining_dispatch' if first_wave['failure'] else None
        state.complete, state.check = complete, check
        return state
    def available_reference(todo):
        if first_wave['finished'] != first_wave['stocks']:
            limited = [row for row in todo if row['instrument_id'] in first_wave['stocks']]
            ready = select_ready(limited)
            if ready is None:
                return None
            _, row, reference = ready
            return todo.index(row), row, reference
        return select_ready(todo)
    ga.group_state, ga.available_reference = group_state, available_reference
    return ga


def prepare(private):
    ga = schedule()
    module = ga.adapter()
    module.environment()
    assert not (CHECKPOINT / 'group-started.json').exists() and not (HERE / 'a-execution-freeze.json').exists()
    assert private.parent == ROOT / 'data/QuoteBak' and private.is_dir()
    sources = read(MANIFEST)['companies']
    assert len(sources) == len({row['instrument_id'] for row in sources}) == 20
    assert Counter(row['group'] for row in sources) == Counter({g: 5 for g in
        ('manufacturing', 'services', 'financial', 'multiple_businesses')})
    _, config, access = module.configuration()
    # Reuse exact tested v3 snapshot; do not rerun all36 or tune on the new20.
    tested = read(GD / 'b-self-check.json')
    assert tested['verification']['exit_code'] == 0 and tested['verification']['tests'] == 36
    assert all(sha(ROOT / name) == value for name, value in tested['source_sha256'].items())
    rows = []
    for source in sources:
        row = dict(source)
        assert row['qualification']['eligible'] and not row['qualification']['prior_semantic_or_attempt']
        assert sha(row['pdf']) == row['document_version'] == row['pdf_sha256']
        asset = access.get_effective_asset(row['instrument_id'], fiscal_year=2025, knowledge_cutoff=CUTOFF)
        keys = ('instrument_id', 'fiscal_year', 'report_period', 'source_announcement_id', 'published_at', 'content_hash')
        assert asset and all(asset.get(key) == row[key] for key in keys)
        typed = module.typed_plan(row).model_dump(mode='json')
        typed.update(run_id='6ge-' + row['instrument_id'].replace('.', '-'), knowledge_cutoff=CUTOFF,
            output_root=str(OUTPUT), checkpoint_root=str(CHECKPOINT / row['instrument_id']))
        path = HERE / 'plans' / (row['instrument_id'] + '.json')
        save(path, typed)
        rows.append({**row, 'plan_path': str(path), 'plan_sha256': sha(path)})
    rows.sort(key=lambda row: (row['group_position'], ('manufacturing', 'services', 'financial', 'multiple_businesses').index(row['group'])))
    runtime = runtime_binding(config)
    save(PLAN, {'task': '6.GE', 'state': 'proposed_waiting_group_authority_and_source_references',
        'authorized': False, 'supplier_sends': 0, 'new_model_calls': 0, 'fixed_denominator': 20,
        'knowledge_cutoff': CUTOFF, 'limits': LIMITS, 'sources': rows, 'runtime': runtime,
        'protection': protected(), 'reused_tests': {'path': str(GD / 'b-self-check.json'), 'sha256': sha(GD / 'b-self-check.json'), 'cases': 36},
        'single_run_lock': str(private / 'run.lock'),
        'roots': {'temporary_db': str(private), 'output': str(OUTPUT), 'checkpoint': str(CHECKPOINT)},
        'first_quality_object': 'first_complete_automatic_output_before_A_intervention',
        'first_read': 'pending diagnostic, no separate99percent prerequisite', 'extra_remedy_sends': 0,
        'source_reference_status': 'required_before_any_group_send; not model input',
        'legacy_helper_labels': 'GA/FY/FN task/reason/allowance labels inherited unchanged, exact new plan/source/version/markers govern this6.GE proposal',
        'legacy_cutoff': '2026-11-25 explicitly retained across metadata frontier and original phases; not claimed latest as of Nov30',
        'fees': 'unknown without reliable prices; priced part10/company200/group; no RMB total claim'})
    print(json.dumps({'state': 'proposed', 'companies': 20, 'model_calls': 0, 'plan_sha256': sha(PLAN)}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'run'))
    parser.add_argument('--private-root', type=Path)
    parser.add_argument('--freeze', type=Path)
    args = parser.parse_args()
    if args.action == 'prepare':
        assert args.private_root is not None
        prepare(args.private_root)
    else:
        assert args.freeze is not None
        # Missing group authority fails BEFORE schedule.run or any client/DNS.
        guard(read(args.freeze))
        schedule().run(args.freeze)


if __name__ == '__main__':
    main()
