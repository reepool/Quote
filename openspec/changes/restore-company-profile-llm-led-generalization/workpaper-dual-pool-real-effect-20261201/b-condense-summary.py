"""Condense only the generated R1 summary; keep bound first evidence immutable."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / 'b-r1-resource-summary.json'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def compact_call(call):
    result = {key: call[key] for key in ('purpose', 'call_type', 'logical_profile', 'selected_profile',
        'model', 'source_label', 'reasoning_effort', 'route_fingerprint', 'request_id', 'request_hash',
        'response_hash', 'contract_status', 'finish_reason', 'usage') if key in call}
    for key in ('section_ids', 'physical_pages'):
        if key in call:
            result[key + '_count'] = len(call[key])
    if 'heading_count' in call:
        result['heading_count'] = call['heading_count']
    return result


def compact_profile(profile):
    return {key: value for key, value in profile.items() if key != 'readings'}


def main():
    summary = json.loads(TARGET.read_text())
    if summary.get('metadata_compacted'):
        print(json.dumps(dict(state='already_compacted', bytes=TARGET.stat().st_size)))
        return
    before_bytes, before_sha = TARGET.stat().st_size, sha(TARGET)
    first = HERE / 'b-resource-summary.json'
    first_hash = sha(first)
    assert first_hash == summary['first_summary_sha256']
    immutable = {path: sha(path) for path in (first, HERE/'b-original-run-seal.json', HERE/'b-r1-original-run-seal.json', HERE/'b-profiles.md')}
    seal = json.loads((HERE/'b-r1-original-run-seal.json').read_text())
    run = Path(seal['original_run_root'])
    writer_by_id = {}
    for relative, digest in seal['original_manifest'].items():
        if Path(relative).name.startswith('bp-work-') and Path(relative).suffix == '.json':
            value = json.loads((run/relative).read_text())
            writer_by_id[value['work_id']] = dict(path=str(run/relative), sha256=digest)
    unchanged = {key: summary[key] for key in ('first_totals', 'delta_totals', 'cumulative_totals', 'first_group_business_seconds',
        'r1_business_seconds', 'stop_reason', 'unstarted', 'protection', 'main_writes', 'network_calls', 'new_model_calls')}
    for company in summary['companies']:
        old = company['first']
        company['first'] = {key: old[key] for key in ('instrument_id', 'terminal_state', 'review_status', 'failure_code',
            'error_type', 'execution_root_key', 'elapsed_seconds', 'no_readable_draft', 'core_condition_denominator',
            'core_conditions_met', 'accuracy', 'complete_automatic_chain', 'physical_requests', 'charged_tokens',
            'recoveries', 'known_supplier_total_tokens', 'unknown_reserved_tokens', 'charged_cost_cny', 'cost_status',
            'ledger_stopped_reason', 'ledger_denied_request') if key in old}
        company['first']['metadata_reference'] = dict(path=str(first), sha256=first_hash,
            instrument_id=company['instrument_id'], section='companies; originals in first seal')
        latest = company.get('actual_latest_r1_record')
        if latest:
            generation = latest.get('generation') or {}
            latest['generation'] = {key: generation[key] for key in ('prompt_version', 'preprocessing_version',
                'section_guide_version', 'local_metric_format_policy') if key in generation}
            latest['generation']['calls'] = [compact_call(generation[stage]) for stage in ('selection', 'extraction') if generation.get(stage)]
            latest['calls'] = [compact_call(call) for call in latest['calls']]
            latest['canonical_record'] = writer_by_id.get(latest['work_id'])
        for key in ('current', 'r1_first', 'r1_automatic'):
            company[key] = compact_profile(company[key])
    summary['consistency']['current_profiles'] = {
        stock: compact_profile(profile) for stock, profile in summary['consistency']['current_profiles'].items()}
    summary['metadata_compacted'] = dict(prior_summary_sha256=before_sha, prior_bytes=before_bytes,
        canonical_generation_scope_readings_calls='Exact writer/checkpoint/wire bytes retained once under the two immutable seals',
        first_summary_preserved_because='R1 frozen plan binds its original SHA256',
        prior_full_summary_copy_retained=False)
    summary['known_usage_limits'] = [
        dict(instrument_id='000058.SZ', item='active cost gap', limit='Gap wording too broad: selected p20 already supplies five industry costs; original gap unchanged'),
        dict(instrument_id='000069.SZ', item='O-N01', limit='Bound p11/p20 do not close construction/rental subclauses; local citation limitation'),
        dict(instrument_id='000750.SZ', item='cm-003.metrics[2]', limit='80% supported; comparison_basis 2024 not independently explicit, exclude definite YoY calculation'),
        dict(instrument_id='600977.SH', item='first RM-N2', limit='First draft lacks continued p139 citation; successor outcome separate, original unchanged')]
    assert all(summary[key] == value for key, value in unchanged.items())
    assert all(sha(path) == digest for path, digest in immutable.items())
    temporary = TARGET.with_name('b-r1-resource-summary.compact.tmp')
    with temporary.open('x', encoding='utf-8') as stream:
        json.dump(summary, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    temporary.replace(TARGET)
    assert all(sha(path) == digest for path, digest in immutable.items())
    print(json.dumps(dict(state='R1_metadata_compacted', before_bytes=before_bytes, after_bytes=TARGET.stat().st_size,
        sha256=sha(TARGET), immutable_evidence_unchanged=True, budgets_and_statuses_preserved=True)))


if __name__ == '__main__':
    main()
