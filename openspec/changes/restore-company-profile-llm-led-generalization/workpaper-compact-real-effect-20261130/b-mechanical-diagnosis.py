"""Read-only diagnostics of sealed6.GH responses. No compatibility changes."""
from __future__ import annotations

from collections import Counter
from decimal import Decimal
import importlib.util
import json
from pathlib import Path
import re
import unicodedata

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('sixgh_diagnostic_parameters', HERE / 'b_operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)


def wire(stock, number):
    path = HERE / 'execution' / stock / 'run' / 'wires' / f'{number:03d}.json'
    value = op.read(path)
    return path, value, json.loads(value['response']['choices'][0]['message']['content'])


def all_facts(value):
    if isinstance(value, dict):
        if 'fact_id' in value and 'metrics' in value:
            yield value
        for child in value.values():
            yield from all_facts(child)
    elif isinstance(value, list):
        for child in value:
            yield from all_facts(child)


def record(stock, phase):
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    saved = op.read(HERE / 'execution' / stock / 'run' / phase)
    path = op.OUTPUT / 'company_profile_common_core.v1' / (saved['latest_reading_work_id'] + '.json')
    return CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())


def main():
    seal = op.read(HERE / 'b-original-run-seal.json')
    assert all(op.sha(op.ROOT / path) == value for path, value in seal['manifest'].items())
    with op.offline():
        from research.company_profile.workpaper import WorkpaperFact, WorkpaperMetric, _check_fact_source
        from research.company_profile.workpaper_metric_format import METRIC_FORMAT_FLAG, normalize_directional_metric_format
        from research.company_profile.workpaper_review import COMPACT_REPAIR_INSTRUCTIONS

        p, envelope, repair = wire('000750.SZ', 4)
        request = json.loads(envelope['request']['messages'][-1]['content'])
        targets = [t['target_fact_id'] for t in request['repair_targets']]
        lanes = {k: [f['fact_id'] for f in repair.get(k, [])] for k in ('repaired_facts', 'narrative_facts')}
        counts = Counter(fid for ids in lanes.values() for fid in ids)
        existing = {f['fact_id'] for f in all_facts(record('000750.SZ', 'first-api.json').workpaper.model_dump(mode='json'))}
        gh = dict(wire_path=str(p), wire_sha256=op.sha(p), repair_targets=targets, lanes=lanes,
            candidate_count=sum(counts.values()), unique_candidate_count=len(counts),
            duplicate_ids=[fid for fid, n in counts.items() if n > 1],
            unsupported_target_ids=sorted(set(counts) - set(targets)),
            ids_unknown_in_original_draft=sorted(set(counts) - existing),
            schema_accepted_then_owner_rejected=True,
            actual_guard='len(set(candidate_ids)) != len(candidate_ids) OR set(candidate_ids) - targets.keys()',
            failing_branch='unsupported_target_ids; NOT duplicate ID, NOT cross-lane duplicate',
            failure_stage='before candidate source checks and before final model call',
            actual_response_grouping='two intended replacements plus six unsolicited new narrative facts',
            request_target_instruction_present=COMPACT_REPAIR_INSTRUCTIONS in '\n'.join(m['content'] for m in envelope['request']['messages']),
            instruction='Use each target_fact_id exactly once across repaired_facts/narrative_facts; do not return unaffected or invented IDs.',
            wire_requires_two_arrays=True, empty_narrative_array_is_valid=True)

        p, _, extraction = wire('601688.SH', 2)
        fact = next(f for f in all_facts(extraction) if f['fact_id'] == 'SM-F05')
        metric_results = []
        for index, metric in enumerate(fact['metrics']):
            try:
                WorkpaperMetric.model_validate(metric)
                error = None
            except ValueError as exc:
                error = str(exc)
            metric_results.append(dict(metric_index=index, **{k: metric.get(k) for k in
                ('name', 'raw_value', 'value', 'unit', 'source_unit', 'period')},
                typed_error=error,
                same_after_NFKC=unicodedata.normalize('NFKC', metric['unit']) == unicodedata.normalize('NFKC', metric['source_unit'])))
        ht_sources = {e.evidence_id: e for e in record('601688.SH', 'first-api.json').workpaper.evidence}
        _, ht_repair_wire, _ = wire('601688.SH', 4)
        ht = dict(extraction_wire_path=str(p), extraction_wire_sha256=op.sha(p), fact_id='SM-F05',
            source_evidence=fact['evidence_ids'], source_pages=sorted({span.page for eid in fact['evidence_ids']
                for span in ht_sources[eid].source_spans}), metrics=metric_results,
            unit_slash='U+002F SOLIDUS', source_unit_slash='U+FF0F FULLWIDTH SOLIDUS',
            failure_stage='first extraction metric-format/WorkpaperMetric validator; not this run repair',
            actual_repair_targets=[t['target_fact_id'] for t in json.loads(ht_repair_wire['request']['messages'][-1]['content'])['repair_targets']],
            reason='Unequal source_unit/unit strings; only pure money-unit decoration and predefined rate-unit exceptions are accepted. EPS per-share units are neither, so same-dimension fullwidth slash is rejected before source checking.')

        first_tunnel = record('600820.SH', 'first-api.json')
        sources = {e.evidence_id: e for e in first_tunnel.workpaper.evidence}
        p_first, _, extraction = wire('600820.SH', 2)
        first_raw = next(f for f in all_facts(extraction) if f['fact_id'] == 'F-SM-01')
        p_repair, _, repaired = wire('600820.SH', 4)
        repaired_raw = next(f for f in repaired['repaired_facts'] if f['fact_id'] == 'review-add:REV-OMIT-SCALE')
        policy = op.read(op.PLAN)['runtime']['identity'][METRIC_FORMAT_FLAG]
        tunnel = []
        regex = (r'(?:^|[，,；;。\n])\s*(?:同比|环比)\s*(?:下降|减少|降低)\s*'
                 r'(\d[\d,]*(?:\.\d+)?)\s*(%|％|个百分点|百分点)')
        for raw, path in ((first_raw, p_first), (repaired_raw, p_repair)):
            normalized, _ = normalize_directional_metric_format(raw, policy=policy)
            typed = WorkpaperFact.model_validate(normalized)
            try:
                _check_fact_source(typed, sources, check_units=True)
                error = None
            except ValueError as exc:
                error = str(exc)
            source_spans = [span for eid in raw['evidence_ids'] for span in sources[eid].source_spans]
            phrases = [dict(page=span.page, source_excerpt=span.quote[max(0, m.start() - 65):m.end() + 20])
                for span in source_spans for m in re.finditer(r'比上年同期减少\s*(?:22\.07|23\.08)\s*%', span.quote)]
            negative_matches = [dict(page=span.page, amount=a, unit=u)
                for span in source_spans for a, u in re.findall(regex, span.quote)]
            tunnel.append(dict(fact_id=raw['fact_id'], wire_path=str(path), wire_sha256=op.sha(path),
                typed_fact_passed=True, production_source_check_error=error, evidence_ids=raw['evidence_ids'],
                exact_source_phrases=phrases, existing_direction_regex_matches=negative_matches,
                metrics=[{k: m.get(k) for k in ('name', 'raw_value', 'value', 'unit', 'source_unit', 'comparison_basis')}
                    for m in raw['metrics']],
                first_unmatched_metric='归属于上市公司股东的净利润同比变动: -22.07%',
                not_an_EPS_unit_failure=True,
                mismatch='Source says 比上年同期减少22.07%; current direction-qualified negative-rate matcher only admits clause-start 同比/环比 + 下降/减少/降低, not 比上年同期.'))

        assert all(op.sha(op.ROOT / path) == value for path, value in seal['manifest'].items())
        output = dict(task='6.GH', mode='read_only_mechanical_diagnosis',
            new_model_calls=0, main_writes=0, compatibility_conditions_added=0,
            original_run_files_unchanged=len(seal['manifest']), protection=op.protected(),
            guohai=gh, huatai=ht, tunnel=tunnel,
            source_locations=dict(repair_id_guard='research/company_profile/workpaper_review.py:1360',
                metric_unit_guard='research/company_profile/workpaper.py:307',
                negative_rate_matcher='research/company_profile/workpaper.py:609'),
            next_stage='Diagnosis only. One typed changes group and truly equivalent unit spelling require explicit A write scope; bad number/unit/period/direction negatives and old identities must remain. No scores rewritten.',
            diagnostic_sha256=op.sha(__file__))
        op.save(HERE / 'b-mechanical-diagnosis.json', output)
        print(json.dumps(dict(state='diagnosed', original_files_unchanged=len(seal['manifest']),
            guohai_unknown_ids=gh['unsupported_target_ids'], guohai_duplicate_ids=gh['duplicate_ids'],
            huatai_rejected_metrics=[m['metric_index'] for m in metric_results if m['typed_error']],
            tunnel_errors=[t['production_source_check_error'] for t in tunnel],
            model_calls=0, source_code_changes=0), ensure_ascii=False))


if __name__ == '__main__':
    main()
