"""Offline 6.GZ typed ordinary-run plans and finite resource scenarios; never dispatch."""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import sys
import tarfile
import tempfile

from controlled_verify import bootstrap, canonical, offline, NETWORK

REPO = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
CARD = HERE.parent
GY = CARD.parent/'workpaper-v19-source-review-validation-20261207'
FACT_CAPACITY = 120
ENRICH_FACT_CAPACITY = 20
RECOVERIES = 8
SECONDS = 18_000
TOKEN_CAP = 15_000_000
PHYSICAL_CAP = 35


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, value):
    """Derived preparation artifacts may be rebuilt only inside B2's scope."""
    path = Path(path).resolve()
    if not path.is_relative_to(HERE):
        raise ValueError('outside B2 engineering scope')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2)+'\n')


def observed_sizes():
    """Measure old GY papers and actual wires in memory; do not extract an archive."""
    from research.company_profile.workpaper import workpaper_elements
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    manifest = json.loads((GY/'engineering/input-manifest.json').read_text())
    archive = GY/'execution/original-execution.tar.gz'
    rows = []
    with tarfile.open(archive) as store:
        for code, binding in manifest['records'].items():
            record = CompanyProfileRuntimeRecordV3.model_validate_json(store.extractfile(binding['seed_member']).read())
            facts = [f.model_dump(mode='json') for e in workpaper_elements(record.workpaper).values() for f in e.facts]
            full, shards = [], []
            for member in store.getmembers():
                if not member.name.startswith(f'companies/{code}/checkpoints/executions/6gy-source-review-{code}/receipts/'):
                    continue
                wire = json.loads(store.extractfile(member).read())
                messages = wire['request']['messages']
                if len(messages) == 3 and messages[1]['role'] == 'user':
                    body = json.loads(messages[1]['content'])
                    full.append(len(body.get('source_text','').encode()))
                else:
                    body = json.loads(messages[-1]['content'])
                    if 'draft' in body:
                        shards.append(len(body.get('source_text','').encode()))
            rows.append(dict(instrument_id=code, facts=len(facts), fact_json_bytes=len(canonical(facts)),
                mean_fact_bytes=math.ceil(len(canonical(facts))/len(facts)),
                full_source_bytes=max(full), largest_shard_source_bytes=max(shards),
                largest_shard_source_fraction=max(shards)/max(full)))
    return dict(archive_sha256=digest(archive), companies=rows,
        larger_draft_max_mean_fact_bytes=max(r['mean_fact_bytes'] for r in rows if r['facts'] >= 40),
        larger_draft_max_shard_source_fraction=max(r['largest_shard_source_fraction'] for r in rows if r['facts'] >= 40))


def estimate(config):
    from research.company_profile.task_entry import min_v19_physical_requests
    profiles = {p.name:p for route in ('semantic_extraction','workpaper_review')
        for p in config.concrete_profiles_for(route) if p.enabled}
    member_rows = [dict(name=p.name, model=p.model, reasoning_effort=p.reasoning_effort,
        logical_seconds=p.timeout_seconds, attempt_seconds=p.attempt_timeout_seconds,
        min_output_tokens=p.min_output_tokens, cap=p.max_output_tokens_cap,
        effective_selection=min(max(2500,p.min_output_tokens),p.max_output_tokens_cap),
        effective_standard=min(max(60000,p.min_output_tokens),p.max_output_tokens_cap),
        effective_long=min(max(120000,p.min_output_tokens),p.max_output_tokens_cap)) for p in profiles.values()]
    assert all(p.max_output_tokens_cap > 0 for p in profiles.values())
    observed = observed_sizes()
    # Explicit old-data-calibrated length assumptions, not new facts or promises.
    mean_fact = math.ceil(observed['larger_draft_max_mean_fact_bytes']/256)*256
    shard_fraction = math.ceil(observed['larger_draft_max_shard_source_fraction']*10)/10
    output = max(p.max_output_tokens_cap for p in profiles.values())
    selection_output = max(row['effective_selection'] for row in member_rows)
    rows = []
    for name, chars, fraction in (
        ('normal_multi_section_80k',80_000,shard_fraction),
        ('single_indivisible_section_160k',160_000,shard_fraction),
        ('all_shards_share_entire_single_section',160_000,1.0),
        ('layout_packet_500k_character_stress',500_000,1.0),
    ):
        source = chars*3 + 16_384  # Chinese UTF8 scenario, plus evidence/page labels.
        draft = mean_fact*FACT_CAPACITY + 16_384
        small_source = 20_000*3 + 16_384
        small_draft = mean_fact*ENRICH_FACT_CAPACITY + 8_192
        # UTF8 wire overhead allowance covers instructions/schema/report/escaping.
        overhead = 32_768
        def reserve(body, out=output):
            return body + overhead + 256 + out
        main = [reserve(65_536,selection_output)]*2  # selection plus one compact re-selection
        main += [reserve(source)]*3  # first extraction plus optional existing split A/B
        main += [reserve(math.ceil(source*fraction)+mean_fact*10)]*math.ceil(FACT_CAPACITY/10)
        main += [reserve(source+draft),reserve(source+2*draft),reserve(source+2*draft)]
        enrich = [reserve(65_536,selection_output),reserve(small_source)]
        enrich += [reserve(small_source+mean_fact*10)]*math.ceil(ENRICH_FACT_CAPACITY/10)
        enrich += [reserve(small_source+small_draft),reserve(small_source+2*small_draft),reserve(small_source+2*small_draft)]
        base = main+enrich
        recovery = sum(sorted(base,reverse=True)[:RECOVERIES])
        # One 4KiB schema-feedback allowance for each admitted recovery.
        total = sum(base)+recovery+RECOVERIES*4096
        rows.append(dict(name=name, source_characters=chars, main_source_bytes=source,
            shard_source_fraction=fraction, draft_fact_mean_bytes=mean_fact,
            main_reservations=main, enrichment_reservations=enrich,
            main_base=sum(main), enrichment_base=sum(enrich), base_total=sum(base),
            eight_largest_distinct_logical_recoveries=recovery, feedback_margin=RECOVERIES*4096,
            total_conservative_reservation=total, rounded_100k=math.ceil(total/100_000)*100_000,
            within_existing_15m_task_plan_cap=total <= TOKEN_CAP))
    minimum=2+min_v19_physical_requests(FACT_CAPACITY)+2+min_v19_physical_requests(ENRICH_FACT_CAPACITY)
    assert minimum == 24 and minimum+3+RECOVERIES == PHYSICAL_CAP
    return dict(state='planned_resource_recommendation_not_authorization',
        method='Existing ledger: actual compact UTF8 request payload bytes + 256 framing + effective output. Scenario payload lengths below are explicit estimates; real wire admission remains authoritative. The15M allowance is a conservative UTF8 ledger ceiling, not predicted supplier token demand.',
        profile_formula='effective_output=min(max(requested_output, profile.min_output_tokens), profile.max_output_tokens_cap)',
        profiles=member_rows, observed_old_GY=observed,
        output_requests=dict(selection=2500, standard_extraction_review_repair_final=60000,
            long_extraction_source_characters_over=40000, long_extraction=120000,
            note='All current caps clamp long 120000 requests to 65536. Selection reserves the profile floor; cap-escalation recovery is also included at cap.'),
        source_boundaries=dict(soft_target=[35000,55000], multi_section_aggregate=80000,
            one_compact_reselection=True, one_indivisible_section_limit=160000, selected_layout_packet_limit=500000,
            enrichment_aggregate_80k_guard=False,
            note='Single-section exception and PDF layout expansion are real. Small enrich 20k is a sizing assumption, not an enforced new source cap; large enrich can exhaust the original shared ledger.'),
        capacity_scenario=dict(main_facts=FACT_CAPACITY, main_K=math.ceil(FACT_CAPACITY/10),
            enrichment_facts=ENRICH_FACT_CAPACITY,enrichment_K=math.ceil(ENRICH_FACT_CAPACITY/10),
            main_ordinary=2+min_v19_physical_requests(FACT_CAPACITY),
            one_enrichment=2+min_v19_physical_requests(ENRICH_FACT_CAPACITY),
            compact_reselection_extra=1, existing_split_fallback_extra=2,
            logical_capacity=27, recoveries=RECOVERIES, physical_cap=PHYSICAL_CAP,
            formula='(2 + K_main + 3) + (2 + K_enrich + 3) + 1 compact reselect + 2 split phases + 8 recoveries = 35',
            note='Capacity estimates are not fact count limits. Never drop facts at 120/20 or truncate shards. Counts remain dynamic; at a hard resource boundary retain pending/partial draft and stop without a new window.'),
        scenarios=rows, recommended=dict(company_tokens=TOKEN_CAP, company_physical=PHYSICAL_CAP,
            company_recoveries=RECOVERIES,max_recoveries_per_logical_request=1,
            company_absolute_seconds=SECONDS, logical_seconds=2700, max_in_flight=2,
            company_priced_portion_cny='10', group_companies=20, group_tokens=20*TOKEN_CAP,
            group_physical=20*PHYSICAL_CAP,group_recoveries=20*RECOVERIES,
            group_priced_portion_cny='200', unpriced_total='unknown',
            group_wall_seconds=10*SECONDS+600, group_wall_formula='ceil(20/2)*18000+600 startup/drain; do not admit a company lacking its original full window',
            serial_HTTP_wall_seconds=20*SECONDS+600,
            time_basis='A ruling: GY actual78-fact draft about2522s plus ordinary first-read and one small enrichment with realistic headroom.18,000/company and180,600/group are hard run ceilings, not expected durations;35 physical requests are not guaranteed900s each. Original deadlines never reset.',
            capacity_plan_changed_without_controlled_chain_rerun=True),
        limitations=['These are finite preparation ceilings, not supplier authorization or a cost commitment.',
            'A retained source/shard length scenario is not a schema upper bound for arbitrary new drafts, findings or repeated evidence.',
            'Stress cases above15M cannot be guaranteed complete by the existing task-plan maximum; preserve partial output, never clip facts, extend a window or silently change the contract.',
            'No cache savings or503 savings are assumed; usage/reservations/reasoning/cache and unknown billing remain separate.',
            'execute_configured_task currently constructs LlmRunBudget(prices={}); priced_cost_cny=10 is the declared known-price allowance, not proof of enforceable all-provider invoiced cost. No known-price table or unknown total is invented.'])


def prepare(config):
    from research.company_profile.task_entry import CompanyProfileTaskPlan, logical_route_snapshot
    from research.company_profile.workpaper_llm import FOCUSED_REVIEW_SECTION_GUIDE_VERSION
    from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY
    budget = estimate(config)
    save(HERE/'budget-estimate.json',budget)
    cohort_path = CARD/'source/cohort.json'
    cohort = {}
    cohort_hash = None
    operations_sha256=digest(REPO/'research/company_profile/operations.py')
    rows = []
    if cohort_path.exists():
        cohort_bytes=cohort_path.read_bytes()
        cohort_hash=hashlib.sha256(cohort_bytes).hexdigest()
        cohort=json.loads(cohort_bytes)
        companies=cohort['companies']
        assert len(companies)==20 and len({c['instrument_id'] for c in companies})==20
        by_code={c['instrument_id']:c for c in companies}
        order=cohort.get('order',list(by_code))
        assert len(order)==20 and set(order)==set(by_code)
        for code in order:
            company=by_code[code]
            assert len(company['document_version'])==64
            root=REPO/'data/QuoteBak/company-profile-6gz-engineering-planned'/code
            plan=CompanyProfileTaskPlan.model_validate_json(json.dumps(dict(
                schema_version='company_profile_task_plan.v2', run_id='6gz-v19-coreonly-'+operations_sha256[:8]+'-'+code,
                authorization_status='planned',approval_reference='',action='run',instrument_ids=[code],
                document_versions={code:company['document_version']},knowledge_cutoff='2026-12-07',
                output_root=str(root/'output'),checkpoint_root=str(root/'checkpoints'),
                extract=logical_route_snapshot(config,'semantic_extraction',member_timeout_envelope=True),
                review=logical_route_snapshot(config,'workpaper_review',member_timeout_envelope=True),
                budget=dict(seconds=SECONDS,tokens=TOKEN_CAP,physical_requests=PHYSICAL_CAP,
                    recoveries=RECOVERIES,max_per_logical_request=1,logical_seconds=2700,
                    priced_cost_cny='10',billing_mode='development_unpriced'),
                source_gap_follow_up=True,high_output_compact_mode=True,subject_scope_limits=True,
                section_guide_version=FOCUSED_REVIEW_SECTION_GUIDE_VERSION,
                workpaper_review_policy=WORKPAPER_FOCUSED_REVIEW_POLICY,focused_review_shard_size=10,
                review_owner_binding_policy='unique_existing_fact_id.v1')))
            value=plan.model_dump(mode='json')
            save(HERE/'plans'/(code+'.planned.json'),value)
            rows.append(dict(instrument_id=code,document_version=company['document_version'],
                plan_path='engineering/plans/'+code+'.planned.json',
                plan_sha256=hashlib.sha256(canonical(value)).hexdigest(),
                prepared_operations_sha256=operations_sha256,
                source_pdf=company['source_pdf'],source_asset_id=company['source']['asset_id'],
                existing_native_cache=company['existing_native_cache'],
                runtime_initialized=False,
                typed_roundtrip=CompanyProfileTaskPlan.model_validate_json(json.dumps(value))==plan))
        assert digest(cohort_path)==cohort_hash, 'B1 cohort changed during plan preparation'
    code_files=['task_entry.py','operations.py','workpaper_llm.py','workpaper_review.py',
        'workpaper.py','workpaper_delivery.py','reads.py','http_tasks.py','workpaper_sections.py']
    proof_path=HERE/'controlled-result.json'
    controlled=json.loads(proof_path.read_text()) if proof_path.exists() else {}
    input_proof_path=HERE/'input-readiness.json'
    input_proof=json.loads(input_proof_path.read_text()) if input_proof_path.exists() else {}
    gy_snapshot=json.loads((GY/'execution/runtime.json').read_text())['source_files']
    reuse_paths=[f'research/company_profile/{name}' for name in code_files]
    reuse_paths+=['utils/llm/client.py','utils/llm/budget.py']
    same_gy={name:digest(REPO/name)==gy_snapshot.get(name) for name in reuse_paths}
    core_proofs={}
    for case in ('v19_supplementary','v19_core','v18_supplementary'):
        path=HERE/('core-follow-up-'+case+'.json')
        if path.exists():
            proof=json.loads(path.read_text())
            core_proofs[case]=dict(path='engineering/'+path.name,sha256=digest(path),
                state=proof['state'],mock_physical=len(proof.get('calls',[])),
                verified_operations_sha256=proof.get('verified_operations_sha256'),
                matches_current_source=proof.get('verified_operations_sha256')==operations_sha256)
    readiness=dict(state='planned_only_pending_A_scope_and_execution_freeze' if rows else 'entry_resource_prepared_waiting_B1_cohort',
        authorization_status='planned',approval_reference='',external_execution_authorized=False,
        new_model_calls=0,network_attempts=NETWORK,plans_count=len(rows),plans=rows,
        cohort_path='source/cohort.json',cohort_sha256=cohort_hash,
        B1_source_state=cohort.get('state'),B1_counts=cohort.get('counts'),
        B1_formal_original_scope_ready=cohort.get('formal_original_scope_ready',False),
        B1_limitations=cohort.get('limitations',[]),
        real20_input_readiness=dict(path='engineering/input-readiness.json',
            sha256=digest(input_proof_path) if input_proof_path.exists() else None,
            cohort_binding_current=input_proof.get('cohort_sha256')==cohort_hash,
            real_native_schema_directory_verified=input_proof.get('real_pdf_native_schema_directory_verified',0),
            not_yet_verified=input_proof.get('not_yet_verified',20),
            B1_cache_index_sha256=input_proof.get('B1_cache_index_sha256'),
            B1_cache_counts=input_proof.get('B1_cache_counts'),
            companies_with_native_diagnostics=input_proof.get('companies_with_native_diagnostics',[]),
            note='Native cache absence is supported by the original PDF parser entry, but is not per-PDF parsing success. B1 owns the single cache fill; this report only reads actual native artifacts/indexes, never new20 semantic answers.'),
        entry=dict(owner='CompanyProfileTaskService',adapter='execute_configured_task',action='run',
            section_guide_version=FOCUSED_REVIEW_SECTION_GUIDE_VERSION,
            workpaper_review_policy=WORKPAPER_FOCUSED_REVIEW_POLICY,focused_review_shard_size=10,
            source_gap_follow_up=True,ordinary_read_then_review=True,one_merged_enrichment=True,
            shared_original_absolute_deadline_tokens_physical_recoveries=True),
        validation=dict(controlled_file='engineering/controlled-result.json',
            controlled_sha256=digest(proof_path) if proof_path.exists() else None,
            controlled_state=controlled.get('state','not_yet_run'),
            reused_GY_14_and_six_real=True, no_broad_suite_rerun=True,
            original_controlled_before_P1_preserved=True,
            original_controlled_does_not_prove_new_core_filter=True,
            core_follow_up_direct_cases=core_proofs,
            GY_reused_owner_gateway_hashes_unchanged=same_gy,
            GY_a_review_sha256=digest(GY/'a-review.json'),
            GY_result_sha256=digest(GY/'result.md')),
        current_source_hashes={f'research/company_profile/{name}':digest(REPO/'research/company_profile'/name) for name in code_files},
        engineering_helper_sha256={name:digest(HERE/name) for name in
            ('prepare_plans.py','controlled_verify.py','verify_inputs.py')},
        config_files_sha256={str(p.relative_to(REPO)):digest(p) for p in sorted((REPO/'config').glob('*.json'))},
        concurrency=dict(recommended=2,existing_pattern='GY engineering/live_operator.py ThreadPoolExecutor(max_workers=2), independent company storage/output/checkpoint roots',
            HTTP_same_output_or_checkpoint_serialized=True,HTTP_lock_source='research/company_profile/http_tasks.py:582',
            note='Do not advertise HTTP max_in_flight2 on one shared root; do not remove the lock or build another scheduler.'),
        freeze=dict(state='not_final_execution_freeze',same_version_all20=True,hotfix=False,
            source_references_excluded_from_model=True,
            required_before_send=['A independent references and source qualification verdict',
                'frozen private code/config/allowed route members and all20 plan hashes',
                'concrete group budget/model/network authorization',
                'same authorized-network process DNS/TLS/config preflight at later execution only']),
        stop=['same core technical root cause in two consecutive companies stops undispatched work',
            'authentication/disclosure-scope/unisolatable core contamination blocks sends',
            'in-flight companies retain original budgets; open findings and optional gaps are not technical failure',
            'provably unreachable required threshold stops batch; failed/unstarted remain in fixed20 denominator',
            'at resource cap retain draft; no truncation, extra window, third review or recursive enrich'],
        scope=dict(no_application_source_changes=False,
            application_source_change='A-authorized P1 only: operations._source_gap_follow_up v19 model-priority core-only scheduling; legacy v18/default unchanged',
            no_new_response_fields_or_semantic_rules=True,no_shared_config_changes=True,
            no_main119_601_writes=True,no_old_results_changes=True,no_new20_answers=True,
            commit=False,push=False),
        business_scoring='First complete automatic ordinary run, including its allowed source-question follow-up and own original review, before A/manual safeguards; first-read pending is diagnostic. 18/20 first,19/20 eventual,95% macro,99% audited, original view/strata/negative-case/remedy conditions unchanged.',
        limits=['Plans are typed but intentionally non-sendable; runtime roots are names only and are not initialized.',
            'Company facts/source lengths are unknown before first read. Capacity120+20 is a scenario, not an output restriction.',
            'Large-source/shared-evidence/large-enrich scenarios can exhaust15M; no universal completion guarantee.',
            'No supplier cap, new-model quality or throughput was probed; GY evidence remains seen-sample only.'],
        application_contract_evidence=[dict(
            file='research/company_profile/operations.py',lines=[994,1016],
            observation='A-authorized P1: only actual saved WORKPAPER_FOCUSED_REVIEW_POLICY(v19) review schedules core-priority targets, before deduplication and the unchanged six-target cap. With none, return not_needed/no_core_source_requests. Saved suggestions and gaps are not mutated; v18/default scheduling is unchanged.',
            implication='This is a local scheduling-policy correction under existing v19, not a new model/prompt/response field or measured semantic improvement. GY original freeze remains unchanged and no live new20 results exist.',
            source_sha256=operations_sha256,
            prior_GY_source_sha256=gy_snapshot['research/company_profile/operations.py'],
            action='implemented_local_direct_cases_only_no_commit_no_push')],
        finite_review=dict(scope='A-authorized core-only scheduling P1 and directly affected engineering evidence only',
            result='no_remaining_blocking_findings',
            checked=['operations.py clean against HEAD before this task; diff only focused-policy priority filter and reason',
                'filter before deduplication and unchanged six-target limit; no semantic inference or source-question mutation',
                'three old-fixture full-entry direct cases passed; legacy v18 plan omits explicit focused policy',
                'single shared client/budget, one merged pass, nonrecursive child, query/export/fresh and saved suggestions/gaps retained',
                '20 original native/schema/v11-directory checks; native diagnostics remain explicit, selected layout/LLM effects untested',
                '20 plans stay planned/empty approval,18k time and15M/35/8 ceilings unchanged; no GY original freeze or shared config changes'],
            blockers_fixed=['P1: v19 optional-only source requests could schedule unnecessary automatic enrichment'],
            nonblocking_suggestions_added_to_scope=False,
            static_baseline=dict(helper_ruff_F401='Counter unused import removed; targeted F401 helper checks passed',
                helper_full_ruff='Full configured rules report71 style/test-helper advisories, not claimed clean; no automatic fixes or scope expansion.',
                operations_ruff='Two pre-existing F401 retained, not introduced by this P1',
                findings=[dict(rule='F401',name='ReportIdentity',HEAD_line=268),
                    dict(rule='F401',name='prepare_review_recovery',HEAD_line=734)],
                baseline_source='A final review; same findings checked against HEAD and current source',
                original_HEAD_F401_not_fixed=True,
                openspec_strict='A final review passed; not rerun by B2'),
            unrelated_existing_dirty_changes='preserved; not included in candidate submission paths'),
        P1_cleanup=dict(owned_old_fixture_roots_removed=True,released_bytes_post_exit=4_825_743,
            note='Three exact mktemp roots, process fd ownership checked before deletion; recreate from inline fixture. Additional finally-cleaned bytes not counted twice.',
            candidate_submission_paths=['research/company_profile/operations.py',
                str(HERE.relative_to(REPO))+'/'],
            git_note='openspec is ignored by .gitignore:206; artifacts need explicit approved force-add if later committed. This task performs no staging/commit/push.'))
    save(HERE/'readiness.json',readiness)
    return readiness


if __name__=='__main__':
    sys.addaudithook(offline)
    # No initialization of future company runtime roots or development DBs.
    with tempfile.TemporaryDirectory(prefix='company-profile-6gz-engineering-') as scratch:
        os.environ['QUOTE_DEV_LOG_DIR']=str(Path(scratch)/'logs')
        bootstrap()
        from utils.config_manager import UnifiedConfigManager
        result=prepare(UnifiedConfigManager(str(REPO/'config')).get_llm_config())
        import logging
        logging.shutdown()
        print(json.dumps(dict(state=result['state'],plans=result['plans_count'],network_attempts=NETWORK)))
