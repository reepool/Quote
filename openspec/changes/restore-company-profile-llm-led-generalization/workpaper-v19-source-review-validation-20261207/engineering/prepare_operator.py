"""6.GY offline input preparation; no authorization and no batch dispatch loop."""
from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
import tarfile

REPO = Path('/home/python/Quote')
CHANGE = REPO / 'openspec/changes/restore-company-profile-llm-led-generalization'
HERE = Path(__file__).resolve().parent
GX = CHANGE / 'workpaper-review-effect-and-stage-decision-20261206'
CODES = ('000626.SZ', '600926.SH', '300308.SZ', '603882.SH', '300413.SZ', '000157.SZ')
FACT_COUNTS = (7, 78, 44, 20, 73, 23)
FINAL_TOKENS = dict(zip(CODES, (1_600_000, 3_900_000, 3_300_000, 2_700_000, 3_900_000, 3_100_000), strict=True))


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()


def save_new(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def private_root(path):
    path = Path(path).resolve()
    if path.parent != REPO / 'data/QuoteBak' or not path.name.startswith('company-profile-6gy-b2-'):
        raise ValueError('6.GY B2 requires its own QuoteBak root')
    return path


def native_for(binding):
    cache = binding['native_cache']
    raw = Path(cache['artifact_path']).read_bytes()
    if sha(raw) != cache['artifact_sha256']:
        raise ValueError('native cache hash changed')
    return json.loads(gzip.decompress(raw))['pages']


def prepare(root, config):
    """Extract only six original initial seeds and two read-lineage parents."""
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.task_entry import (
        CompanyProfileTaskPlan, logical_route_snapshot,
        min_v19_physical_requests, recommended_v19_physical_requests,
    )
    from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY, workpaper_elements, workpaper_fact_hash
    from research.company_profile.workpaper_review import (
        _definition_evidence_ids, _partition_facts_for_focused_review,
        _shard_packet_and_scope, seed_material, workpaper_hash,
    )
    root = private_root(root)
    gx_manifest_path = GX / 'engineering/input-manifest.json'
    gx_manifest = json.loads(gx_manifest_path.read_text())
    archive_path = GX / 'execution/original-execution.tar.gz'
    rows = {}
    with tarfile.open(archive_path, 'r:gz') as archive:
        for code, count in zip(CODES, FACT_COUNTS, strict=True):
            binding = gx_manifest['records'][code]
            work_id = binding['original_work_id']
            member = f'companies/{code}/output/company_profile_common_core.v1/{work_id}.json'
            raw = archive.extractfile(member).read()
            record = CompanyProfileRuntimeRecordV3.model_validate_json(raw)
            paper = record.workpaper
            if paper.quality_review is not None or paper.use_review is not None:
                raise ValueError('expected original unreviewed initial seed, not GX final')
            assert workpaper_hash(paper) == binding['original_draft_sha256']
            assert paper.generation.model_dump(mode='json') == binding['original_author_generation']
            assert paper.generation.section_guide_version.endswith('.v10')
            assert sha(canonical([e.model_dump(mode='json') for e in paper.evidence])) == binding['evidence_sha256']
            assert sha(Path(binding['asset']['path']).read_bytes()) == paper.report.document_version
            rebound, packet, _ = seed_material(paper, report=paper.report,
                source_pdf_path=binding['asset']['path'], native_pages=native_for(binding), real=True)
            assert workpaper_hash(rebound) == workpaper_hash(paper)
            assert sha(packet.model_text().encode()) == binding['full_source_text_sha256']
            output = root / code / 'output/company_profile_common_core.v1'
            output.mkdir(parents=True, exist_ok=True)
            (output / (work_id + '.json')).write_bytes(raw)
            dependencies = []
            for dependency in binding['dependencies']:
                parent_id = dependency['work_id']
                parent_member = f'companies/{code}/output/company_profile_common_core.v1/{parent_id}.json'
                parent_raw = archive.extractfile(parent_member).read()
                assert sha(parent_raw) == dependency['sha256']
                (output / (parent_id + '.json')).write_bytes(parent_raw)
                dependencies.append(dict(member=parent_member, sha256=sha(parent_raw), work_id=parent_id,
                    role='read-only lineage; not a model draft or an answer'))
            facts = [(name, fact) for name, el in workpaper_elements(paper).items() for fact in el.facts]
            assert len(facts) == count
            shards = []
            definitions = _definition_evidence_ids(paper)
            for i, shard in enumerate(_partition_facts_for_focused_review(paper, shard_size=10), 1):
                shard_packet, section_ids, pages = _shard_packet_and_scope(paper, shard, definitions)
                shards.append(dict(index=i, fact_ids=[f.fact_id for _, f in shard],
                    evidence_ids=[e.evidence_id for e in shard_packet.evidence], physical_pages=list(pages),
                    section_ids=list(section_ids), source_text_sha256=sha(shard_packet.model_text().encode())))
            run_id = '6gy-source-review-' + code
            reading = CompanyProfileReadService(root/code/'output').plan_review_recovery(
                code, request_id=run_id, reading_work_id=work_id)
            assert reading['state'] == 'planned'
            assert reading['review_follow_up']['resume_mode'] == 'review_saved_draft'
            budget = dict(seconds=12000, tokens=FINAL_TOKENS[code],
                physical_requests=recommended_v19_physical_requests(count, shard_size=10),
                recoveries=6, max_per_logical_request=1, logical_seconds=2700,
                priced_cost_cny='10', billing_mode='development_unpriced')
            plan = CompanyProfileTaskPlan.model_validate_json(json.dumps(dict(
                schema_version='company_profile_task_plan.v2', run_id=run_id,
                authorization_status='planned', approval_reference='', action='review_batch',
                instrument_ids=[code], document_versions={code:paper.report.document_version},
                knowledge_cutoff='2026-12-07', output_root=str(root/code/'output'),
                checkpoint_root=str(root/code/'checkpoints'),
                extract=logical_route_snapshot(config, 'semantic_extraction', member_timeout_envelope=True),
                review=logical_route_snapshot(config, 'workpaper_review', member_timeout_envelope=True),
                budget=budget, review_plans=[reading], source_gap_follow_up=False,
                section_guide_version=paper.generation.section_guide_version,
                review_owner_binding_policy='unique_existing_fact_id.v1', high_output_compact_mode=True,
                workpaper_review_policy=WORKPAPER_FOCUSED_REVIEW_POLICY, focused_review_shard_size=10)))
            plan_path = HERE / 'plans' / (code+'.planned.json')
            save_new(plan_path, plan.model_dump(mode='json'))
            rows[code] = dict(seed_member=member, seed_sha256=sha(raw), original_work_id=work_id,
                original_draft_sha256=workpaper_hash(paper), original_author_generation=paper.generation.model_dump(mode='json'),
                evidence_sha256=binding['evidence_sha256'], full_source_text_sha256=binding['full_source_text_sha256'],
                fact_hashes={f.fact_id:workpaper_fact_hash(f) for _, f in facts}, fact_count=count,
                minimum_physical=min_v19_physical_requests(count), recommended_physical=budget['physical_requests'],
                definition_evidence_ids=list(definitions), shards=shards, dependencies=dependencies,
                asset=binding['asset'], native_cache=binding['native_cache'],
                plan_path=str(plan_path.relative_to(REPO)), plan_sha256=sha(canonical(plan.model_dump(mode='json'))))
    manifest = dict(state='planned_not_authorized', runtime_root=str(root),
        archive=str(archive_path.relative_to(REPO)), archive_sha256=sha(archive_path.read_bytes()),
        gx_manifest_sha256=sha(gx_manifest_path.read_bytes()),
        independent_reference_files=[dict(path=str(p.relative_to(REPO)), sha256=sha(p.read_bytes()),
            model_input=False) for p in (GX/'reference-contract.json',GX/'engineering/reference-presence-final.json')],
        records=rows, order=list(CODES), token_note='Final A-selected engineering scenario caps; not user external authorization',
        group_proposal=dict(seconds=36600, max_in_flight=2, physical_requests=81, recoveries=36,
            priced_cost_cny='60', unpriced_cost='unknown'), new_network_requests=0, new_model_requests=0)
    assert sum(row['recommended_physical'] for row in rows.values()) == 81
    save_new(HERE/'input-manifest.json', manifest)
    return manifest


def freeze_planned_budgets():
    """A's pre-send freeze only; retain former 5M candidate hashes, never run."""
    from research.company_profile.task_entry import CompanyProfileTaskPlan, min_v19_physical_requests
    manifest_path = HERE/'input-manifest.json'
    manifest = json.loads(manifest_path.read_text())
    estimates = json.loads((HERE/'budget-estimate.json').read_text())
    prior = dict(state='superseded_planned_engineering_candidate_not_sent',
        manifest_sha256=sha(manifest_path.read_bytes()), controlled_run_ceiling_tokens=5_000_000, plans={})
    proof = {}
    for code, row in manifest['records'].items():
        path = REPO/row['plan_path']
        old = CompanyProfileTaskPlan.model_validate_json(path.read_text())
        assert old.authorization_status == 'planned' and old.budget.tokens == 5_000_000
        assert sha(canonical(old.model_dump(mode='json'))) == row['plan_sha256']
        prior['plans'][code] = dict(plan_sha256=row['plan_sha256'],
            file_sha256=sha(path.read_bytes()), budget=old.budget.model_dump(mode='json'), run_id=old.run_id)
        raw = old.model_dump(mode='json')
        raw['budget']['tokens'] = FINAL_TOKENS[code]
        final = CompanyProfileTaskPlan.model_validate_json(json.dumps(raw))
        assert final.authorization_status == 'planned'
        assert final.budget.physical_requests >= min_v19_physical_requests(row['fact_count'])
        scenario = estimates['companies'][code]['all_original_facts_as_repair_targets_scenario']
        assert final.budget.tokens >= scenario
        if code == '600926.SH':
            assert final.budget.tokens >= estimates['representative']['actual_plus_six_recoveries']
        row.update(plan_sha256=sha(canonical(final.model_dump(mode='json'))),
            final_token_cap=FINAL_TOKENS[code], changed_from_engineering_ceiling=dict(tokens=5_000_000,
                candidate_plan_sha256=prior['plans'][code]['plan_sha256'], reason='A pre-send budget freeze; no external calls'))
        # Mechanical rewrite of six unsent planned budgets and their manifest.
        path.write_text(json.dumps(final.model_dump(mode='json'),ensure_ascii=False,indent=2)+'\n')
        proof[code]=dict(typed=True, state=final.authorization_status, tokens=final.budget.tokens,
            physical_requests=final.budget.physical_requests, minimum_physical=min_v19_physical_requests(row['fact_count']),
            modeled_all_target_plus_retry_tokens=scenario, cap_covers_modeled_scenario=True,
            seed_sha256_unchanged=row['seed_sha256'])
    save_new(HERE/'superseded-5m-candidate-metadata.json',prior)
    manifest['token_note']='Final A-selected per-company caps total 18.5M; original 5M candidates superseded before any external send. No user external authorization.'
    manifest['group_proposal']['tokens']=sum(FINAL_TOKENS.values())
    manifest['changed_from_engineering_ceiling']=dict(old_tokens_each=5_000_000,
        metadata='superseded-5m-candidate-metadata.json', controlled_receipts_unchanged=True)
    manifest_path.write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
    save_new(HERE/'final-preparation.json',dict(state='ready_for_A_freeze_not_external_authorized',
        companies=proof,group_tokens=sum(FINAL_TOKENS.values()),group_physical_requests=81,
        all_six_planned=True, controlled_chain_rerun=False, physical_external_requests=0))
    return manifest


def dependencies_for_one(code, *, config_dir=REPO/'config'):
    """Construct private original storage/source/config; performs no model call."""
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper_review import workpaper_hash
    from research.business_profile_production_operations import register_business_profile_shared_annual_report_asset
    from research.storage import ResearchStorageManager
    from utils.config_manager import ResearchConfig, ResearchStorageConfig, UnifiedConfigManager

    manifest = json.loads((HERE/'input-manifest.json').read_text())
    root = private_root(manifest['runtime_root'])
    binding = manifest['records'][code]
    path = root/code/'output/company_profile_common_core.v1'/(binding['original_work_id']+'.json')
    assert sha(path.read_bytes()) == binding['seed_sha256']
    paper = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text()).workpaper
    assert workpaper_hash(paper) == binding['original_draft_sha256']
    assert sha(Path(binding['asset']['path']).read_bytes()) == paper.report.document_version
    pages = native_for(binding)
    db = str(root/code/'research.db')
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(
        db_path=db, financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(root/code/'quotes.db'), attach_quotes_db=False)))
    storage.initialize()
    register_business_profile_shared_annual_report_asset(storage=storage, asset=binding['asset'])

    def source(item):
        if item.get('instrument_id') not in (None, code):
            raise ValueError('source adapter cannot cross stock scope')
        return dict(report=paper.report, pages=pages, source_pdf_path=binding['asset']['path'])

    return dict(storage=storage, page_source=source,
        llm_config=UnifiedConfigManager(str(config_dir)).get_llm_config())


async def execute_one(plan_file, *, storage, page_source, llm_config):
    """Exactly one configured owner call; A supplies authorization and group control."""
    from research.company_profile.task_entry import CompanyProfileTaskPlan, execute_configured_task
    from research.company_profile.workpaper import WORKPAPER_FOCUSED_REVIEW_POLICY

    path = Path(plan_file)
    plan = CompanyProfileTaskPlan.model_validate_json(path.read_text())
    if (plan.authorization_status != 'authorized' or not plan.approval_reference
        or plan.action != 'review_batch' or len(plan.instrument_ids) != 1
        or plan.instrument_ids[0] not in CODES or len(plan.review_plans) != 1
        or not plan.run_id.startswith('6gy-') or plan.source_gap_follow_up
        or plan.workpaper_review_policy != WORKPAPER_FOCUSED_REVIEW_POLICY
        or plan.focused_review_shard_size != 10 or not plan.high_output_compact_mode
        or plan.review_plans[0]['review_follow_up']['resume_mode'] != 'review_saved_draft'):
        raise ValueError('requires explicitly authorized fresh 6.GY v19 saved-original plan')
    return await execute_configured_task(action='review_batch', storage=storage,
        execution_plan_file=path, page_source=page_source, llm_config=llm_config)
