"""Finite 6.GY payload estimate, using the one completed controlled ledger."""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import tarfile

from prepare_operator import HERE, REPO, canonical, save_new, sha


def estimate():
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3
    from research.company_profile.workpaper import workpaper_elements
    from research.company_profile.workpaper_review import (
        _partition_facts_for_focused_review, _shard_draft_payload,
        _shard_packet_and_scope, _definition_evidence_ids, _macro_draft_summary,
        _source_validation_feedback,
    )
    from utils.config_manager import UnifiedConfigManager

    manifest = json.loads((HERE/'input-manifest.json').read_text())
    runtime = Path(manifest['runtime_root'])
    proof = json.loads((HERE/'controlled-result.json').read_text())
    observed = proof['call_reservations']
    actual_totals = [a['reserved_input_tokens']+a['reserved_output_tokens'] for a in observed]
    # Cap-upgrade headroom is based on all concrete members of the actual routes.
    config = UnifiedConfigManager(str(REPO/'config')).get_llm_config()
    profiles = {p.name:p for route in ('semantic_extraction','workpaper_review')
        for p in config.concrete_profiles_for(route) if p.enabled}
    max_cap = max(p.max_output_tokens_cap for p in profiles.values())
    assert all(p.max_output_tokens_cap > 0 for p in profiles.values())
    requests = [json.loads((runtime/f'controlled/checkpoints/executions/6gy-controlled-78/receipts/{i:03d}.json').read_text())['request']
        for i in range(1,12)]

    def reserve(payload):
        # Identical accounting to the existing physical budget: payload UTF8+256.
        return len(json.dumps(payload,ensure_ascii=False,separators=(',',':')).encode())+256+max_cap

    def shard_request(paper, shard):
        request = deepcopy(requests[0])
        content = json.loads(request['messages'][-1]['content'])
        packet, _, _ = _shard_packet_and_scope(paper, shard, _definition_evidence_ids(paper))
        content.update(report=paper.report.model_dump(mode='json'), source_text=packet.model_text(),
            draft=_shard_draft_payload(paper,shard))
        feedback = _source_validation_feedback(paper,include_literal_advisories=True,
            fact_ids={f.fact_id for _,f in shard})
        content.pop('source_validation_feedback',None)
        if feedback:
            content['source_validation_feedback']=feedback
        request['messages'][-1]['content']=json.dumps(content,ensure_ascii=False,separators=(',',':'))
        return request

    rows = {}
    with tarfile.open(REPO/manifest['archive'],'r:gz') as archive:
        for code,b in manifest['records'].items():
            seed = CompanyProfileRuntimeRecordV3.model_validate_json(
                (runtime/code/'output/company_profile_common_core.v1'/(b['original_work_id']+'.json')).read_text()).workpaper
            member=f'companies/{code}/checkpoints/executions/6gx-review-{code}/receipts/001.json'
            old_wire=json.loads(archive.extractfile(member).read())
            source=json.loads(old_wire['request']['messages'][-1]['content'])['source_text']
            assert sha(source.encode()) == b['full_source_text_sha256']
            base=[reserve(shard_request(seed,shard)) for shard in _partition_facts_for_focused_review(seed,shard_size=10)]
            facts=[(name,f) for name,el in workpaper_elements(seed).items() for f in el.facts]
            findings=[dict(finding_id=f'estimate-{i}',element=name,severity='material',issue_type='other',
                action='correct',affected_fact_id=f.fact_id,evidence_ids=list(f.evidence_ids),
                explanation='Payload sizing only; not a source judgment or model input.') for i,(name,f) in enumerate(facts)]
            candidates=[f.model_dump(mode='json') for _,f in facts]
            for i,template in enumerate(requests[-3:]):
                request=deepcopy(template)
                request['messages'][1]['content']=json.dumps(dict(report=seed.report.model_dump(mode='json'),source_text=source),ensure_ascii=False,separators=(',',':'))
                header,body=request['messages'][-1]['content'].rsplit('\n\n',1)
                content=json.loads(body)
                if i==0:
                    content['draft']=_macro_draft_summary(seed,include_limitations=True)
                    feedback=_source_validation_feedback(seed)
                    content.pop('source_validation_feedback',None)
                    if feedback:
                        content['source_validation_feedback']=feedback
                elif i==1:
                    content['repair_targets']=[dict(target_fact_id=f.fact_id,finding=fi,original_fact=f.model_dump(mode='json'))
                        for (_,f),fi in zip(facts,findings,strict=True)]
                else:
                    content.update(initial_findings=findings,candidates=candidates)
                request['messages'][-1]['content']=header+'\n\n'+json.dumps(content,ensure_ascii=False,separators=(',',':'))
                base.append(reserve(request))
            # Each logical request may recover at most once; at most six in company.
            retry=sum(sorted(base,reverse=True)[:6])
            # Variable findings/candidates principally enter repair and final,
            # each of which can recover once: four full-packet send positions.
            # Allow 128KiB extra in each, plus 4KiB schema-feedback per send.
            # This is an explicit engineering envelope, not a proven schema max.
            variable_margin=4*131072+4096*b['recommended_physical']
            scenario=sum(base)+retry
            suggested=((scenario+variable_margin+99999)//100000)*100000
            rows[code]=dict(fact_count=b['fact_count'], shard_count=len(b['shards']),
                base_cap_reservations=base, base_total=sum(base),
                max_six_distinct_logical_recovery_reservation=retry,
                all_original_facts_as_repair_targets_scenario=scenario,
                variable_payload_margin=variable_margin, suggested_engineering_tokens=suggested,
                physical_requests=b['recommended_physical'],
                note='Original-fact size scenario; real findings, omissions and revised lengths vary. Enforced ledger may stop before completion.')
    caps=[dict(name=n,model=p.model,min_output_tokens=p.min_output_tokens,max_output_tokens_cap=p.max_output_tokens_cap)
        for n,p in profiles.items()]
    result=dict(state='estimate_not_authorization',method='existing UTF8 payload+256 and effective concrete cap; no prices guessed',
        representative=dict(instrument_id='600926.SH',physical_requests=11,
            actual_reserved_tokens=sum(actual_totals),actual_largest_six_retry_tokens=sum(sorted(actual_totals,reverse=True)[:6]),
            actual_plus_six_recoveries=sum(actual_totals)+sum(sorted(actual_totals,reverse=True)[:6]),
            cap=max_cap,cap_upgrade_additional_tokens=(11+6)*(max_cap-60000)),
        profiles=caps,companies=rows,
        suggested_group_tokens=sum(r['suggested_engineering_tokens'] for r in rows.values()),
        planned_files_unchanged_tokens=5_000_000,final_budget_owner='A after independent freeze and new user authorization',
        limitations=['Not an unconditional upper bound for arbitrary model-produced findings or omitted facts.',
            'One recovery per logical request and six/company; small four/five-logical cases cannot consume all six recoveries.',
            'Macro/repair/final reuse full source, cache is not assumed; unknown supplier prices remain unknown.'])
    save_new(HERE/'budget-estimate.json',result)
    return result


if __name__=='__main__':
    from controlled_verify import bootstrap,offline
    import sys
    bootstrap()
    sys.addaudithook(offline)
    result=estimate()
    print(json.dumps({c:r['suggested_engineering_tokens'] for c,r in result['companies'].items()}))
