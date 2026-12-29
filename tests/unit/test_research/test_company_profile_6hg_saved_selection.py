"""6.HG saved navigation only: real retained inputs, controlled sends, no network."""
from __future__ import annotations

import asyncio
import copy
import hashlib
import importlib.util
import json
import os
import re
import sys
import tarfile
from pathlib import Path

import pytest

from research.company_profile import task_entry
from research.company_profile.saved_draft_input import load_saved_selection_input
from utils.llm.client import LlmClient
from utils.llm.models import LlmConfig, LlmMessage, LlmRequest
from utils.llm.rate_limit import ProfileLimiterRegistry
from utils.llm.transport import TransportResponse

REPO = Path('/home/python/Quote')
HE = REPO / 'openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-conditional-cohort-execution-20261208/execution'
CODE = '600787.SH'


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def put(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False))
    return {'path': str(path), 'sha256': sha(path)}


def typed(value):
    return task_entry.CompanyProfileTaskPlan.model_validate_json(json.dumps(value))


@pytest.fixture(scope='module', autouse=True)
def no_network():
    def deny(event, args):
        if event in {'socket.connect', 'socket.connect_ex', 'socket.getaddrinfo', 'socket.sendto'}:
            raise AssertionError('HG B1 test forbids actual network')
    sys.addaudithook(deny)


@pytest.fixture(scope='module')
def original():
    index = json.loads((HE / 'original-evidence-index.json').read_text())
    assert sha(HE / index['archive']) == index['sha256']
    with tarfile.open(HE / index['archive']) as archive:
        def take(name):
            return json.load(archive.extractfile(name))
        seal = take('runtime/seal.json')
        frozen = take(f'runtime/companies/{CODE}/first-run.json')
        wire = take(f'runtime/companies/{CODE}/execution/receipts/001.json')
        ledger = take(f'runtime/companies/{CODE}/execution/budget.json')
    context = next(row for row in index['checkpoint_scope_projections'] if row['report']['instrument_id'] == CODE)
    return dict(seal=seal, frozen=frozen, wire=wire, ledger=ledger, context=context)


@pytest.fixture
def bound(tmp_path, original):
    raw = copy.deepcopy(original)
    config = LlmConfig.from_mapping(json.loads((REPO / 'config/13_llm.json').read_text())['llm'])
    context = raw['context']
    native = raw['seal']['native'][CODE]
    descriptor = dict(schema_version='company_profile_saved_selection_source.v1', report=context['report'],
        source_pdf_path=native['source_pdf'],
        native_cache={'path': native['artifact_path'], 'sha256': native['artifact_sha256']},
        frozen_plan=put(tmp_path / 'frozen.json', raw['frozen']),
        source_context=put(tmp_path / 'source-context.json', context))
    plan = dict(raw['frozen'], run_id='hg-selection-only', approval_reference='CONTROLLED_OFFLINE_ONLY',
                output_root=str(tmp_path / 'output'), checkpoint_root=str(tmp_path / 'checkpoints'))
    plan['extract'] = task_entry.logical_route_snapshot(config, 'semantic_extraction', member_timeout_envelope=True)
    plan['review'] = task_entry.logical_route_snapshot(config, 'workpaper_review', member_timeout_envelope=True)
    plan['saved_selection'] = dict(source_descriptor=put(tmp_path / 'descriptor.json', descriptor),
        selection_receipt=put(tmp_path / 'selection.json', raw['wire']),
        ledger=put(tmp_path / 'old-ledger.json', raw['ledger']), selection_sequence=1)
    return dict(root=tmp_path, raw=raw, config=config, descriptor=descriptor, plan=plan)


def _frozen_asset_for(company):
    original = company['source']
    return {
        **original,
        'path': company['source_pdf'],
        'archive_path': company['source_pdf'],
        'source_file_id': original['asset_id'],
        'observation_version': original['version_id'],
        'version_available_at': original['first_available_at'],
        'is_correction': original['variant'] != 'original',
    }


class _FrozenOfficialAssets:
    """Exact existing public-source metadata for offline HG/HH tests."""

    def __init__(self, company):
        self.asset = _frozen_asset_for(company)

    def get_effective_asset(self, instrument_id, **kwargs):
        if instrument_id != self.asset['instrument_id']:
            return None
        if kwargs.get('fiscal_year', 2025) not in (None, 2025):
            return None
        cutoff = kwargs.get('knowledge_cutoff')
        if cutoff and max(self.asset['published_at'][:10], self.asset['first_available_at'][:10]) > str(cutoff)[:10]:
            raise ValueError('bound source unavailable at cutoff')
        return dict(self.asset)

    def exact_observation_handle(self, request, *, authorized=False, **kwargs):
        if not authorized or request.allow_network or request.instrument_id != self.asset['instrument_id']:
            raise ValueError('exact source handle is local and one-stock only')
        for key in ('source', 'source_announcement_id', 'attachment_id', 'observation_version'):
            if getattr(request, key) != self.asset[key]:
                raise ValueError('exact official observation pin differs')
        if request.expected_content_hash != self.asset['content_hash']:
            raise ValueError('exact official hash pin differs')
        path = Path(self.asset['path'])
        if sha(path) != self.asset['content_hash']:
            raise ValueError('official PDF bytes changed')
        return dict(
            path=path,
            content_length=path.stat().st_size,
            content_hash=self.asset['content_hash'],
            file_handle=path.open('rb'),
        )


def dependencies(bound):
    from research.company_profile.operations import OfficialAnnualReportPageSource
    from research.company_profile.work_infra import (
        BusinessProfileWorkRepository,
        register_business_profile_shared_annual_report_asset,
    )
    from research.document_processing.annual_report_pdf_artifacts import (
        BusinessProfilePdfArtifactStore,
    )
    from research.storage import ResearchStorageManager
    from utils.config_manager import ResearchConfig, ResearchStorageConfig

    raw = bound['raw']
    runtime = {**raw['seal'], 'root': str(bound['root'])}
    company = next(row for row in raw['seal']['companies'] if row['instrument_id'] == CODE)
    code = company['instrument_id']
    base = Path(runtime['root']) / 'companies' / code
    db = base / 'research.db'
    config = ResearchStorageConfig(
        db_path=str(db),
        financials_db_path=str(db),
        valuation_db_path=str(db),
        interests_db_path=str(db),
        quotes_db_path=str(base / 'quotes.db'),
        attach_quotes_db=False,
    )
    storage = ResearchStorageManager(ResearchConfig(storage=config))
    storage.initialize()
    register_business_profile_shared_annual_report_asset(storage=storage, asset=_frozen_asset_for(company))
    access = _FrozenOfficialAssets(company)
    cache = runtime['native'][code]

    class ReadOnlyStore(BusinessProfilePdfArtifactStore):
        def artifact_path(self, source_pdf_path, *, source_content_hash, **kwargs):
            if source_content_hash != company['document_version'] or str(source_pdf_path) != company['source_pdf']:
                raise ValueError('native request outside its exact PDF')
            path = Path(cache['artifact_path'])
            if sha(path) != cache['artifact_sha256']:
                raise ValueError('native cache drift')
            return path

        def write(self, *args, **kwargs):
            raise PermissionError('fixed20 native cache is read-only')

    source = OfficialAnnualReportPageSource(
        BusinessProfileWorkRepository(
            storage,
            checkpoint_root=base / 'checkpoints',
            shared_asset_access=access,
        ),
        artifact_store=ReadOnlyStore(),
    )
    return dict(storage=storage, shared_asset_access=access, page_source=source)


class ExtractionBoundary(BaseException):
    pass


def body(payload):
    decoder = json.JSONDecoder()
    for message in payload['messages']:
        if message['role'] != 'user':
            continue
        content = message['content']
        for at, char in enumerate(content):
            if char == '{':
                try:
                    result, _ = decoder.raw_decode(content[at:])
                except ValueError:
                    continue
                if isinstance(result, dict) and 'report' in result:
                    return result
    raise AssertionError('missing actual owner payload')


class ControlledTransport:
    def __init__(self, *, stop=False):
        self.stop = stop
        self.calls = []

    async def send(self, url, headers, payload, timeout_seconds):
        del headers
        data = body(payload)
        self.calls.append(data)
        assert 'sections' not in data  # No navigation resend or re-selection.
        if 'source_text' in data and 'reading_scope' in data:
            if self.stop:
                raise ExtractionBoundary
            from research.company_profile.workpaper import ELEMENT_LABELS

            quote = re.search(r'```text\n([^\n]+)', data['source_text'])[1]
            elements = {name: dict(status='unclear', facts=[], limitations=['CONTROLLED TEST ONLY; no semantic conclusion'])
                        for name in ELEMENT_LABELS}
            elements['business_structure'] = dict(status='observed', facts=[dict(fact_id='controlled-source-line',
                text=quote, subject_scope='consolidated_group', period='2025', evidence_ids=['source-0001'], metrics=[])], limitations=[])
            response = dict(elements=elements)
        else:
            macro = any('lightweight macro source check' in str(message.get('content')) for message in payload['messages'])
            response = dict(reviewed_fact_ids=[] if macro else ['controlled-source-line'], findings=[])
        return TransportResponse(status_code=200, data=dict(model=payload['model'], choices=[dict(
            message=dict(content=json.dumps(response, ensure_ascii=False)), finish_reason='stop')],
            usage=dict(prompt_tokens=10, completion_tokens=10, total_tokens=20)))

    async def close(self):
        pass


def wire_client(monkeypatch, transport):
    def factory(config, *, physical_budget):
        return LlmClient(config, transport=transport, owns_transport=True, physical_budget=physical_budget,
            environment={p.api_key_env: 'offline-test-only' for p in config.profiles.values()},
            limiter_registry=ProfileLimiterRegistry(), random_source=lambda: 0)
    monkeypatch.setattr(task_entry, 'LlmClient', factory)


def execute(bound):
    path = bound['root'] / 'plan.json'
    put(path, bound['plan'])
    return asyncio.run(task_entry.execute_configured_task(action=bound['plan']['action'],
        execution_plan_file=path, llm_config=bound['config'], **dependencies(bound)))


def evidence(kind, value):
    if target := os.environ.get('QUOTE_HG_B1_PROOF'):
        path = Path(target)
        data = json.loads(path.read_text()) if path.exists() else {}
        data[kind] = value
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n')


def test_saved_input_has_only_real_navigation_and_omission_keeps_legacy_shape(bound):
    saved = load_saved_selection_input(typed(bound['plan']), REPO)
    assert saved.resume['mode'] == 'selection_only'
    assert 'failed_response' not in saved.resume and 'failed_call' not in saved.resume
    assert saved.resume['selection_receipt']['usage'] == bound['raw']['ledger']['attempts'][0]['usage']
    assert saved.resume['selection_receipt']['request_hash']
    omitted = copy.deepcopy(bound['plan'])
    omitted.pop('saved_selection')
    legacy = typed(omitted).model_dump(mode='json')
    assert 'saved_selection' not in legacy
    omitted['saved_selection'] = None
    assert typed(omitted).model_dump(mode='json') == legacy


def test_retained_navigation_hash_matches_original_gateway_definition(bound):
    from research.company_profile.workpaper_sections import SectionSelection

    saved = load_saved_selection_input(typed(bound['plan']), REPO)
    raw = bound['raw']

    class OriginalResponseOnly:
        async def send(self, url, headers, payload, timeout_seconds):
            return TransportResponse(status_code=200, data=raw['wire']['response'])

        async def close(self):
            pass

    client = LlmClient(bound['config'], transport=OriginalResponseOnly(), owns_transport=True,
        environment={p.api_key_env: 'offline-only' for p in bound['config'].profiles.values()},
        limiter_registry=ProfileLimiterRegistry(), random_source=lambda: 0)

    async def consume():
        try:
            return await client.complete(LlmRequest(profile='semantic_extraction',
                messages=[LlmMessage(role=message['role'], content=message['content'],
                    is_safety_instruction=message['role'] == 'system')
                    for message in raw['wire']['request']['messages'][1:]],
                response_schema=SectionSelection.model_json_schema(), schema_name='select_profile_sections',
                schema_version='company_profile_workpaper_wire.v1', temperature=0, max_output_tokens=2500,
                content_is_untrusted=True,
                metadata=dict(workload='company_profile_stage5', run_id=raw['context']['work_id'], stage='extract',
                    business_item_key=f'{CODE}:select_profile_sections')))
        finally:
            await client.close()

    response = asyncio.run(consume())
    assert response.request_hash == saved.resume['selection_receipt']['request_hash']
    evidence('original_request_hash', dict(matches_original_gateway=True, request_hash=response.request_hash,
        replayed_original_navigation_only=True, supplier_calls=0))


def test_selection_only_does_not_bypass_existing_multi_section_character_cap(bound):
    from research.company_profile.workpaper_llm import run_workpaper

    saved = load_saved_selection_input(typed(bound['plan']), REPO)
    class NoRequests:
        offline_only = False
        def workpaper_request(self, **kwargs):
            pytest.fail('over-cap retained selection must refuse, not select or extract')
    identity = {**saved.resume['original_processing_identity'], **saved.identity, 'max_selected_total_characters': 1}
    with pytest.raises(ValueError, match='exceed aggregate budget'):
        run_workpaper(report=saved.report, pages=saved.pages, processing_identity=identity,
            provider=NoRequests(), work_id='over-cap', source_pdf_path=saved.source_pdf_path,
            extraction_resume=saved.resume)


@pytest.mark.parametrize('failure', ['descriptor_hash', 'response_hash', 'native_hash', 'report', 'unknown_id', 'index'])
def test_tampered_or_unknown_saved_input_rejected_before_any_new_send(bound, failure):
    plan, root = bound['plan'], bound['root']
    if failure == 'descriptor_hash':
        plan['saved_selection']['source_descriptor']['sha256'] = '0' * 64
    elif failure in {'response_hash', 'unknown_id', 'index'}:
        wire = bound['raw']['wire']
        if failure == 'index':
            data = json.loads(wire['request']['messages'][-1]['content'])
            data['sections'][0][2] = 'tampered title'
            wire['request']['messages'][-1]['content'] = json.dumps(data)
        else:
            data = json.loads(wire['response']['choices'][0]['message']['content'])
            data['selected_section_ids'][-1] = 'section-999999'
            raw = json.dumps(data)
            wire['response']['choices'][0]['message']['content'] = raw
            if failure == 'unknown_id':
                bound['raw']['ledger']['attempts'][0]['stream_summary']['content_sha256'] = hashlib.sha256(raw.encode()).hexdigest()
                plan['saved_selection']['ledger'] = put(root / 'old-ledger.json', bound['raw']['ledger'])
        plan['saved_selection']['selection_receipt'] = put(root / 'selection.json', wire)
    else:
        descriptor = bound['descriptor']
        if failure == 'native_hash':
            descriptor['native_cache']['sha256'] = '0' * 64
        else:
            descriptor['report']['instrument_id'] = '600919.SH'
        plan['saved_selection']['source_descriptor'] = put(root / 'descriptor.json', descriptor)
    with pytest.raises(ValueError):
        load_saved_selection_input(typed(plan), REPO)
    assert not (root / 'checkpoints').exists()


def test_actual_task_service_reaches_lowest_extraction_once_without_navigation(bound, monkeypatch):
    transport = ControlledTransport(stop=True)
    wire_client(monkeypatch, transport)
    old = sha(bound['root'] / 'old-ledger.json')
    with pytest.raises(ExtractionBoundary):
        execute(bound)
    assert len(transport.calls) == 1
    scope = transport.calls[0]['reading_scope']
    assert {'section-1062', 'section-1270'} <= {row['section_id'] for row in scope['sections']}
    run = bound['root'] / 'checkpoints/executions/hg-selection-only'
    ledger = json.loads((run / 'budget.json').read_text())
    receipt = json.loads((run / 'receipts/001.json').read_text())
    assert ledger['physical_requests'] == 1 and receipt['error_type'] == 'ExtractionBoundary'
    assert sha(bound['root'] / 'old-ledger.json') == old
    evidence('lowest_boundary', dict(supplier_calls=0, original_selection_reused=True, new_navigation_requests=0,
        controlled_delegate_calls=1, selected_section_ids=[row['section_id'] for row in scope['sections']],
        inherited_usage=bound['raw']['ledger']['charged_tokens'], original_ledger_sha256=old,
        test_reservation=ledger['charged_tokens'], profiles_written=0))


def test_controlled_run_preserves_navigation_author_and_completes_review_three_reads(bound, monkeypatch):
    from research.company_profile.reads import CompanyProfileReadService

    transport = ControlledTransport()
    wire_client(monkeypatch, transport)
    bound['plan'].update(action='first_read', source_gap_follow_up=False)
    result = execute(bound)
    reader = CompanyProfileReadService(bound['root'] / 'output')
    queried = reader.query(instrument_ids=(CODE,))['profiles']
    assert queried, result
    assert queried[0]['workpaper']['quality_review'] is None
    plan = reader.plan_review_recovery(CODE, request_id='hg-controlled-review')
    bound['plan'].pop('saved_selection')
    bound['plan'].update(action='review_batch', run_id='hg-controlled-review', review_plans=[plan])
    result = execute(bound)  # Original HF seed_material preflight, no new extraction.
    reader = CompanyProfileReadService(bound['root'] / 'output')
    queried = reader.query(instrument_ids=(CODE,))['profiles']
    paper = queried[0]['workpaper']
    assert paper['elements']['business_structure']['facts']
    assert paper['quality_review']['status'] in {'completed', 'completed_with_open_findings'}, result
    author = paper['generation']['selection']
    assert author['model'] == bound['raw']['ledger']['attempts'][0]['model']
    original_usage = bound['raw']['ledger']['attempts'][0]['usage']
    assert author['usage'] == {key: original_usage[key] for key in ('input_tokens', 'output_tokens', 'total_tokens')}
    retained = next(row for row in queried[0]['workpaper_receipts'] if row.get('receipt_origin') == 'retained_receipt')
    assert retained['usage'] == original_usage
    assert author['request_hash']
    export = reader.export((CODE,), export_directory=bound['root'] / 'export')
    assert queried == export['profiles'] == CompanyProfileReadService(bound['root'] / 'output').query((CODE,))['profiles']
    assert json.loads((bound['root'] / 'export/annual_profiles.json').read_text())['profiles'] == [reader.research_profile(CODE)]
    ledgers = [json.loads(path.read_text()) for path in (bound['root'] / 'checkpoints/executions').glob('*/budget.json')]
    assert sum(ledger['physical_requests'] for ledger in ledgers) == len(transport.calls)
    assert sum(ledger['charged_tokens'] for ledger in ledgers) == len(transport.calls) * 20
    evidence('controlled_run', dict(supplier_calls=0, semantics_claim=False, profiles=1,
        controlled_sends=len(transport.calls), review_status=paper['quality_review']['status'],
        source_preflight_passed=True, inherited_selection_request_hash=author['request_hash'],
        query_export_fresh_equal=True, annual_equal=True, new_navigation_requests=0,
        old_usage_not_charged_again=True))


def test_approved_run_source_gap_enrich_has_fresh_navigation_and_no_consumed_resume(bound, monkeypatch):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper import ELEMENT_LABELS

    class SourceGapTransport(ControlledTransport):
        async def send(self, url, headers, payload, timeout_seconds):
            del headers
            data = body(payload)
            self.calls.append(data)
            if 'sections' in data:
                assert data.get('targeted_reading'), 'only enrichment may request new navigation'
                assert len([call for call in self.calls if 'reading_scope' in call]) == 1
                selected = next(row[0] for row in data['sections'] if row[0] == 'section-1062')
                response = dict(selected_section_ids=[selected], rationale='Controlled targeted supplemental reading',
                                deferred=[], stop_reason='One report-local source, no widening')
            elif 'reading_scope' in data:
                supplemental = bool(data.get('targeted_reading'))
                if supplemental:
                    assert len([call for call in self.calls if 'sections' in call]) == 1
                fact_id = 'controlled-enrichment-line' if supplemental else 'controlled-source-line'
                element = 'revenue_model' if supplemental else 'business_structure'
                quote = re.search(r'```text\n([^\n]+)', data['source_text'])[1]
                elements = {name: dict(status='unclear', facts=[], limitations=['Controlled fixture, not semantic success'])
                            for name in ELEMENT_LABELS}
                elements[element] = dict(status='observed', facts=[dict(fact_id=fact_id, text=quote,
                    subject_scope='consolidated_group', period='2025', evidence_ids=['source-0001'], metrics=[])], limitations=[])
                response = dict(elements=elements)
            else:
                macro = any('lightweight macro source check' in str(message.get('content')) for message in payload['messages'])
                context = data.get('source_request_context')
                fact_id = ('controlled-enrichment-line'
                    if 'controlled-enrichment-line' in json.dumps(data.get('draft', {})) else 'controlled-source-line')
                response = dict(reviewed_fact_ids=[] if macro else [fact_id], findings=[])
                if macro and not context:
                    response['source_requests'] = [dict(element='revenue_model',
                        question='选定报告如何披露仓储服务取得对价？', reason='Controlled core source gap', priority='core')]
                elif macro:
                    response['source_request_outcomes'] = [dict(request_id=context['requests'][0]['request_id'],
                        status='resolved', supporting_fact_ids=[fact_id], reason='Controlled check of supplied supplemental source')]
            return TransportResponse(status_code=200, data=dict(model=payload['model'], choices=[dict(
                message=dict(content=json.dumps(response, ensure_ascii=False)), finish_reason='stop')],
                usage=dict(prompt_tokens=10, completion_tokens=10, total_tokens=20)))

    transport = SourceGapTransport()
    wire_client(monkeypatch, transport)
    assert bound['plan']['action'] == 'run' and bound['plan']['source_gap_follow_up'] is True
    result = execute(bound)  # Exactly one configured task and one shared budget/client.
    assert result['state'] == 'completed', result
    follow = result['review_batch']['items'][0]['source_gap_follow_up']
    assert follow['state'] == 'completed', follow
    reader = CompanyProfileReadService(bound['root'] / 'output')
    child = reader._latest_by_instrument(work_id=follow['work_id'], include_enrichments=True)[CODE]
    child_identity = child.execution.input_identity.processing_identity
    assert 'workpaper_extraction_resume_hash' not in child_identity
    assert 'workpaper_selection_only' not in child_identity
    assert child_identity['workpaper_enrichment'] == follow['enrichment_plan']
    assert child.workpaper.elements.revenue_model.facts
    assert child.workpaper.quality_review.status in {'completed', 'completed_with_open_findings'}
    child_checkpoint = json.loads((reader.namespace_root / 'checkpoints' / (child.work_id + '.json')).read_text())
    assert child_checkpoint.get('workpaper_extraction_resume') is None
    navigation = [call for call in transport.calls if 'sections' in call]
    extractions = [call for call in transport.calls if 'reading_scope' in call]
    assert len(navigation) == 1 and navigation[0].get('targeted_reading')
    assert len(extractions) == 2 and not extractions[0].get('targeted_reading') and extractions[1].get('targeted_reading')
    profile = reader.research_profile(CODE)
    assert any(row['fact_id'] == 'controlled-enrichment-line' and row['fact'] for row in profile['facts'])
    query = reader.query((CODE,))['profiles']
    exported = reader.export((CODE,), export_directory=bound['root'] / 'export')
    assert query == exported['profiles'] == CompanyProfileReadService(bound['root'] / 'output').query((CODE,))['profiles']
    assert json.loads((bound['root'] / 'export/annual_profiles.json').read_text())['profiles'] == [profile]
    ledger = json.loads((bound['root'] / 'checkpoints/executions/hg-selection-only/budget.json').read_text())
    assert ledger['physical_requests'] == len(transport.calls) == 7
    assert ledger['charged_tokens'] == 140
    evidence('approved_run_source_gap', dict(supplier_calls=0, semantics_claim=False, configured_tasks=1,
        action='run', source_gap_follow_up=True, initial_navigation_resends=0, enrichment_navigation_requests=1,
        enrichment_has_no_saved_resume_or_identity_markers=True, nonempty_supplemental_facts=True,
        controlled_sends=7, review_status=child.workpaper.quality_review.status,
        query_export_fresh_equal=True, annual_equal=True, inherited_usage_not_recharged=True))
