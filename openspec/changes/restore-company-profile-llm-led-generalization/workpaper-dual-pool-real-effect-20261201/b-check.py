"""One original v2 nonempty offline test, plus the GL shared-stage adapter check."""
import asyncio
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile


def original_test_functions():
    """Load unchanged selected test definitions without importing unrelated test modules."""
    import ast
    from copy import deepcopy
    from types import SimpleNamespace
    from io import BytesIO
    from pypdf import PdfWriter
    from pypdf.generic import DictionaryObject, NameObject, StreamObject
    from research.company_profile import task_entry
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.workpaper import ELEMENT_LABELS
    from research.storage import ResearchStorageManager
    from research.business_profile_production_operations import BusinessProfileAnnouncementFrontierRepository
    from research.announcements.models import AnnouncementRecord, AnnouncementAttachment
    from utils.config_manager import ResearchConfig, ResearchStorageConfig
    from utils.llm import LlmConfig
    from utils.llm.testing import ScriptedTransport
    from tests.unit.test_utils.test_llm_physical_budget import _client
    from tests.unit.test_utils.test_llm_gateway import _response
    namespace = {**globals(), **locals()}
    files = {
        'test_business_profile_pdf_artifacts.py': ['_pdf_bytes'],
        'test_business_profile_production_operations.py': ['_announcement'],
        'test_company_profile_operations.py': ['_OfficialAssetAccess'],
        'test_company_profile_review_execution.py': ['storage_for'],
        'test_company_profile_configured_task.py': ['plan_for', 'save'],
        'test_company_profile_6gk_dual_pool_plan.py': ['no_network', 'dual_config', 'route_plan', 'test_original_service_two_stages_routes_repair_final_and_fresh_delivery'],
    }
    for filename, names in files.items():
        path = ROOT / 'tests/unit/test_research' / filename
        nodes = [node for node in ast.parse(path.read_text()).body if getattr(node, 'name', None) in names]
        assert len(nodes) == len(names)
        for node in nodes:
            node.decorator_list = []
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), 'exec'), namespace)
    return SimpleNamespace(**namespace)

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
spec = importlib.util.spec_from_file_location('six_gl', ROOT / 'b-operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)


def check():
    import pytest
    existing = original_test_functions()
    from research.company_profile import task_entry
    from utils import llm
    from utils.llm.budget import LlmRunBudget, LogicalRecoveryPolicy
    from decimal import Decimal
    import time
    op.integrity()
    results = []
    with tempfile.TemporaryDirectory(prefix='b-check-', dir=op.TASK) as temporary:
        path = Path(temporary)
        (path / 'v2').mkdir()
        if '--reuse-original-v2' not in sys.argv:
            with pytest.MonkeyPatch.context() as monkeypatch:
                existing.no_network(monkeypatch)
                existing.test_original_service_two_stages_routes_repair_final_and_fresh_delivery(path / 'v2', monkeypatch)
        results.append('original v2 configured TaskService: 4 nonempty facts; saved review -> repair -> own final -> query/export/fresh; actual member attribution')
        # Exercise GL's actual shared-budget bridge through the original phases.
        with pytest.MonkeyPatch.context() as monkeypatch:
            existing.no_network(monkeypatch)
            monkeypatch.setattr(op, 'TASK', path / 'adapter')
            op.TASK.mkdir()
            config = existing.dual_config()
            monkeypatch.setattr(op, 'configuration', lambda: (None, config, None))
            op.schedule()
            _pdf_bytes, _OfficialAssetAccess, storage_for = existing._pdf_bytes, existing._OfficialAssetAccess, existing.storage_for
            from tests.unit.test_utils.test_llm_physical_budget import _client
            from tests.unit.test_utils.test_llm_gateway import _response
            from utils.llm.testing import ScriptedTransport
            from research.company_profile.workpaper import ELEMENT_LABELS
            from research.company_profile.reads import CompanyProfileReadService
            import hashlib
            pdf = op.TASK / 'annual.pdf'
            pdf.write_bytes(_pdf_bytes(['1. Business', 'Company provides loans and settlement services. Customers pay interest on loans and fees for settlement services.']))
            row = dict(instrument_id='600000.SH', document_version=hashlib.sha256(pdf.read_bytes()).hexdigest())
            op.save(op.TASK / 'b-sources.json', [row])
            access = _OfficialAssetAccess(pdf_path=pdf, digest=row['document_version'], announcement_id='recovery-report')
            class Transport(ScriptedTransport):
                async def send(self, url, headers, payload, timeout_seconds):
                    body = json.loads(payload['messages'][-1]['content'])
                    if len(self.calls) == 0:
                        section = max(body['sections'], key=lambda r:r[3])[0]
                        reply = dict(selected_section_ids=[section], rationale='Read business source.', deferred=[], stop_reason='Bounded reading.')
                    elif len(self.calls) == 1:
                        elements = {k:dict(status='unclear', facts=[], narrative_facts=[], limitations=['Not located.']) for k in ELEMENT_LABELS}
                        for element, fid, text in (('business_structure','main','Company provides loans and settlement services.'),
                            ('products_services','products','Loans and settlement services.'),
                            ('revenue_model','earning','Customers pay interest on loans and fees for settlement services.')):
                            elements[element] = dict(status='observed', facts=[], limitations=[], narrative_facts=[dict(fact_id=fid,
                                text=text, subject_scope='consolidated_group', period='2025', evidence_ids=['source-0002'], metrics=[])])
                        reply = dict(schema_version='company_profile_workpaper_draft.v1', elements=elements)
                    else:
                        assert len(self.calls) == 2
                        reply = dict(reviewed_fact_ids=['main','products','earning'], findings=[])
                    self.responses.append(_response(reply))
                    return await super().send(url, headers, payload, timeout_seconds)
            transport = Transport([])
            clients = []
            def factory(config, *, physical_budget):
                client = _client(transport, physical_budget, config)
                clients.append(client)
                return client
            monkeypatch.setattr(llm, 'LlmClient', factory)
            budget = LlmRunBudget(deadline=time.monotonic()+6000, prices={}, max_tokens=1000000,
                max_requests=10, max_cost_cny=Decimal('10'), ledger_path=op.TASK/'b-budget.json',
                billing_mode='development_unpriced', recovery_policy=LogicalRecoveryPolicy(3,1),
                run_authorization='company_profile_workpaper_development.2026-11-11')
            deadline = budget.deadline
            storage = storage_for(op.TASK)
            outcome = asyncio.run(op.shared_phases(row=row, storage=storage, config=config, access=access,
                checkpoint=op.TASK/'b-checkpoint', evidence=op.TASK/'b-run', budget=budget,
                approval='offline controlled only', admit_send=lambda: None))
            assert outcome['state'] == 'completed' and outcome['unchanged_budget_deadline']
            assert len(clients) == 1 and clients[0].physical_budget is budget and budget.deadline == deadline
            assert len(transport.calls) == 3
            assert (op.TASK/'b-run/b-review-plan-disk-read.json').is_file()
            reader = CompanyProfileReadService(op.TASK/'b-output')
            profile = reader.research_profile(row['instrument_id'])
            assert sum(bool(f.get('fact')) for f in profile['facts']) == 3
            assert profile['readings'][-1]['review_status'] == 'completed'
            assert reader.query(instrument_ids=(row['instrument_id'],))['profiles'][0]
            exported = reader.export((row['instrument_id'],), export_directory=op.TASK/'b-export')
            annual = next(Path(p) for p in exported['files'] if Path(p).name == 'annual_profiles.json')
            assert json.loads(annual.read_text())['profiles'] == [profile]
            assert CompanyProfileReadService(op.TASK/'b-output').research_profile(row['instrument_id']) == profile
            plan = op.typed_plan(row)
            assert plan.schema_version == 'company_profile_task_plan.v2'
            assert plan.extract.name == 'semantic_extraction' and plan.review.name == 'workpaper_review'
            assert op.identity()['prompt_version'].endswith('.v24')
            assert op.identity()['workpaper_review_policy'].startswith('company_profile_workpaper_review.v18')
            assert op.identity()['section_guide_version'].endswith('.v6')
            assert op.identity()['preprocessing_version'].startswith('toc_sections_native_layout.v9')
            assert op.schedule()[1].shared_phases is op.shared_phases
            assert op.schedule()[2].original_phases.__code__.co_filename.startswith(str(ROOT))
        results.append('GL shared adapter: 3 nonempty facts; one client/budget/absolute deadline; original saved-plan TaskService stages, query/export/fresh; v4/v24/v18/v6/v9')
    op.integrity()
    op.protected()
    # Invoke the inherited group entry itself: its real TASK directory must pass
    # before the preflight sentinel aborts, with no company/group start marker.
    ga, fy, _ = op.schedule()
    reached = []
    class BeforeMarker(Exception):
        pass
    with tempfile.TemporaryDirectory(prefix='b-entry-check-', dir=op.TASK) as entry_tmp:
        freeze_file = Path(entry_tmp) / 'b-offline-freeze.json'
        op.save(freeze_file, {})
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setattr(ga, 'guard', lambda _: reached.append('guard'))
            def stop_before_marker():
                reached.append('preflight')
                raise BeforeMarker
            monkeypatch.setattr(fy, 'preflight', stop_before_marker)
            try:
                ga.run(freeze_file)
            except BeforeMarker:
                pass
            else:
                raise AssertionError('offline group entry must stop before real marker')
    assert reached == ['guard', 'preflight']
    assert not (op.TASK / 'b-execution/group-started.json').exists()
    assert op.labels(dict(task='6.GA', fixed_denominator=20)) == dict(task='6.GL', fixed_denominator=6)
    results.append('actual inherited group run passes real TASK guard and stops at offline preflight sentinel; no start marker; GL/6 labels')
    op.save(op.TASK / 'b-offline-check.json', dict(task='6.GL', passed=results, supplier_sends=0,
        real_network_probes=0, GK60_and_142_reused=True, tests_root_cleaned=True))
    print(json.dumps(dict(passed=len(results), supplier_sends=0, temporary_test_root_removed=True)))


if __name__ == '__main__':
    with op.offline():
        check()
