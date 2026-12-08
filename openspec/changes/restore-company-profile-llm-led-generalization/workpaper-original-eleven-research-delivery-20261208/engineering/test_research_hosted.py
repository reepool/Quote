"""HG direct dispatch checks and actual saved-material lowest-transport capture.

No semantic responses. Development authority exists only in disposable capture
fixtures, never the planned seal. No host/subprocess/network may start.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import prepare_research as prep
from prepare_research import HERE, HC, REPO, read, run, sha

TMP = Path(os.environ['HG_B2_TMP']).resolve(strict=True)
PLANNED = Path(os.environ['HG_PLANNED_ROOT']).resolve(strict=True)
PROOF = {}


def audit(event, args):
    if (event in {'socket.getaddrinfo', 'socket.connect', 'socket.connect_ex', 'socket.sendto',
                  'subprocess.Popen', 'os.system', 'os.posix_spawn'}
        or (event == 'socket.__new__' and args[1] != 1)):  # Allow asyncio's local AF_UNIX self-pipe only.
        raise PermissionError('HG test forbids network/process/host start')
    if event == 'open' and isinstance(args[0], (str, bytes, os.PathLike)):
        if any(c in (args[1] or '') for c in 'wax+') or (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            if not Path(args[0]).resolve().is_relative_to(TMP):
                raise PermissionError('HG controlled test writes only its disposable root')
    if event == 'sqlite3.connect' and not Path(args[0]).resolve().is_relative_to(TMP):
        raise PermissionError('HG cannot open original or production DB')


sys.addaudithook(audit)
prep.bootstrap(TMP)
from research.company_profile import task_entry
from research.company_profile.reads import CompanyProfileReadService
from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
from utils.llm.client import LlmClient
from utils.llm.models import LlmConfig


class ResearchHosted(unittest.TestCase):
    def setUp(self):
        self.case = Path(tempfile.mkdtemp(prefix='hg-case-', dir=TMP))
        self.addCleanup(shutil.rmtree, self.case)

    def put(self, path, data):
        path = self.case/path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data, ensure_ascii=False))
        path.chmod(0o600)
        return path

    def test_scope_stop_rules_and_budget_compatibility(self):
        a = dict(success=False, failure_key='one')
        b = dict(success=False, failure_key='two')
        self.assertEqual(run.should_stop([a,b],9), 'necessary_core_best_case_below_95_percent')
        self.assertIsNone(run.should_stop([a,b],9,research=True))
        self.assertEqual(run.should_stop([a,a],9,research=True), 'two_consecutive_same_technical_root_failures')
        self.assertEqual(run.group_budget(run.RESEARCH_SCOPE), dict(companies=11,tokens=165000000,
            physical_requests=385,recoveries=88,seconds=108600,max_in_flight=2,
            successor_paid_entries=0,priced_portion_cny='110',unpriced_total='unknown'))
        self.assertEqual(run.group_budget(run.REPAIR_SCOPE)['seconds'],180600)
        self.assertEqual(run.group_budget('ordinary_first_run_only')['companies'],20)

    def fake_dispatch(self, *, same_root=False, unknown=False, stopped=False, expired=False):
        actual = run.hb(); test = self; calls=[]; clock=[0.0]
        frozen=dict(order=run.RESEARCH_ORDER, scope=run.RESEARCH_SCOPE,
                    host_root=str(self.case/'hosts'),app=str(REPO))
        if stopped:self.put('STOP_DISPATCH',dict(reason='A'))
        class Host:
            _write_once=staticmethod(actual._write_once)
            def start(self,path,command,**kwargs):
                calls.append(path.name)
                i=run.RESEARCH_ORDER.index(path.name)
                test.put('companies/'+path.name+'/business-terminal.json',dict(
                    instrument_id=path.name,success=i>=2,failure_key='same' if same_root else str(i),
                    physical_requests=1,conservative_tokens=100))
                return dict(submission=dict(state='submitted'))
            def status(self,path):
                return dict(state='terminal',result='unknown' if unknown else 'normal')
        def tick():
            if expired:clock[0]=108600-18000-179
        with patch.object(run,'hb',return_value=Host()),patch.object(run,'verify',return_value=frozen), \
             patch.object(run.time,'monotonic',side_effect=lambda:clock[0]),patch.object(run.time,'sleep',side_effect=lambda _:tick()):
            return run._dispatch(self.case,frozen),calls

    def test_different_failures_do_not_inherit_formal_95_stop(self):
        result,calls=self.fake_dispatch()
        self.assertEqual(calls,run.RESEARCH_ORDER)
        self.assertIsNone(result['stop_reason'])
        self.assertEqual(result['fixed_denominator'],11)
        self.assertEqual(read(self.case/'group-start.json')['business_seconds'],108600)

    def test_same_root_stops_and_drains(self):
        result,calls=self.fake_dispatch(same_root=True)
        self.assertEqual(calls,run.RESEARCH_ORDER[:2])
        self.assertEqual(result['stop_reason'],'two_consecutive_same_technical_root_failures')
        self.assertEqual(len(result['results']),2)

    def test_unknown_stops_and_keeps_reservations(self):
        result,calls=self.fake_dispatch(unknown=True)
        self.assertEqual(calls,run.RESEARCH_ORDER[:2])
        self.assertEqual(result['stop_reason'],'host_terminal_unknown')
        self.assertEqual(result['terminal_unknown_reserved']['tokens'],30000000)

    def test_no_full_company_window_stops(self):
        result,calls=self.fake_dispatch(expired=True)
        self.assertEqual(calls,run.RESEARCH_ORDER[:2])
        self.assertEqual(result['stop_reason'],'no_remaining_full_company_window')

    def test_explicit_stop_starts_nothing(self):
        result,calls=self.fake_dispatch(stopped=True)
        self.assertEqual(calls,[])
        self.assertEqual(result['stop_reason'],'explicit_stop_dispatch')

    def test_all_eleven_planned_roles_and_no_authority(self):
        from research.company_profile.task_entry import CompanyProfileTaskPlan
        for code in run.RESEARCH_ORDER:
            p=CompanyProfileTaskPlan.model_validate_json((HERE/'plans'/f'{code}.planned.json').read_text())
            self.assertEqual(p.authorization_status,'planned')
            self.assertFalse(p.approval_reference)
            self.assertEqual(p.action,'review_batch' if code=='600919.SH' else 'run')
            self.assertEqual(bool(p.saved_selection),code=='600787.SH')
            self.assertEqual(bool(p.review_plans),code=='600919.SH')
        self.assertFalse((PLANNED/'approval.json').exists())

    def capture(self, code, purpose):
        config=LlmConfig.from_mapping(read(REPO/'config/13_llm.json')['llm'])
        frozen=dict(app=str(REPO),files={str(run.ENGINEERING_REL/'hosted_run.py'):sha(REPO/run.ENGINEERING_REL/'hosted_run.py')},
            source_bindings={str(HC/'reference-freeze.json'):sha(HC/'reference-freeze.json')},
            order=run.RESEARCH_ORDER,companies=read(HERE/'cohort.json')['companies'],
            native=read(HERE/'cache-index.json')['assets'],scope=run.RESEARCH_SCOPE,plans={})
        for c in run.RESEARCH_ORDER:
            p=read(HERE/'plans'/f'{c}.planned.json')
            p.update(output_root=str(self.case/'companies'/c/'output'),
                     checkpoint_root=str(self.case/'companies'/c/'checkpoints'))
            path=self.put('planned/'+c+'.json',p)
            frozen['plans'][c]=dict(path=str(path),sha256=sha(path))
        self.put('seal.json',frozen)
        refs=read(HC/'reference-freeze.json')['references']
        freeze=self.put('a-final-freeze.json',dict(seal_sha256=sha(self.case/'seal.json'),
            company_count=11,core_conditions=33,human_references_excluded_from_model=True,
            reference_files={str(REPO/refs[c]['path']):refs[c]['sha256'] for c in run.RESEARCH_ORDER}))
        self.put('approval.json',dict(authorization_status='authorized',
            approval_reference='CONTROLLED_CAPTURE_ONLY_DEVELOPMENT_NOT_HUMAN',development_only=True,
            scope=run.RESEARCH_SCOPE,order=run.RESEARCH_ORDER,budget=run.group_budget(run.RESEARCH_SCOPE),
            seal_sha256=sha(self.case/'seal.json'),a_final_freeze_sha256=sha(freeze)))
        self.put('group-start.json',dict(deadline_monotonic=time.monotonic()+108600))
        plan=read(frozen['plans'][code]['path'])
        plan.update(authorization_status='authorized',approval_reference='CONTROLLED_CAPTURE_ONLY_DEVELOPMENT_NOT_HUMAN')
        path=self.put('CONTROLLED_CAPTURE_ONLY.json',plan)
        company=next(c for c in frozen['companies'] if c['instrument_id']==code)
        company={**company,'expected_wire_report':run.expected_wire_report(company)}
        if code=='600919.SH':
            source=next((PLANNED/'companies'/code/'output/company_profile_common_core.v1').glob('*.json'))
            CompanyProfileResearchWriter(Path(plan['output_root'])).persist(CompanyProfileRuntimeRecordV3.model_validate_json(source.read_text()))
        deps=prep.bootstrap(TMP).dependencies({**frozen,'root':str(self.case)},company,initialize=True)
        purposes=[];captured=[]
        class CaptureStop(BaseException):
            pass
        class Delegate:
            async def send(self,url,headers,payload,timeout_seconds):
                captured.append(dict(host=__import__('urllib.parse',fromlist=['urlsplit']).urlsplit(url).hostname,
                                     model=payload.get('model'),reasoning_effort=payload.get('reasoning_effort')))
                raise CaptureStop('zero HTTP; no model response')
            async def close(self):pass
        original_init=LlmClient.__init__
        def injected(client,cfg,**kwargs):
            original_init(client,cfg,transport=Delegate(),environment={p.api_key_env:'CONTROLLED_NOT_A_REAL_KEY'
                for p in config.profiles.values() if p.api_key_env},**kwargs)
        original_request=task_entry._PlanProvider.workpaper_request
        def observed(provider,**kwargs):
            purposes.append(kwargs['purpose'])
            return original_request(provider,**kwargs)
        with patch.object(LlmClient,'__init__',injected), \
             patch.object(task_entry._PlanProvider,'workpaper_request',observed), \
             patch.object(task_entry._TaskReceiptTransport,'send',run.send_guard(self.case,company,run.HOSTS,task_entry._TaskReceiptTransport.send)):
            with self.assertRaises(CaptureStop):
                asyncio.run(task_entry.execute_configured_task(action=plan['action'],execution_plan_file=path,llm_config=config,**deps))
        self.assertEqual(purposes,[purpose])
        self.assertEqual(len(captured),1)
        ledger=read(Path(plan['checkpoint_root'])/'executions'/plan['run_id']/'budget.json')
        self.assertEqual(ledger['physical_requests'],1)
        receipts=list((Path(plan['checkpoint_root'])/'executions'/plan['run_id']/'receipts').glob('*.json'))
        self.assertEqual(len(receipts),1)
        self.assertNotIn('response',read(receipts[0]))
        if code=='600919.SH':
            reader=CompanyProfileReadService(Path(plan['output_root']))
            query=reader.query((code,))['profiles']
            exported=reader.export((code,),self.case/'readback')
            self.assertEqual(query,exported['profiles'])
            self.assertEqual(query,CompanyProfileReadService(Path(plan['output_root'])).query((code,))['profiles'])
        PROOF[code]=dict(actual_first_purpose=purpose,captured=captured,physical_reserved=1,
                        HTTP=0,model_responses=0,retained_JS_readback=code=='600919.SH')

    def test_actual_saved_selection_first_send_is_extraction(self):
        self.capture('600787.SH','extract_profile_workpaper')

    def test_actual_saved_JS_first_send_is_source_review(self):
        self.capture('600919.SH','review_profile_workpaper')

    def test_one_fresh_report_first_send_is_selection(self):
        self.capture('002797.SZ','select_profile_sections')


if __name__=='__main__':
    result=unittest.main(verbosity=2,exit=False).result
    logging.shutdown()
    print(json.dumps(dict(PROOF,tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),
                          successful=result.wasSuccessful(),network_or_host_starts=0),ensure_ascii=False))
    sys.exit(0 if result.wasSuccessful() else 1)
