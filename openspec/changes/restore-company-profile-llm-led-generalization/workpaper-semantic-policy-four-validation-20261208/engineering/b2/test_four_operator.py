"""HI operator envelopes/status only; no model/host start or long semantic mocks.

One real saved HG enrichment lineage tests original ReadService/export grammar.
All test writes stay in HI_B2_TMP; no actual authority file is created.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import prepare_four as prep
from prepare_four import HERE, REPO, read, run, sha

TMP=Path(os.environ['HI_B2_TMP']).resolve(strict=True)


def audit(event,args):
    if event in {'socket.getaddrinfo','socket.connect','socket.connect_ex','socket.sendto',
                 'subprocess.Popen','os.system','os.posix_spawn','sqlite3.connect'}:
        raise PermissionError('HI unit proof has no network/process/DB/host')
    if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
        if any(c in (args[1] or '') for c in 'wax+') or (args[2] or 0)&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
            if not Path(args[0]).resolve().is_relative_to(TMP):
                raise PermissionError('HI proof writes only its disposable root')


sys.addaudithook(audit)
prep.bootstrap(TMP)
PROOF={}


class FourOperator(unittest.TestCase):
    def setUp(self):
        self.root=Path(tempfile.mkdtemp(prefix='hi-case-',dir=TMP))
        self.addCleanup(shutil.rmtree,self.root)

    def put(self,path,value):
        path=self.root/path;path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(value,ensure_ascii=False));return path

    def frozen(self):
        f=dict(app=str(REPO),files={},native={},source_bindings={},scope=run.SEMANTIC_SCOPE,
               order=list(run.SEMANTIC_ACTIONS),plans={},reference_files={})
        for code in f['order']:
            p=self.put('planned/'+code+'.json',read(HERE/'plans'/f'{code}.planned.json'))
            f['plans'][code]=dict(path=str(p),sha256=sha(p))
        self.put('seal.json',f);return f

    def test_four_actions_policy_and_budget_defaults(self):
        for code,action in run.SEMANTIC_ACTIONS.items():
            p=read(HERE/'plans'/f'{code}.planned.json');run.semantic_plan(code,p)
            self.assertEqual(p['action'],action)
            for key,value in (('workpaper_semantic_boundary_policy',None),('action','run'),('source_gap_follow_up',True)):
                bad=dict(p,**{key:value})
                with self.assertRaises(ValueError):run.semantic_plan(code,bad)
        self.assertEqual(run.group_budget(run.SEMANTIC_SCOPE),dict(companies=4,tokens=60000000,
            physical_requests=140,recoveries=32,seconds=36600,max_in_flight=2,successor_paid_entries=0,
            priced_portion_cny='40',unpriced_total='unknown'))
        self.assertEqual(run.group_budget(run.RESEARCH_SCOPE)['seconds'],108600)
        self.assertEqual(run.group_budget(run.REPAIR_SCOPE)['seconds'],180600)
        self.assertEqual(run.group_budget(None)['companies'],20)

    def test_wrong_plan_hash_missing_policy_and_scope(self):
        f=self.frozen();run.verify(self.root,authority=False)
        code=f['order'][0];path=Path(f['plans'][code]['path']);original=path.read_text()
        path.write_text(original+' ')
        with self.assertRaisesRegex(ValueError,'planned identity drift'):run.verify(self.root,authority=False)
        bad=json.loads(original);bad.pop('workpaper_semantic_boundary_policy')
        path.write_text(json.dumps(bad));f['plans'][code]['sha256']=sha(path);self.put('seal.json',f)
        with self.assertRaisesRegex(ValueError,'HI requires'):run.verify(self.root,authority=False)
        f=self.frozen();f['order'].reverse();self.put('seal.json',f)
        with self.assertRaisesRegex(ValueError,'scope drift'):run.verify(self.root,authority=False)

    def test_scope_authority_contract_memory_only_and_no_actual_authority(self):
        f=self.frozen()
        with patch.object(run,'hb') as host:
            with self.assertRaises(FileNotFoundError):run.start(self.root)
            host.assert_not_called()
        digest='a'*64
        for r in f['plans'].values():r['sha256']=digest
        f['reference_files']={'CONTROLLED_CRITERIA':digest}
        approval=dict(authorization_status='authorized',approval_reference='MEMORY_ONLY_NOT_HUMAN',
            scope=run.SEMANTIC_SCOPE,order=f['order'],budget=run.group_budget(run.SEMANTIC_SCOPE),
            seal_sha256=digest,a_final_freeze_sha256=digest)
        freeze=dict(seal_sha256=digest,control_count=12,company_count=4,
            human_references_excluded_from_model=True,reference_files=f['reference_files'])
        def memory(path):
            name=Path(path).name
            return {'seal.json':f,'approval.json':approval,'a-final-freeze.json':freeze}.get(name) or read(path)
        with patch.object(run,'read',side_effect=memory),patch.object(run,'sha',return_value=digest):
            self.assertEqual(run.verify(self.root)['dispatch_scope'],run.SEMANTIC_SCOPE)
            approval['scope']=run.RESEARCH_SCOPE
            with self.assertRaises(ValueError):run.verify(self.root)
        self.assertFalse((self.root/'approval.json').exists())

    def test_duplicate_start_is_one_finite_submission(self):
        f=dict(scope=run.SEMANTIC_SCOPE,dispatch_scope=run.SEMANTIC_SCOPE,
               app=str(REPO),host_root=str(self.root/'host'))
        host=SimpleNamespace(start=__import__('unittest.mock',fromlist=['Mock']).Mock(return_value={'test_only':True}))
        with patch.object(run,'verify',return_value=f),patch.object(run,'hb',return_value=host):
            run.start(self.root)
            with self.assertRaises(FileExistsError):run.start(self.root)
        self.assertEqual(host.start.call_count,1)
        self.assertEqual(host.start.call_args.kwargs['business_window_sec'],36600)

    def dispatch(self,unknown=False):
        test=self;actual=run.hb();calls=[]
        f=dict(scope=run.SEMANTIC_SCOPE,order=list(run.SEMANTIC_ACTIONS),app=str(REPO),host_root=str(self.root/'fake'))
        class Host:
            _write_once=staticmethod(actual._write_once)
            def start(self,path,*a,**kw):
                calls.append(path.name);i=f['order'].index(path.name)
                test.put('companies/'+path.name+'/business-terminal.json',dict(instrument_id=path.name,
                    success=i>=2,failure_key=str(i),physical_requests=1,conservative_tokens=100))
                return dict(submission=dict(state='unknown' if unknown else 'submitted'))
            def status(self,path):return dict(state='terminal',result='unknown' if unknown else 'normal')
        with patch.object(run,'hb',return_value=Host()),patch.object(run,'verify',return_value=f),patch.object(run.time,'sleep'):
            result=run._dispatch(self.root,f)
        return result,calls

    def test_actual_dispatch_HI_uses_research_stop_and_own_clock(self):
        result,calls=self.dispatch()
        self.assertEqual(calls,list(run.SEMANTIC_ACTIONS));self.assertIsNone(result['stop_reason'])
        self.assertEqual(read(self.root/'group-start.json')['business_seconds'],36600)
        self.assertEqual(result['fixed_denominator'],4)
        a=dict(success=False,failure_key='one');b=dict(success=False,failure_key='two')
        self.assertEqual(run.should_stop([a,b],2),'necessary_core_best_case_below_95_percent')
        self.assertEqual(run.should_stop([a,a],2,research=True),'two_consecutive_same_technical_root_failures')

    def test_unknown_stops_new_admission(self):
        result,calls=self.dispatch(unknown=True)
        self.assertEqual(len(calls),1);self.assertEqual(result['stop_reason'],'host_submission_unknown')
        self.assertEqual(result['terminal_unknown_reserved']['tokens'],15000000)

    def test_enrich_summary_requires_actual_complete_new_reading_not_only_parent(self):
        from research.company_profile.reads import CompanyProfileReadService,_record_processing_identity
        from research.company_profile.runtime import CompanyProfileResearchWriter,CompanyProfileRuntimeRecordV3
        parents=read(HERE/'parents-recovery.json')['stocks']['000090.SZ'];out=self.root/'original-enrich-shape'
        input_root=Path(read(HERE/'plans-index.json')['root'])
        writer=CompanyProfileResearchWriter(out)
        for row in parents['records']:
            writer.persist(CompanyProfileRuntimeRecordV3.model_validate_json((input_root/row['runtime_relative_path']).read_text()))
        reader=CompanyProfileReadService(out)
        record=reader._latest_by_instrument(work_id=parents['reading_work_id'],include_enrichments=True)['000090.SZ']
        enriched=_record_processing_identity(record)['workpaper_enrichment']
        plan=dict(action='enrich',output_root=str(out),enrichment_plan=enriched)
        helper=SimpleNamespace(terminal_summary=lambda _,code,result:dict(instrument_id=code,
            state=result['state'],success=False,failure_detail=None))
        cases=[([record.work_id],True),([],False),([enriched['base_work_id']],False)]
        for i,(ids,expected) in enumerate(cases):
            root=self.root/('summary-'+str(i));root.mkdir()
            result=dict(action='enrich',state='completed',enqueue=dict(work_ids=ids),enrichment_plan=enriched)
            summary=run.finish_leaf_delivery(root,'000090.SZ',plan,result,helper,{})
            self.assertEqual(summary['success'],expected)
            self.assertTrue(summary['query_export_fresh_equal'])
        PROOF['enrich_summary']='real saved completed HG child and real ReadService/export; parent-only/empty new IDs rejected, not a new HI semantic result'


if __name__=='__main__':
    result=unittest.main(verbosity=2,exit=False).result;logging.shutdown()
    print(json.dumps(dict(PROOF,tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),
                          successful=result.wasSuccessful(),actual_model_network_host_starts=0),ensure_ascii=False))
    sys.exit(0 if result.wasSuccessful() else 1)
