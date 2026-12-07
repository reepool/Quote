"""Focused offline checks for this card's new host/dispatch/wire boundaries."""
from __future__ import annotations

import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import hosted_run as run
from prepare import BAK, environment, offline


class Boundaries(unittest.TestCase):
    def setUp(self):
        environment()
        self.temp = tempfile.TemporaryDirectory(prefix='company-profile-6hc-b2-test-', dir=BAK)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def put(self, name, value):
        path=self.root/name
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(value))

    def test_max_two_separate_host_leaves_and_duplicate_group(self):
        order=[f'{i:06}.SH' for i in range(20)]
        frozen=dict(order=order, host_root=str(self.root/'hosts'), app=str(self.root/'app'))
        actual=run.hb()
        active=set()
        maximum=[]
        calls=[]
        class Host:
            _write_once=staticmethod(actual._write_once)
            def start(host, path, command, **kw):
                calls.append((path,command,kw))
                active.add(path.name)
                maximum.append(len(active))
                self.put('companies/'+path.name+'/business-terminal.json',dict(
                    instrument_id=path.name, success=True, state='completed_with_open_findings',
                    physical_requests=12, conservative_tokens=100000))
                return dict(state='not-terminal',submission=dict(state='submitted'))
            def status(host,path):
                active.remove(path.name)
                return dict(state='terminal',result='normal')
        with patch.object(run,'verify',return_value=frozen), patch.object(run,'hb',return_value=Host()), \
             patch.object(run.time,'sleep'):
            result=run.dispatch(self.root)
            self.assertEqual(len(result['results']),20)
            self.assertEqual(max(maximum),2)
            self.assertEqual(result['undispatched'],[])
            self.assertIsNone(result['stop_reason'])
            self.assertEqual(len({str(c[0]) for c in calls}),20)
            self.assertTrue(all(c[2]['business_window_sec']==18000 for c in calls))
            with self.assertRaises(FileExistsError):
                run.dispatch(self.root)
        self.assertEqual(len(calls),20)

    def test_stop_logic_and_open_findings(self):
        ok=dict(success=True,state='completed_with_open_findings')
        fail=dict(success=False,failure_key='stream_incomplete')
        self.assertIsNone(run.should_stop([ok,ok],18))
        self.assertEqual(run.should_stop([fail,fail],18),'two_consecutive_same_technical_root_failures')
        self.assertEqual(run.should_stop([fail,ok,dict(success=False)],17),
                         'necessary_core_best_case_below_95_percent')
        self.assertEqual(run.should_stop([],20,requested=True),'explicit_stop_dispatch')
        self.assertEqual(run.should_stop([],20,block=True),'authentication_scope_or_contamination')

    def test_original_terminal_summary_failure_key_drives_same_root_stop(self):
        from prepare import GZ, module
        original=module('gz_actual_terminal',GZ/'live_operator.py')
        class Storage:
            def __enter__(db):
                return db
            def __exit__(db,*args):
                pass
            def execute(db,*args):
                return []
        plan=self.root/'ordinary.json'
        plan.write_text(json.dumps(dict(checkpoint_root=str(self.root/'checkpoints'),run_id='once')))
        runtime=dict(plans={'600000.SH':dict(path=str(plan))})
        error=dict(error_type='LlmProtocolError',message='stream incomplete')
        with patch.object(original.sqlite3,'connect',return_value=Storage()):
            row=original.terminal_summary(runtime,'600000.SH',dict(state='failed'),error=error)
        self.assertIn('failure_key',row)
        self.assertNotIn('technical_failure_key',row)
        self.assertEqual(run.should_stop([row,row],18),'two_consecutive_same_technical_root_failures')

    def test_unknown_submission_stops_new_dispatch_and_remains_unknown(self):
        actual=run.hb()
        frozen=dict(order=[f'{i:06}.SH' for i in range(20)],host_root=str(self.root/'hosts'),app=str(self.root/'app'))
        admissions=[]
        clock=[0.0]
        class Host:
            _write_once=staticmethod(actual._write_once)
            def start(host,path,command,**kw):
                admissions.append(path)
                return dict(state='not-terminal',result='unknown',submission=dict(state='unknown'))
            def status(host,path):
                clock[0]=19000.0
                return dict(state='not-terminal',result='unknown',submission=dict(state='unknown'))
        with patch.object(run,'verify',return_value=frozen),patch.object(run,'hb',return_value=Host()), \
             patch.object(run.time,'sleep'),patch.object(run.time,'monotonic',side_effect=lambda:clock[0]):
            result=run.dispatch(self.root)
        self.assertEqual(len(admissions),1)
        self.assertEqual(result['stop_reason'],'host_submission_unknown')
        self.assertEqual(len(result['undispatched']),19)
        self.assertEqual(result['results'][0]['outcome'],'unknown')
        self.assertEqual(result['terminal_unknown_reserved']['tokens'],15000000)
        self.assertNotEqual(result['stop_reason'],'two_consecutive_same_technical_root_failures')

    def test_unknown_submission_that_started_is_allowed_its_original_terminal(self):
        actual=run.hb()
        frozen=dict(order=[f'{i:06}.SH' for i in range(20)],host_root=str(self.root/'hosts'),app=str(self.root/'app'))
        admissions=[]
        class Host:
            _write_once=staticmethod(actual._write_once)
            def start(host,path,command,**kw):
                admissions.append(path)
                self.put('companies/'+path.name+'/business-terminal.json',dict(
                    instrument_id=path.name,success=True,state='completed_with_open_findings',physical_requests=12))
                return dict(state='not-terminal',result='unknown',submission=dict(state='unknown'))
            def status(host,path):
                return dict(state='terminal',result='normal')
        with patch.object(run,'verify',return_value=frozen),patch.object(run,'hb',return_value=Host()), \
             patch.object(run.time,'sleep'):
            result=run.dispatch(self.root)
        self.assertEqual(len(admissions),1)
        self.assertEqual(result['stop_reason'],'host_submission_unknown')
        self.assertTrue(result['results'][0]['success'])
        self.assertEqual(result['results'][0]['outcome'],'completed')

    def test_submitted_host_missing_terminal_stops_dispatch_and_drains_other_leaf(self):
        actual=run.hb()
        order=[f'{i:06}.SH' for i in range(20)]
        frozen=dict(order=order,host_root=str(self.root/'hosts'),app=str(self.root/'app'))
        admissions=[]
        clock=[0.0]
        class Host:
            _write_once=staticmethod(actual._write_once)
            def start(host,path,command,**kw):
                admissions.append(path.name)
                if path.name==order[1]:
                    self.put('companies/'+path.name+'/business-terminal.json',dict(
                        instrument_id=path.name,success=True,state='completed_with_open_findings',
                        physical_requests=12,conservative_tokens=800000))
                return dict(state='not-terminal',result='unknown',submission=dict(state='submitted'))
            def status(host,path):
                if path.name==order[0]:
                    clock[0]=19000.0
                    return dict(state='not-terminal',result='unknown',submission=dict(state='submitted'))
                return dict(state='terminal',result='normal')
        with patch.object(run,'verify',return_value=frozen),patch.object(run,'hb',return_value=Host()), \
             patch.object(run.time,'sleep'),patch.object(run.time,'monotonic',side_effect=lambda:clock[0]):
            result=run.dispatch(self.root)
        self.assertEqual(admissions,order[:2])
        self.assertEqual(result['stop_reason'],'host_terminal_unknown')
        self.assertEqual(len(result['undispatched']),18)
        self.assertEqual([r['outcome'] for r in result['results']],['unknown','completed'])
        self.assertEqual(result['terminal_unknown_reserved']['tokens'],15000000)
        self.assertEqual(result['completed_ledger']['physical'],12)

    def test_dispatch_stop_drains_without_new_launch(self):
        self.put('STOP_DISPATCH',dict(reason='A independent metric impossibility'))
        frozen=dict(order=['600000.SH']*20,host_root=str(self.root/'host'),app=str(self.root/'app'))
        with patch.object(run,'verify',return_value=frozen),patch.object(run,'command') as command:
            result=run.dispatch(self.root)
        self.assertEqual(result['stop_reason'],'explicit_stop_dispatch')
        self.assertEqual(len(result['undispatched']),20)
        command.assert_not_called()

    def test_same_process_dns_tls_only(self):
        context=SimpleNamespace()
        from unittest.mock import MagicMock
        raw=MagicMock()
        tls=MagicMock()
        tls.__enter__.return_value.version.return_value='TLSv1.3'
        context.wrap_socket=lambda *a,**k:tls
        with patch.object(run.socket,'getaddrinfo',return_value=[]) as dns, \
             patch.object(run.socket,'create_connection',return_value=raw) as connect, \
             patch.object(run.ssl,'create_default_context',return_value=context):
            result=run.dns_tls({'scorpio.reepool.com'})
        self.assertEqual(result['scorpio.reepool.com']['tls'],'TLSv1.3')
        dns.assert_called_once()
        connect.assert_called_once_with(('scorpio.reepool.com',443),timeout=10)
        raw.send.assert_not_called()
        raw.sendall.assert_not_called()

    def guard(self,status=200):
        self.put('group-start.json',dict(deadline_monotonic=time.monotonic()+60))
        report=dict(instrument_id='600000.SH',document_version='a'*64,report_period='2025-12-31')
        company=dict(expected_wire_report=report)
        payload=dict(messages=[dict(role='user',content=json.dumps(dict(report=report)))])
        calls=[]
        async def original(*args):
            calls.append(args)
            return SimpleNamespace(status_code=status)
        return run.send_guard(self.root,company,{'scorpio.reepool.com'},original),payload,calls

    def test_actual_wire_exact_public_report(self):
        send,payload,calls=self.guard()
        with patch.object(run,'verify'):
            asyncio.run(send(None,'https://scorpio.reepool.com/v1/chat/completions',{},payload,10))
        self.assertEqual(len(calls),1)
        with self.assertRaises(PermissionError):
            asyncio.run(send(None,'https://outside.invalid/v1',{},payload,10))
        self.assertTrue((self.root/'BLOCK_SENDS').exists())
        self.assertEqual(len(calls),1)

    def test_authentication_failure_blocks_next_send(self):
        send,payload,calls=self.guard(401)
        with patch.object(run,'verify'):
            asyncio.run(send(None,'https://scorpio.reepool.com/v1',{},payload,10))
        with self.assertRaises(PermissionError):
            asyncio.run(send(None,'https://scorpio.reepool.com/v1',{},payload,10))
        self.assertEqual(len(calls),1)

    def test_frozen_contamination_blocks_all_sends(self):
        send,payload,calls=self.guard()
        with patch.object(run,'verify',side_effect=ValueError('drift')):
            with self.assertRaises(ValueError):
                asyncio.run(send(None,'https://scorpio.reepool.com/v1',{},payload,10))
        self.assertEqual(calls,[])
        self.assertTrue((self.root/'BLOCK_SENDS').exists())

    def test_missing_new_approval_rejected(self):
        self.put('seal.json',dict(app=str(self.root/'app'),files={},plans={},source_bindings={}))
        with self.assertRaises(FileNotFoundError):
            run.verify(self.root)


if __name__=='__main__':
    import sys

    from prepare import HERE, NETWORK, save, sha
    sys.addaudithook(offline)
    result=unittest.main(verbosity=2,exit=False).result
    save('short-tests.json',dict(tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),
         passed=result.wasSuccessful(),network_attempts=NETWORK,real_supplier_calls=0,
         files={p.name:sha(p) for p in (HERE/'test_preparation.py',HERE/'hosted_run.py')},
         scope='new finite dispatch/wire boundaries only; whole old fixture not rerun'))
    raise SystemExit(0 if result.wasSuccessful() else 1)
