"""Prospective fix only: real registered assets/checkpoints, zero supplier calls."""
from __future__ import annotations

import asyncio
from copy import deepcopy
import importlib.util
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import tarfile
import time
from types import SimpleNamespace
import unittest


REPO=Path('/home/python/Quote')
ENGINEERING=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-hosted-prospective20-20261207/engineering'
sys.path.insert(0,str(ENGINEERING))
spec=importlib.util.spec_from_file_location('prospective_fixed_guard',ENGINEERING/'hosted_run.py')
run=importlib.util.module_from_spec(spec)
spec.loader.exec_module(run)


class ActualRegisteredReportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        evidence=Path(__file__).resolve().parent
        index=json.loads((evidence/'original-evidence-index.json').read_text())
        archive=evidence/index['archive']
        if hashlib.sha256(archive.read_bytes()).hexdigest()!=index['sha256']:
            raise ValueError('original failure archive changed')
        hashes={r['path']:r['sha256'] for r in index['files']}
        with tarfile.open(archive) as store:
            def load(name):
                raw=store.extractfile(name).read()
                if hashlib.sha256(raw).hexdigest()!=hashes[name]:raise ValueError('fixture member changed')
                return json.loads(raw)
            cls.frozen=load('seal.json')
            cls.reports={}
            cls.owner_results={}
            for code in cls.frozen['order'][:2]:
                name=next(n for n in hashes if n.startswith('companies/'+code+'/output/') and '/checkpoints/' in n)
                cls.reports[code]=load(name)['report']
                cls.owner_results[code]=load('companies/'+code+'/owner-result.json')
        cls.temp=tempfile.TemporaryDirectory(prefix='company-profile-6hc-live-archived-test-',dir=REPO/'data/QuoteBak')
        cls.addClassCleanup(cls.temp.cleanup)
        helper=run.module('source_owner_for_scope_test',REPO/run.GZ_REL/'live_operator.py')
        helper.bootstrap(REPO,Path(cls.temp.name))

    def test_registered_asset_matches_actual_source_owner_and_guard(self):
        for code in self.frozen['order'][:2]:
            with self.subTest(code=code):
                company=next(c for c in self.frozen['companies'] if c['instrument_id']==code)
                actual=self.reports[code]
                expected=run.expected_wire_report(company)
                self.assertEqual(expected,actual)
                self.assertNotEqual(expected['report_id'],company['source']['source_announcement_id'])
                with tempfile.TemporaryDirectory(prefix='company-profile-6hc-live-fix-',dir=REPO/'data/QuoteBak') as directory:
                    root=Path(directory)
                    (root/'group-start.json').write_text(json.dumps(dict(deadline_monotonic=time.monotonic()+30)))
                    calls=[]
                    async def fake_send(*args):
                        calls.append(args)
                        return SimpleNamespace(status_code=200)
                    send=run.send_guard(root,{**company,'expected_wire_report':expected},
                        {'scorpio.reepool.com'},fake_send)
                    original_verify=run.verify
                    run.verify=lambda *_args,**_kwargs:self.frozen
                    try:
                        payload=dict(messages=[dict(role='user',content=json.dumps(dict(report=actual)))])
                        asyncio.run(send(None,'https://scorpio.reepool.com/v1',{},payload,10))
                        self.assertEqual(len(calls),1)
                        wrong=deepcopy(actual)
                        wrong['report_id']=company['source']['source_announcement_id']
                        payload['messages'][0]['content']=json.dumps(dict(report=wrong))
                        with self.assertRaises(PermissionError):
                            asyncio.run(send(None,'https://scorpio.reepool.com/v1',{},payload,10))
                        self.assertEqual(len(calls),1)
                    finally:
                        run.verify=original_verify

    def test_all_twenty_expected_reports_remain_bound_to_registered_assets(self):
        for company in self.frozen['companies']:
            expected=run.expected_wire_report(company)
            self.assertEqual(expected['report_id'],company['source']['asset_id'])
            self.assertEqual(expected['instrument_id'],company['instrument_id'])
            self.assertEqual(expected['document_version'],company['document_version'])
        broken=deepcopy(self.frozen['companies'][0])
        broken['source']['asset_id']=''
        with self.assertRaises(ValueError):run.expected_wire_report(broken)

    def test_failed_owner_without_profile_preserves_its_reason_without_export(self):
        for code in self.frozen['order'][:2]:
            with self.subTest(code=code):
                result=self.owner_results[code]
                with tempfile.TemporaryDirectory(prefix='company-profile-6hc-live-nodraft-',dir=REPO/'data/QuoteBak') as directory:
                    root=Path(directory)
                    plan={'output_root':str(root/'empty-output')}
                    # The original terminal-summary owner is unchanged and
                    # was inspected separately; this case tests only the new
                    # no-reading branch, without recreating an archived DB.
                    helper=SimpleNamespace(terminal_summary=lambda *args:dict(success=False,
                        failure_detail='PermissionError: local report scope rejected',state=result['state']))
                    summary=run.finish_leaf_delivery(root,code,plan,result,helper,self.frozen)
                    self.assertFalse(summary['success'])
                    self.assertEqual(summary['delivery_state'],'not_found')
                    self.assertIn('PermissionError',summary['failure_detail'])
                    self.assertIsNone(summary['query_export_fresh_equal'])
                    self.assertTrue((root/'companies'/code/'business-terminal.json').exists())
                    self.assertFalse((root/'companies'/code/'export').exists())


if __name__=='__main__':
    unittest.main(verbosity=2)
