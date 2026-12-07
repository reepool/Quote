"""Local negative checks for the sealed entry; never import a business/client owner."""
import importlib.util
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('sealed_entry',HERE/'live_saved_followup.py')
entry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(entry)


class SealedEntryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='company-profile-6hb-b1-a-worker-',dir=entry.BAK)
        self.root = Path(self.temp.name)
        self.original_repo = entry.REPO
        self.fake = self.root/'source'
        for name in ('research/example.py','utils/example.py','config/13_llm.json'):
            target = self.fake/name
            target.parent.mkdir(parents=True,exist_ok=True)
            target.write_text('{}' if name.endswith('.json') else '# controlled snapshot only\n')
        entry.REPO = self.fake
        entry.seal(self.root)
        self.seal = json.loads((self.root/'seal.json').read_text())

    def tearDown(self):
        entry.REPO = self.original_repo
        self.temp.cleanup()  # No service or worker can remain: all runs reject before application import.

    def authorize(self):
        hashes = {}
        for code in entry.CODES:
            plan = json.loads(Path(self.seal['plans'][code]['path']).read_text())
            plan.update(authorization_status='authorized',approval_reference='CONTROLLED_NOT_REAL')
            target = self.root/'authorized'/f'{code}.json'
            entry.save(target,plan)
            hashes[code] = entry.sha(target)
        authority = dict(authorization_status='authorized',approval_reference='CONTROLLED_NOT_REAL',
            seal_sha256=entry.sha(self.root/'seal.json'),stocks=list(entry.CODES),plan_sha256=hashes)
        entry.save(self.root/'authority.json',authority)
        return authority

    def rejected(self,expected):
        process = subprocess.run([sys.executable,'-B',str(self.root/'frozen_app/engineering/live_saved_followup.py'),
            'run','--root',str(self.root),'--stock',entry.CODES[0]],capture_output=True,text=True,timeout=10,env=os.environ.copy())
        self.assertNotEqual(process.returncode,0)
        self.assertIn(expected,process.stderr)
        self.assertFalse((self.root/'live-worker.lock').stat().st_size)
        self.assertFalse((self.root/'results').exists())

    def test_seal_is_planned_and_cannot_repeat(self):
        self.assertEqual(self.seal['authorization_status'],'planned')
        self.assertEqual(self.seal['supplier_calls'],0)
        self.assertFalse((self.root/'authority.json').exists())
        with self.assertRaises(ValueError):
            entry.seal(self.root)

    def test_no_authority_rejected_before_business_import(self):
        self.rejected('authority.json')

    def test_second_company_cannot_run_concurrently(self):
        with (self.root/'live-worker.lock').open('a') as owner:
            fcntl.flock(owner,fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.rejected('BlockingIOError')

    def test_expired_group_cannot_open_a_fresh_company_window(self):
        self.authorize()
        entry.save(self.root/'group-start.json',dict(started_wall=1,seconds=18000))
        self.rejected('group has no full remaining company window')

    def test_snapshot_drift_rejected_before_business_import(self):
        self.authorize()
        (self.root/'frozen_app/research/example.py').write_text('# drift\n')
        self.rejected('sealed application/config changed')

    def test_plan_hash_drift_rejected_before_business_import(self):
        self.authorize()
        (self.root/'authorized'/f'{entry.CODES[0]}.json').write_text('{}')
        self.rejected('authorized plan is not hash-bound')

    def test_recomputed_plan_hash_cannot_expand_budget(self):
        authority = self.authorize()
        target = self.root/'authorized'/f'{entry.CODES[0]}.json'
        plan = json.loads(target.read_text())
        plan['budget']['tokens'] += 1
        target.write_text(json.dumps(plan))
        authority['plan_sha256'][entry.CODES[0]] = entry.sha(target)
        (self.root/'authority.json').write_text(json.dumps(authority))
        self.rejected('authorized plan expanded the sealed proposal')


if __name__ == '__main__':
    unittest.main()
