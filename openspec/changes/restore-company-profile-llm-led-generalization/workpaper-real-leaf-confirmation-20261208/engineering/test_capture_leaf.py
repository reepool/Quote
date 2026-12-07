"""Offline only. Not a substitute for A's two real registered-leaf captures."""
from __future__ import annotations

import asyncio
import copy
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

import capture_leaf as cap


class DirectChecks(unittest.TestCase):
    def test_cleanup_cli_closes_nfs_lock_and_refuses_active_worker(self):
        # Real QuoteBak/NFS + real CLI, no model/host/DNS. The previous CLI
        # unlinked its still-open lock and failed rmtree with a busy .nfs* file.
        with tempfile.TemporaryDirectory(prefix=cap.PREFIX + 'cleanup-test-', dir=cap.BAK) as temp:
            root = Path(temp)
            owner = root / 'capture-owner.json'
            fixture = root / 'nested/rebuildable.json'
            cap.write(owner, {'label': cap.LABEL, 'paid_authorization': False})
            cap.write(fixture, {'temporary': True})
            command = [cap.sys.executable, '-B', cap.__file__, '--cleanup', '--root', str(root)]
            with (root / '.worker.lock').open('a') as lock:
                cap.fcntl.flock(lock, cap.fcntl.LOCK_EX | cap.fcntl.LOCK_NB)
                busy = subprocess.run(command, capture_output=True, text=True, check=False)
                self.assertNotEqual(busy.returncode, 0)
                self.assertEqual(cap.json.loads(busy.stdout)['error_type'], 'BlockingIOError')
                self.assertTrue(owner.is_file())
                self.assertTrue(fixture.is_file())
            removed = subprocess.run(command, capture_output=True, text=True, check=False)
            self.assertEqual(removed.returncode, 0, removed.stdout + removed.stderr)
            self.assertEqual(cap.json.loads(removed.stdout)['state'], 'owned_rebuildable_root_removed')
            self.assertFalse(root.exists())

    def test_pending_checkpoint_is_not_an_original_reader_profile(self):
        # The real reader and original bootstrap, no response/model/provider.
        # This creates only a tiny pending-work fixture in an owned temp root.
        with tempfile.TemporaryDirectory(prefix='company-profile-6hd-b1-classifier-', dir=cap.BAK) as temp:
            root = Path(temp)
            helper = cap.load('hd_classifier_bootstrap', cap.REPO / cap.GZ_REL / 'live_operator.py')
            previous_cwd = Path.cwd()
            helper.bootstrap(cap.REPO, root)
            try:
                from research.company_profile.runtime import (
                    COMMON_CORE_STORAGE_NAMESPACE,
                )

                output = root / 'output'
                checkpoint = output / COMMON_CORE_STORAGE_NAMESPACE / 'checkpoints/bp-work-pending.json'
                cap.write(checkpoint, {'work_id': 'bp-work-pending', 'state': 'pending'})
                result = cap.classify_outputs(output, cap.CASES[0])
                self.assertEqual(result['profiles_written'], [])
                self.assertEqual(result['profile_query_state'], 'not_found')
                self.assertEqual(result['checkpoint_files'], [checkpoint])
            finally:
                cap.os.chdir(previous_cwd)

    def test_profiling_covers_new_worker_and_restores_previous_hooks(self):
        # Actual profiler callbacks in a plain test thread. These are NOT
        # represented as observations of guard/receipt/budget business calls.
        def probe():
            return None

        class Probe(cap.Observation):
            def profile(self, frame, event, arg):
                if frame.f_code is probe.__code__ and event == 'call':
                    self.events.append(threading.current_thread().name)

        observer = Probe(cap.HERE, None)
        old_main, old_thread = cap.sys.getprofile(), threading.getprofile()
        observer.install()
        try:
            probe()
            worker = threading.Thread(target=probe, name='6hd-offline-profile-probe')
            worker.start()
            worker.join()
        finally:
            observer.restore()
        self.assertIn(threading.current_thread().name, observer.events)
        self.assertIn('6hd-offline-profile-probe', observer.events)
        self.assertIs(cap.sys.getprofile(), old_main)
        self.assertIs(threading.getprofile(), old_thread)

    def test_boundary_is_not_a_recoverable_exception(self):
        self.assertTrue(issubclass(cap.BoundaryCaptured, BaseException))
        self.assertFalse(issubclass(cap.BoundaryCaptured, Exception))

    def test_audit_closed_and_tls_scope(self):
        audit = cap.SocketAudit()
        for event, args in (
            ('socket.getaddrinfo', ('scorpio.reepool.com', 443, 0, 0, 0)),
            ('socket.connect', (None, ('1.2.3.4', 443))),
            ('socket.sendto', (None, 'anything')),
            ('http.client.send', (None, b'never forwarded')),
        ):
            with self.assertRaises(PermissionError):
                audit(event, args)
        audit.in_preflight = True
        audit('socket.getaddrinfo', ('scorpio.reepool.com', 443, 0, 0, 0))
        with self.assertRaises(PermissionError):
            audit('socket.getaddrinfo', ('unapproved.invalid', 443, 0, 0, 0))
        with self.assertRaises(PermissionError):
            audit('socket.connect', (None, ('1.2.3.4', 443)))
        audit.addresses.add(('1.2.3.4', 443))
        audit('socket.connect', (None, ('1.2.3.4', 443)))
        with self.assertRaises(PermissionError):
            audit('http.client.send', (None, b'forbidden even in TLS preflight'))
        audit.in_preflight = False
        with self.assertRaises(PermissionError):
            audit('socket.connect', (None, ('1.2.3.4', 443)))

    def test_original_guard_rejects_announcement_id_and_wrong_version(self):
        # Import the current original adapter, not its historical frozen copy.
        import sys

        sys.path.insert(0, str(cap.HC / 'engineering'))
        runner = cap.load('hd_guard_negative_only', cap.HC / 'engineering/hosted_run.py')
        # Original report builder only. These are NEGATIVE wire mutations;
        # there is no hand-authored positive ReportIdentity/LLM response.
        import types

        for name in ('research', 'research.company_profile'):
            if name not in sys.modules:
                package = types.ModuleType(name)
                package.__path__ = [str(cap.REPO.joinpath(*name.split('.')))]
                sys.modules[name] = package
        companies = cap.read(cap.HC / 'source/cohort.json')['companies']
        for company in (c for c in companies if c['instrument_id'] in cap.CASES):
            expected = runner.expected_wire_report(company)
            for field, wrong in (('report_id', company['source']['source_announcement_id']),
                                 ('document_version', 'f' * 64)):
                self.assertNotEqual(expected[field], wrong)
                with tempfile.TemporaryDirectory(prefix='company-profile-6hd-b1-negative-', dir=cap.BAK) as temp:
                    root = Path(temp)
                    cap.write(root / 'group-start.json', dict(deadline_monotonic=time.monotonic() + 10))
                    report = copy.deepcopy(expected)
                    report[field] = wrong
                    payload = {'messages': [{'role': 'user', 'content': cap.json.dumps({'report': report})}]}

                    async def forbidden_delegate(*args):
                        self.fail('original guard allowed wrong identity')

                    guarded = runner.send_guard(root, {**company, 'expected_wire_report': expected},
                                                cap.HOSTS, forbidden_delegate)
                    with self.assertRaises(PermissionError):
                        asyncio.run(guarded(None, 'https://scorpio.reepool.com/v1/chat/completions',
                                            {}, payload, 1))
                    self.assertTrue((root / 'BLOCK_SENDS').exists())

    def test_once_marker_and_duplicate_delegate_fail_closed(self):
        with tempfile.TemporaryDirectory(prefix='company-profile-6hd-b1-marker-', dir=cap.BAK) as temp:
            root = Path(temp)
            cap.write(root / 'capture-entry.json', {'label': cap.LABEL})
            with self.assertRaises(FileExistsError):
                cap.write(root / 'capture-entry.json', {'label': cap.LABEL})
            delegate = cap.Capture(root, cap.CASES[0])
            delegate.calls = 1
            with self.assertRaises(cap.BoundaryCaptured):
                asyncio.run(delegate.send('https://unused.invalid', {}, {}, 1))


if __name__ == '__main__':
    cap.environment()
    audit = cap.SocketAudit()
    cap.sys.addaudithook(audit)
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(DirectChecks))
    summary = {
        'state': 'offline_direct_checks_only',
        'tests': result.testsRun,
        'failures': len(result.failures),
        'errors': len(result.errors),
        'passed': result.wasSuccessful(),
        'network_events': audit.events,
        'real_leaf_runs': 0,
        'supplier_http': 0,
        'llm_responses': 0,
        'temporary_roots': 'TemporaryDirectory company-profile-6hd-b1-* removed on exit',
        'actual_captures': 'two A original runs remain frozen at harness 6faf602e4d4add6e8df54c4926f74cb11a5634d68aab09b3dd1aaae472268deb; no reruns',
        'prospective_fixes': ['original reader distinguishes profiles from pending checkpoints',
                              'main + new worker profiling restored and first events deduplicated per thread',
                              'NFS cleanup closes worker lock before unlinking lock/removing root; active worker refused'],
        'original_limitations': 'original passed=false preserved: recursive-JSON misclassification AND main-thread-only profiler missed worker calls; no retroactive observed-event claim',
        'source_sha256': {str(p.relative_to(cap.REPO)): cap.sha(p) for p in (
            Path(cap.__file__), Path(__file__), cap.HC / 'engineering/hosted_run.py',
            cap.REPO / cap.GZ_REL / 'live_operator.py',
            cap.REPO / 'research/company_profile/task_entry.py',
            cap.REPO / 'utils/llm/client.py', cap.REPO / 'utils/llm/budget.py')},
        'prepare': 'bash scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python -B '
                   + str(cap.HERE / 'capture_leaf.py') + ' --prepare',
        'capture': 'same CLI --capture --root <returned private root> --stock <603181.SH|920020.BJ> --allow-dns-tls; A approved environment ONLY',
        'roots': 'one independent QuoteBak/company-profile-6hc-b2-6hd-b1-* per stock; no group/18/unit',
        'cleanup': 'same CLI --cleanup --root <root>, after A retained one compact capture-summary; removes app/native/test DB/receipts',
        'authority': 'no authority at prepare; controlled approval/freeze/group-start/first-run removed in capture finally; SIGTERM unwinds; SIGKILL requires explicit cleanup',
        'limits': 'not real DNS/TLS/leaf proof or semantic success; reuse HC 3/12mock and unchanged host evidence, not rerun',
    }
    # This is the one regenerable offline summary, not a copied historical receipt.
    summary_path = cap.HERE / 'offline-result.json'
    summary_path.unlink(missing_ok=True)
    cap.write(summary_path, summary)
    raise SystemExit(0 if result.wasSuccessful() else 1)
