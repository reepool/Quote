"""Short fake-host dispatch/gate proof only: no model responses, HTTP or units.

Run from Quote via scripts/quote_dev_env.sh with unittest or pytest. All test
inputs, including NOT_PAID_APPROVAL and private A operator fixtures, are removed.
The original 12 HC boundaries/complete semantic fixture are reused, not rerun.
"""
from __future__ import annotations

import copy
import json
import logging
import os
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

HC = Path(__file__).resolve().parents[2]/'workpaper-hosted-prospective20-20261207/engineering'
sys.path.insert(0, str(HC))
import hosted_run as run
from prepare import BAK, BUDGET, REPO, environment, offline


class ConditionalDispatch(unittest.TestCase):
    def setUp(self):
        environment()
        self.temp = tempfile.TemporaryDirectory(prefix='company-profile-6hd-b2-', dir=BAK)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        env = patch.dict(os.environ, QUOTE_DEV_LOG_DIR=str(self.root/'logs'))
        env.start()
        self.addCleanup(env.stop)
        self.addCleanup(logging.shutdown)  # close NFS log handles before TemporaryDirectory cleanup
        helper = run.module('conditional_test_original_bootstrap', REPO/run.GZ_REL/'live_operator.py')
        helper.bootstrap(REPO, self.root)  # standalone entry; no PYTHONPATH/package __init__ reliance
        self.frozen = dict(order=run.read(HC.parent/'source/cohort.json')['order'],
            companies=run.read(HC.parent/'source/cohort.json')['companies'],
            host_root=str(self.root/'fake-host'), app=str(REPO), plans={},
            dispatch_scope=run.REPAIR_SCOPE)
        self.put('seal.json', dict(controlled='FAKEHOST_ONLY_NO_SEND_AUTHORITY'))
        self.put('approval.json', dict(authorization_status='NOT_PAID_APPROVAL'))
        self.rows, self.bindings, self.profiles = [], {}, {}
        for code in run.FIRST_TWO:
            company = next(c for c in self.frozen['companies'] if c['instrument_id'] == code)
            base = self.root/'companies'/code
            plan = dict(output_root=str(base/'output'), checkpoint_root=str(base/'checkpoints'),
                        run_id='short-proof', budget=BUDGET)
            plan_path = self.put('plans/'+code+'.json', plan)
            self.frozen['plans'][code] = dict(path=str(plan_path))
            ledger = self.put(base/'checkpoints/executions/short-proof/budget.json',
                dict(physical_requests=5, charged_tokens=1000, stopped_reason=None))
            item = dict(review_status='completed_with_open_findings')
            result = dict(state='completed', review_batch=dict(items=[item]))
            terminal = dict(instrument_id=code, state='completed', success=True, item=item,
                physical_requests=5, conservative_tokens=1000, query_export_fresh_equal=True)
            self.put(base/'owner-result.json', result)
            self.put(base/'business-terminal.json', terminal)
            # Reader identity stub, NOT a model response or company semantic draft.
            current = dict(report=run.expected_wire_report(company), latest_reading_work_id=code+'-current',
                readings=[dict(work_id=code+'-current', workpaper_sha256='a'*64)])
            self.profiles[code] = current
            self.put(base/'export/annual_profiles.json', dict(profiles=[current]))
            self.bindings[code] = dict(report=current['report'], source_sha256=company['document_version'],
                current_work_id=current['latest_reading_work_id'], workpaper_sha256='a'*64,
                business_terminal_sha256=run.sha(base/'business-terminal.json'),
                owner_result_sha256=run.sha(base/'owner-result.json'), ledger_sha256=run.sha(ledger))
            self.rows.append(dict(terminal, outcome='completed', host_terminal=dict(result='normal')))
        self.clock, self.calls, self.sleep_hook = 0.0, [], None
        self.actual_host = run.hb()

    def put(self, path, value):
        path = self.root/path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))
        path.chmod(0o600)
        return path

    def release(self):
        audits = {}
        for code in run.FIRST_TWO:
            path = self.put('a-review/'+code+'.json', dict(operator='A',
                basis='independent_original_source_review', binding=self.bindings[code],
                audited_scope='CONTROLLED operator judgment fixture; not actual source review',
                limitations='No real semantic/accuracy claim',
                decision='core_three_questions_supported_no_unhandled_bottom_line_in_audited_scope'))
            audits[code] = dict(path=str(path.relative_to(self.root)), sha256=run.sha(path))
        return self.put('phase2-release.json', dict(scope=run.REPAIR_SCOPE, operator='A',
            decision='release_remaining_original_eighteen', bindings=self.bindings, source_audits=audits,
            seal_sha256=run.sha(self.root/'seal.json'), approval_sha256=run.sha(self.root/'approval.json'),
            group_start_sha256=run.sha(self.root/'group-start.json')))

    def fake_dispatch(self, *, failed=None, unknown=False, status_hook=None):
        test = self
        class Host:
            _write_once = staticmethod(test.actual_host._write_once)
            def start(self, path, command, **kwargs):
                test.calls.append(path.name)
                test.assertEqual(kwargs['business_window_sec'], 18000)
                if path.name not in run.FIRST_TWO:
                    test.put('companies/'+path.name+'/business-terminal.json',
                        dict(instrument_id=path.name, success=True))
                if path.name == failed:
                    body = run.read(test.root/'companies'/path.name/'business-terminal.json')
                    test.put('companies/'+path.name+'/business-terminal.json', dict(body, success=False))
                return dict(submission=dict(state='submitted'))
            def status(self, path):
                if status_hook:
                    status_hook(path)
                return dict(state='terminal', result='unknown' if unknown else 'normal')
        def sleep(_):
            if self.sleep_hook:
                self.sleep_hook()
        with ExitStack() as stack:
            stack.enter_context(patch.object(run, 'verify', return_value=self.frozen))
            stack.enter_context(patch.object(run, 'hb', return_value=Host()))
            stack.enter_context(patch.object(run.time, 'sleep', side_effect=sleep))
            stack.enter_context(patch.object(run.time, 'monotonic', side_effect=lambda:self.clock))
            stack.enter_context(patch('research.company_profile.reads.CompanyProfileReadService.research_profile',
                side_effect=lambda code:self.profiles[code]))
            return run.dispatch(self.root)

    def gate(self, rows=None):
        with patch('research.company_profile.reads.CompanyProfileReadService.research_profile',
                   side_effect=lambda code:self.profiles[code]):
            return run.phase2_gate(self.root, self.frozen, self.rows if rows is None else rows)

    def test_two_pause_no_release_then_valid_a_gate_original_eighteen(self):
        observed = []
        def hook():
            status = run.read(self.root/'status.json')
            if status['state'] == 'awaiting_a_phase2_release':
                observed.append(copy.deepcopy(status))
                self.assertEqual(self.calls, run.FIRST_TWO)
                if len(observed) == 2:
                    self.release()
        self.sleep_hook = hook
        result = self.fake_dispatch()
        self.assertEqual(len(observed), 2)
        self.assertEqual(len(observed[0]['undispatched']), 18)
        self.assertTrue((self.root/'group-terminal.json').exists())
        self.assertEqual(self.calls, self.frozen['order'])
        self.assertEqual(len(result['results']), 20)
        self.assertIsNone(result['stop_reason'])
        self.assertIsNotNone(result['phase2_release_sha256'])
        with self.assertRaises(FileExistsError):
            self.fake_dispatch()

    def test_missing_gate_wait_clock_includes_a_time_no_full_window(self):
        def hook():
            if run.read(self.root/'status.json')['state'] == 'awaiting_a_phase2_release':
                self.clock = run.GROUP_SECONDS-18000-179
        self.sleep_hook = hook
        result = self.fake_dispatch()
        self.assertEqual(self.calls, run.FIRST_TWO)
        self.assertEqual(result['stop_reason'], 'no_remaining_full_company_window')
        self.assertEqual(run.read(self.root/'group-start.json')['deadline_monotonic'], run.GROUP_SECONDS)

    def test_first_two_one_failure_drains_without_eighteen(self):
        result = self.fake_dispatch(failed=run.FIRST_TWO[0])
        self.assertEqual(self.calls, run.FIRST_TWO)
        self.assertEqual(result['stop_reason'], 'first_phase_chain_failed')
        self.assertEqual(len(result['results']), 2)

    def test_unknown_is_not_completion_or_refund(self):
        result = self.fake_dispatch(unknown=True)
        self.assertEqual(self.calls, run.FIRST_TWO)
        self.assertEqual(result['stop_reason'], 'host_terminal_unknown')
        self.assertEqual(result['terminal_unknown_reserved']['tokens'], 30000000)

    def test_a_core_failure_stop_while_waiting(self):
        self.sleep_hook = lambda:self.put('STOP_DISPATCH', dict(operator='A'))
        result = self.fake_dispatch()
        self.assertEqual(self.calls, run.FIRST_TWO)
        self.assertEqual(result['stop_reason'], 'explicit_stop_dispatch')

    def test_block_while_inflight_stops_and_drains(self):
        result = self.fake_dispatch(status_hook=lambda _:self.put('BLOCK_SENDS', dict(operator='A')))
        self.assertEqual(self.calls, run.FIRST_TWO)
        self.assertEqual(result['stop_reason'], 'authentication_scope_or_contamination')

    def test_stale_gate_stops_dispatch(self):
        def hook():
            if run.read(self.root/'status.json')['state'] == 'awaiting_a_phase2_release':
                path = self.release()
                value = run.read(path)
                value['group_start_sha256'] = 'old group'
                self.put(path, value)
        self.sleep_hook = hook
        result = self.fake_dispatch()
        self.assertEqual(self.calls, run.FIRST_TWO)
        self.assertEqual(result['stop_reason'], 'invalid_first_two_or_a_phase2_release')

    def test_gate_rejects_wrong_hash_report_work_audit_and_incomplete_owner(self):
        self.put('group-start.json', dict(deadline_monotonic=run.GROUP_SECONDS))
        path = self.release()
        original = run.read(path)
        for key in ('seal_sha256', 'approval_sha256', 'group_start_sha256'):
            with self.subTest(key=key):
                self.put(path, dict(original, **{key:'wrong'}))
                with self.assertRaises(ValueError):
                    self.gate()
        for key in ('report', 'source_sha256', 'current_work_id', 'workpaper_sha256'):
            with self.subTest(binding=key):
                changed = copy.deepcopy(original)
                changed['bindings'][run.FIRST_TWO[0]][key] = 'wrong'
                self.put(path, changed)
                with self.assertRaises(ValueError):
                    self.gate()
        self.put(path, original)
        audit_path = self.root/original['source_audits'][run.FIRST_TWO[0]]['path']
        audit = run.read(audit_path)
        for changed in (dict(audit, operator='model'), dict(audit, decision='accurate=true'),
                        dict(audit, binding={}), dict(audit, audited_scope='')):
            self.put(audit_path, changed)
            release = copy.deepcopy(original)
            release['source_audits'][run.FIRST_TWO[0]]['sha256'] = run.sha(audit_path)
            self.put(path, release)
            with self.assertRaises(ValueError):
                self.gate()
        self.put(audit_path, audit)
        self.put(path, original)
        path.chmod(0o644)
        with self.assertRaises(ValueError):
            self.gate()
        path.chmod(0o600)
        self.assertEqual(self.gate(), run.sha(path))
        with self.assertRaises(ValueError):
            self.gate(self.rows[:1])
        owner = self.root/'companies'/run.FIRST_TWO[0]/'owner-result.json'
        self.put(owner, dict(state='incomplete'))
        with self.assertRaises(ValueError):
            self.gate()

    def test_original_scope_still_dispatches_without_phase_gate(self):
        self.frozen['dispatch_scope'] = 'ordinary_first_run_only'
        result = self.fake_dispatch()
        self.assertEqual(self.calls, self.frozen['order'])
        self.assertNotIn('phase2_release_sha256', result)

    def test_start_requires_actual_new_approval_not_proposal(self):
        self.put('seal.json', dict(app=str(self.root/'app'), files={}, plans={}, source_bindings={}))
        (self.root/'approval.json').unlink()  # only this test's NOT_PAID_APPROVAL fixture
        with patch.object(run, 'hb') as host:
            with self.assertRaises(FileNotFoundError):
                run.start(self.root)
            host.assert_not_called()

    def test_verify_explicit_scopes_and_proposed_rejection_in_memory_only(self):
        frozen = dict(app=str(self.root/'app'), files={}, plans={}, order=self.frozen['order'],
                      source_bindings={str(self.root/'reference-freeze.json'):'digest'})
        freeze = dict(seal_sha256='digest', core_conditions=60, company_count=20,
                      human_references_excluded_from_model=True, reference_files={})
        approval = dict(authorization_status='authorized', approval_reference='CONTROLLED_MEMORY_ONLY',
            seal_sha256='digest', order=frozen['order'], a_final_freeze_sha256='digest',
            budget=dict(companies=20, tokens=300000000, physical_requests=700, recoveries=160,
                seconds=run.GROUP_SECONDS, max_in_flight=2, successor_paid_entries=0,
                priced_portion_cny='200', unpriced_total='unknown'))
        def memory_read(path):
            return {'seal.json':frozen, 'approval.json':approval, 'a-final-freeze.json':freeze,
                    'reference-freeze.json':dict(references={})}[Path(path).name]
        with patch.object(run, 'read', side_effect=memory_read), patch.object(run, 'sha', return_value='digest'):
            for scope in ('ordinary_first_run_only', run.REPAIR_SCOPE):
                approval['scope'] = scope
                self.assertEqual(run.verify(self.root)['dispatch_scope'], scope)
            for status in ('proposed', 'planned', 'NOT_PAID_APPROVAL'):
                approval['authorization_status'] = status
                with self.assertRaises(ValueError):
                    run.verify(self.root)

    def test_z_dispatch_uses_original_bootstrap_for_app_reader(self):
        self.frozen['app'] = str(REPO)
        with patch.object(run, 'verify', return_value=self.frozen), \
             patch.object(run, '_dispatch', return_value='short-proof-no-host') as dispatch:
            self.assertEqual(run.dispatch(self.root), 'short-proof-no-host')
            from research.company_profile import reads
            self.assertEqual(Path(reads.__file__).resolve(), REPO/'research/company_profile/reads.py')
            dispatch.assert_called_once()

    def test_prospective_manifest_current_and_stale(self):
        """Tiny metadata fixture: no app/PDF/native source copies or real authority."""
        card = self.root/'metadata'
        here = card/'engineering'
        pdf = self.put('tiny-source.json', dict(fixture='not a real report'))
        native = self.put('tiny-native.json', dict(fixture='no semantic output'))
        template = self.put(here/'template.json', dict(authorization_status='planned', approval_reference=''))
        order = self.frozen['order']
        cohort = self.put(card/'source/cohort.json', dict(order=order, companies=[dict(
            instrument_id=code, source_pdf=str(pdf), document_version=run.sha(pdf)) for code in order]))
        index = self.put(here/'plans-index.json', dict(cohort_sha256=run.sha(cohort), plans=[dict(
            instrument_id=code, path='engineering/template.json', sha256=run.sha(template)) for code in order]))
        self.put(card/'source/cache-index.json', dict(input_cohort_sha256=run.sha(cohort), assets={
            code:dict(artifact_path=str(native), artifact_sha256=run.sha(native)) for code in order}))
        references = self.put(card/'reference-freeze.json', dict(references={}))
        historic = self.put(here/'seal-manifest.json', dict(files={'old.py':'old digest'}))
        historic_hash = run.sha(historic)
        manifest = dict(state='proposed', scope=run.REPAIR_SCOPE, files={},
            cohort_sha256=run.sha(cohort), plans_index_sha256=run.sha(index),
            reference_freeze_sha256=run.sha(references))
        prospective = self.put('prospective-current-manifest.json', manifest)
        with patch.object(run, 'HERE', here), patch.object(run, 'CARD', card), \
             patch.object(run, 'identities', return_value={}), \
             patch.object(run.shutil, 'copyfile', side_effect=AssertionError('no actual source copy')):
            root = self.root/'new-planned-seal'
            root.mkdir(mode=0o700)
            self.assertEqual(run.seal(root, manifest_file=prospective)['plans'], 20)
            frozen = run.read(root/'seal.json')
            self.assertEqual(frozen['authorization_status'], 'planned')
            self.assertFalse((root/'approval.json').exists())
            self.assertEqual(frozen['source_bindings'][str(prospective)], run.sha(prospective))
            for key in ('files', 'cohort_sha256', 'plans_index_sha256', 'reference_freeze_sha256'):
                self.put(prospective, dict(manifest, **{key:{'stale.py':'stale'} if key=='files' else 'stale'}))
                rejected = self.root/('stale-'+key)
                rejected.mkdir(mode=0o700)
                with self.assertRaises(ValueError):
                    run.seal(rejected, manifest_file=prospective)
                self.assertFalse((rejected/'app').exists())
            default = self.root/'old-default'
            default.mkdir(mode=0o700)
            with self.assertRaises(ValueError):
                run.seal(default)
        self.assertEqual(run.sha(historic), historic_hash)


if __name__ == '__main__':
    sys.addaudithook(offline)
    unittest.main(verbosity=2)
