"""HF3 actual saved JS source preflight only; no invented semantic responses.

HF_B2_TMP is an owned QuoteBak scratch. Default inputs are the persistent JS
context and hash-pinned canonical native cache; the cleaned HE runtime is not
needed. HF_HE_RUNTIME is optional, only for the earlier extra legacy case.
Network/process audit blocks calls; all writes stay inside disposable scratch.
"""
from __future__ import annotations

import copy
import base64
import gzip
import hashlib
import importlib.util
import json
import logging
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

REPO = Path('/home/python/Quote')
BAK = REPO/'data/QuoteBak'
HE = Path(os.environ['HF_HE_RUNTIME']).resolve() if os.environ.get('HF_HE_RUNTIME') else None
CONTEXT = Path(__file__).with_name('js-source-context.json')
TMP = Path(os.environ['HF_B2_TMP']).resolve(strict=True)
if not TMP.is_relative_to(BAK) or not TMP.name.startswith(('b2-hf-js-', 'company-profile-6hf-b2-js-')):
    raise ValueError('requires owned HF QuoteBak scratch')
PROOF = {}


def audit(event, args):
    if event.startswith('socket.') or event in {'subprocess.Popen', 'os.system', 'os.posix_spawn'}:
        raise PermissionError('HF3 prohibits network/providers/processes')
    if event == 'open' and isinstance(args[0], (str, bytes, os.PathLike)):
        path = Path(args[0]).resolve()
        if HE is None and path.is_relative_to(BAK) and not path.is_relative_to(TMP):
            raise PermissionError('persistent replay cannot read HE or any other QuoteBak runtime')
        if any(c in (args[1] or '') for c in 'wax+') or (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            if not path.is_relative_to(TMP):
                raise PermissionError('HF3 writes only isolated scratch')
    if event in {'os.mkdir', 'os.remove', 'os.rmdir', 'os.rename'}:
        if not Path(args[0]).resolve().is_relative_to(TMP):
            raise PermissionError('HF3 cannot mutate original source/runtime')


sys.addaudithook(audit)
os.environ['QUOTE_DEV_LOG_DIR'] = str(TMP/'logs')
helper_path = REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/engineering/live_operator.py'
spec = importlib.util.spec_from_file_location('hf3_original_bootstrap', helper_path)
helper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helper)
helper.bootstrap(REPO, TMP)

from research.company_profile import workpaper_review as owner
from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileStageRuntime, _WorkState
from research.company_profile.workpaper import CompanyProfileWorkpaper


def read(path):
    return json.loads(path.read_text())


class SourceConsistency(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        context = read(CONTEXT)
        proof = read(CONTEXT.with_name('b2-source-consistency-result.json'))
        if hashlib.sha256(CONTEXT.read_bytes()).hexdigest() != proof['actual_saved_positive']['persistent_context_sha256']:
            raise ValueError('persistent JS context hash differs from evidence')
        compressed = base64.b64decode(context['review_seed_gzip_base64'], validate=True)
        if hashlib.sha256(compressed).hexdigest() != context['compressed_seed_sha256']:
            raise ValueError('compressed original seed hash differs')
        seed_bytes = gzip.decompress(compressed)
        if hashlib.sha256(seed_bytes).hexdigest() != context['review_seed_json_sha256']:
            raise ValueError('original seed bytes hash differs')
        cls.checkpoint = copy.deepcopy(context['checkpoint_metadata'])
        cls.checkpoint['review_seed'] = json.loads(seed_bytes)
        cls.checkpoint['workpaper_receipts'] = copy.deepcopy(context['workpaper_receipts'])
        cls.paper = CompanyProfileWorkpaper.model_validate(cls.checkpoint['review_seed'])
        if owner.workpaper_hash(cls.paper) != context['expected_workpaper_sha256']:
            raise ValueError('persistent original workpaper identity differs')
        cls.receipts = cls.checkpoint['workpaper_receipts']
        native_path = Path(context['native_cache']['artifact_path'])
        native_bytes = native_path.read_bytes()
        if hashlib.sha256(native_bytes).hexdigest() != context['native_cache']['artifact_sha256']:
            raise ValueError('canonical native cache bytes differ')
        native = json.loads(gzip.decompress(native_bytes))
        if native['source_content_hash'] != cls.paper.report.document_version:
            raise ValueError('canonical native cache belongs to another report')
        cls.native = native['pages']  # Reconstruct in memory, never archive/copy full native pages.
        cls.pdf = cls.checkpoint['source_pdf_path']
        cls.selection = next(r for r in cls.receipts if r['purpose'] == 'select_profile_sections')
        cls.pinned = [CONTEXT, native_path]
        cls.hashes = {str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in cls.pinned}
        PROOF['original_HE_runtime_required'] = False
        PROOF['persistent_context_and_canonical_cache_verified'] = True

    @classmethod
    def tearDownClass(cls):
        unchanged = all(hashlib.sha256(Path(p).read_bytes()).hexdigest() == digest for p,digest in cls.hashes.items())
        PROOF['persistent_context_and_canonical_cache_unchanged'] = unchanged
        if not unchanged:
            raise AssertionError('original source/runtime changed')

    def invoke(self, *, paper=None, receipts=None, native=None, report=None):
        return owner.seed_material(self.paper if paper is None else paper,
            report=self.paper.report if report is None else report, source_pdf_path=self.pdf,
            real=True, native_pages=self.native if native is None else native,
            preserve_review_hash=True, selection_receipts=self.receipts if receipts is None else receipts)

    def test_actual_bound_selection_restores_original_pages(self):
        expected = tuple(self.selection['response_payload']['selected_section_ids'])
        self.assertEqual(len(expected), 24)
        self.assertEqual(len(self.paper.reading_scope.sections), 16)
        self.assertGreater(len(self.paper.generation.selection.section_ids), len(expected))
        with patch.object(owner, 'extract_selected_layout', wraps=owner.extract_selected_layout) as extract:
            paper, packet, pages = self.invoke()
        self.assertEqual(tuple(s.section_id for s in extract.call_args.kwargs['section_bounds']), expected)
        self.assertEqual(owner.workpaper_hash(paper), owner.workpaper_hash(self.paper))
        self.assertEqual(packet.evidence, self.paper.evidence)
        paper.validate_pages(pages)
        page43 = next(p for p in pages if p['page'] == 43)
        quote = next(e for e in paper.evidence if e.evidence_id == 'source-0024').source_spans[0].quote
        self.assertEqual(page43['text'], quote)
        self.assertEqual(len(quote), 1467)
        PROOF['actual_positive'] = dict(selected_bounds=24, offered_heading_ids=len(self.paper.generation.selection.section_ids),
            retained_scope=16, checked_pages=len(pages), source24_characters=len(quote),
            exact_all_spans=True, workpaper_hash_unchanged=True, method=page43['extraction_method'])

    def test_legacy_without_receipts_keeps_exact_rejection(self):
        for receipts in (None, []):
            with self.subTest(receipts=receipts):
                with self.assertRaisesRegex(ValueError, 'source span does not match supplied page: source-0024'):
                    owner.seed_material(self.paper, report=self.paper.report, source_pdf_path=self.pdf,
                        real=True, native_pages=self.native, preserve_review_hash=True,
                        selection_receipts=receipts)

    def test_empty_legacy_receipts_preserve_valid_real_seed(self):
        if HE is None:
            self.skipTest('optional extra603181 legacy case was proven11/11; not part of minimal persistent JS context')
        code = '603181.SH'
        base = HE/'companies'/code
        work_id = read(base/'business-terminal.json')['first_work_ids'][0]
        paper = CompanyProfileWorkpaper.model_validate(read(base/'output/company_profile_common_core.v1'/f'{work_id}.json')['workpaper'])
        native_info = read(HE/'seal.json')['native'][code]
        native = json.loads(gzip.decompress(Path(native_info['artifact_path']).read_bytes()))['pages']
        for receipts in (None, []):
            with self.subTest(receipts=receipts):
                rebound, packet, pages = owner.seed_material(paper, report=paper.report,
                    source_pdf_path=native_info['source_pdf'], real=True, native_pages=native,
                    preserve_review_hash=True, selection_receipts=receipts)
                rebound.validate_pages(pages)
                self.assertEqual(owner.workpaper_hash(rebound), owner.workpaper_hash(paper))
                self.assertEqual(packet.evidence, paper.evidence)
        PROOF['empty_and_none_legacy_receipts'] = 'actual603181 seed passes; actual600919 mismatch still rejects'

    def test_effective_compact_receipt_wins_over_earlier_selection(self):
        # Receipt routing/lineage case only, using actual saved selection data;
        # this does not claim a new actual model compression run.
        receipts = copy.deepcopy(self.receipts)
        active = next(r for r in receipts if r['purpose'] == 'select_profile_sections')
        earlier = copy.deepcopy(active)
        extra = next(sid for sid in self.paper.generation.selection.section_ids
                     if sid not in earlier['response_payload']['selected_section_ids'])
        earlier['response_payload']['selected_section_ids'].append(extra)
        earlier['raw_content'] = json.dumps(earlier['response_payload'], ensure_ascii=False)
        earlier['response_hash'] = hashlib.sha256(earlier['raw_content'].encode()).hexdigest()
        active['request_id'] += ':compact'
        receipts.insert(0, earlier)
        call = self.paper.generation.selection.model_copy(update={'request_id':active['request_id']})
        paper = self.paper.model_copy(update={'generation':self.paper.generation.model_copy(update={'selection':call})})
        with patch.object(owner, 'extract_selected_layout', wraps=owner.extract_selected_layout) as extract:
            self.invoke(paper=paper, receipts=receipts)
        self.assertEqual(tuple(s.section_id for s in extract.call_args.kwargs['section_bounds']),
            tuple(self.selection['response_payload']['selected_section_ids']))
        active['raw_content'] += ' '
        with self.assertRaisesRegex(ValueError, 'complete and hash-bound'):
            self.invoke(paper=paper, receipts=receipts)
        PROOF['effective_compact_receipt'] = 'generation request_id selected,24 bounds; tampered active refuses fallback to earlier'

    def test_selection_receipt_tampering_rejected(self):
        cases = ('raw', 'payload', 'request_hash', 'response_hash', 'model', 'reasoning_effort', 'finish_reason', 'contract_status', 'missing', 'duplicate')
        for case in cases:
            with self.subTest(case=case):
                receipts = copy.deepcopy(self.receipts)
                item = next(r for r in receipts if r['purpose'] == 'select_profile_sections')
                if case == 'raw':
                    item['raw_content'] += ' '
                elif case == 'payload':
                    item['response_payload']['selected_section_ids'] = ['section-999999']
                elif case == 'missing':
                    receipts.remove(item)
                elif case == 'duplicate':
                    receipts.append(copy.deepcopy(item))
                else:
                    item[case] = 'tampered'
                with self.assertRaises(ValueError):
                    self.invoke(receipts=receipts)
        PROOF['receipt_tamper_cases_rejected'] = list(cases)

    def test_unknown_and_narrowed_bound_selection_rejected(self):
        for ids in (['section-999999'], self.selection['response_payload']['selected_section_ids'][:1]):
            with self.subTest(ids=ids):
                receipts = copy.deepcopy(self.receipts)
                item = next(r for r in receipts if r['purpose'] == 'select_profile_sections')
                item['response_payload']['selected_section_ids'] = ids
                item['raw_content'] = json.dumps(item['response_payload'], ensure_ascii=False)
                item['response_hash'] = hashlib.sha256(item['raw_content'].encode()).hexdigest()
                call = self.paper.generation.selection.model_copy(update={'response_hash':item['response_hash']})
                paper = self.paper.model_copy(update={'generation':self.paper.generation.model_copy(update={'selection':call})})
                with self.assertRaisesRegex(ValueError, 'unknown section IDs|native index or saved scope'):
                    self.invoke(paper=paper, receipts=receipts)

    def test_bound_padding_alias_reuses_B1_report_local_consumer(self):
        # Structural alias only: preserve actual saved payload facts/choices,
        # not a fabricated semantic response or a new model-quality observation.
        receipts = copy.deepcopy(self.receipts)
        item = next(r for r in receipts if r['purpose'] == 'select_profile_sections')
        item['response_payload']['selected_section_ids'] = [sid.replace('section-', 'section-0', 1)
            for sid in item['response_payload']['selected_section_ids']]
        item['raw_content'] = json.dumps(item['response_payload'], ensure_ascii=False)
        item['response_hash'] = hashlib.sha256(item['raw_content'].encode()).hexdigest()
        call = self.paper.generation.selection.model_copy(update={'response_hash':item['response_hash']})
        paper = self.paper.model_copy(update={'generation':self.paper.generation.model_copy(update={'selection':call})})
        with patch.object(owner, 'extract_selected_layout', wraps=owner.extract_selected_layout) as extract:
            self.invoke(paper=paper, receipts=receipts)
        self.assertEqual(tuple(s.section_id for s in extract.call_args.kwargs['section_bounds']),
            tuple(self.selection['response_payload']['selected_section_ids']))
        self.assertEqual(self.selection['raw_content'], self.receipts[0]['raw_content'])
        PROOF['B1_consumer_reused'] = True

    def test_quote_tampering_still_fails_literal_binding(self):
        evidence = list(self.paper.evidence)
        i = next(i for i,e in enumerate(evidence) if e.evidence_id == 'source-0024')
        span = evidence[i].source_spans[0]
        evidence[i] = evidence[i].model_copy(update={'source_spans':(span.model_copy(update={'quote':'X'+span.quote[1:]}),)})
        paper = self.paper.model_copy(update={'evidence':tuple(evidence)})
        with self.assertRaisesRegex(ValueError, 'source span does not match supplied page: source-0024'):
            self.invoke(paper=paper)

    def test_native_tampering_still_fails_literal_binding(self):
        pages = copy.deepcopy(self.native)
        page = next(p for p in pages if int(p.get('page', p.get('page_number'))) == 43)
        page['text'] = 'X'+page['text'][1:]
        with self.assertRaisesRegex(ValueError, 'source span does not match supplied page: source-0024'):
            self.invoke(native=pages)

    def test_report_and_pdf_hash_checks_unchanged(self):
        other = self.paper.report.model_copy(update={'instrument_id':'600000.SH'})
        with self.assertRaisesRegex(ValueError, 'review seed must be'):
            self.invoke(report=other)
        wrong_hash = self.paper.report.model_copy(update={'document_version':'f'*64})
        with self.assertRaisesRegex(ValueError, 'PDF hash differs'):
            self.invoke(paper=self.paper.model_copy(update={'report':wrong_hash}), report=wrong_hash)

    def test_saved_checkpoint_hydrates_through_original_runtime_to_review_boundary(self):
        class BoundaryReached(Exception):
            pass
        writer = CompanyProfileResearchWriter(TMP/'runtime-check')
        runtime = CompanyProfileStageRuntime(writer=writer, provider=None)
        state = _WorkState(work_id=self.checkpoint['work_id'])
        path = runtime._work_checkpoint_path(state.work_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.checkpoint, ensure_ascii=False))
        runtime._hydrate(state)
        state.pages = tuple(self.native)  # Original canonical source dependency, not a serialized full-native copy.
        self.assertEqual(state.processing_identity['execution_mode'], 'provider')
        with patch.object(owner, 'review_workpaper', side_effect=BoundaryReached('zero-model boundary')) as review:
            with self.assertRaises(BoundaryReached):
                runtime._semantic(state)
            review.assert_called_once()
        self.assertEqual(owner.workpaper_hash(state.workpaper), owner.workpaper_hash(self.paper))
        state.workpaper.validate_pages(state.pages)
        PROOF['original_runtime_boundary'] = dict(disk_hydration=True, actual_saved_seed=True,
            canonical_pages_loaded_in_memory=True, source_preflight_complete=True,
            stopped_before_review=True, provider_calls=0)


if __name__ == '__main__':
    result = unittest.main(verbosity=2, exit=False).result
    logging.shutdown()
    print(json.dumps(dict(PROOF, tests_run=result.testsRun, failures=len(result.failures),
        errors=len(result.errors), successful=result.wasSuccessful(),
        new_LLM_HTTP_DNS_task_starts=0), ensure_ascii=False))
    sys.exit(0 if result.wasSuccessful() else 1)
