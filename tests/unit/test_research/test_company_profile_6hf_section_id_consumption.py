"""6.HF B1: narrow offline controls; no fabricated extraction/LLM completion."""
from __future__ import annotations

import copy
import hashlib
import json
import unittest


class ExtractionInputReady(BaseException):
    """Stop at the original extraction input, without returning any draft."""


class ReplaySelection:
    offline_only = True

    def __init__(self, *selections):
        self.selections = list(selections)
        self.calls = []

    def workpaper_request(self, **kwargs):
        self.calls.append(kwargs)
        if kwargs['purpose'] == 'select_profile_sections':
            return self.selections.pop(0)
        if kwargs['purpose'] != 'extract_profile_workpaper':
            raise AssertionError('unexpected local replay purpose')
        raise ExtractionInputReady


class SectionIds(unittest.TestCase):
    def selection(self, *ids):
        return {'selected_section_ids': list(ids), 'rationale': 'fixture selection',
                'deferred': ['other scopes remain unread'], 'stop_reason': 'bounded fixture'}

    def section(self, sid):
        from research.company_profile.workpaper_sections import IndexedSection

        return IndexedSection(section_id=sid, section_path=('fixture title',), start_page=1,
                              end_page=1, start_offset=0, end_offset=10, characters=10, level=0)

    def test_unique_padding_aliases_and_duplicate_effective_id_keep_raw_unchanged(self):
        from research.company_profile.workpaper_sections import (
            SectionSelection,
            canonicalize_section_selection,
        )

        raw = self.selection('section-01062', 'section-01270', 'section-1062')
        before = copy.deepcopy(raw)
        effective = canonicalize_section_selection(
            [self.section('section-1062'), self.section('section-1270')], SectionSelection.model_validate(raw))
        self.assertEqual(effective.selected_section_ids, ('section-1062', 'section-1270'))
        self.assertEqual(raw, before)
        self.assertEqual(effective.rationale, raw['rationale'])
        self.assertEqual(list(effective.deferred), raw['deferred'])

    def test_exact_ids_win_but_ambiguous_alias_is_rejected(self):
        from research.company_profile.workpaper_sections import (
            SectionSelection,
            canonicalize_section_selection,
        )

        index = [self.section('section-1062'), self.section('section-01062')]
        exact = SectionSelection.model_validate(self.selection('section-01062'))
        self.assertEqual(canonicalize_section_selection(index, exact), exact)
        with self.assertRaisesRegex(ValueError, 'ambiguous'):
            canonicalize_section_selection(index, SectionSelection.model_validate(self.selection('section-001062')))

    def test_unknown_or_nonpadding_changes_remain_rejected(self):
        from research.company_profile.workpaper_sections import (
            SectionSelection,
            canonicalize_section_selection,
        )

        for bad in ('section-01063', 'section-1062x', 'section+1062', 'Section-1062',
                    'section-1062.0', 'section-１０６２', ' section-1062', '营业收入和成本'):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, 'unknown section IDs'):
                canonicalize_section_selection([self.section('section-1062')],
                    SectionSelection.model_validate(self.selection(bad)))

    def run_to_input(self, *, reselect=False, resume=False):
        from research.company_profile.models import ReportIdentity
        from research.company_profile.workpaper_llm import (
            run_workpaper,
            workpaper_processing_identity,
        )
        from research.company_profile.workpaper_sections import index_sections

        pages = ({'page': 1, 'text': '一、经营业务\n' + '甲' * 100 + '\n二、收入分析\n' + '乙' * 100},)
        index = index_sections(pages)
        canonical = [item.section_id for item in index]
        self.assertEqual(len(canonical), 2)
        alias = lambda sid: 'section-0' + sid.removeprefix('section-')
        selected = self.selection(*(alias(sid) for sid in canonical))
        before = copy.deepcopy(selected)
        report = ReportIdentity(instrument_id='600000.SH', report_id='6hf-offline',
            document_version='fixture-only', report_period='2025-12-31', published_at='2026-04-01T00:00:00Z')
        identity = workpaper_processing_identity(real=False)
        provider = ReplaySelection(selected, self.selection(alias(canonical[0])))
        extra = {}
        if reselect:
            identity['max_selected_total_characters'] = 50
        if resume:
            raw = json.dumps(selected)
            failed = '{"elements":'
            saved = {'document_version': report.document_version, 'selection_response': selected,
                'selection_receipt': {'purpose': 'select_profile_sections', 'request_id': 'retained-selection',
                    'contract_status': 'accepted', 'finish_reason': 'stop', 'raw_content': raw,
                    'response_hash': hashlib.sha256(raw.encode()).hexdigest(), 'response_payload': selected},
                'failed_response': {'content': failed, 'content_sha256': hashlib.sha256(failed.encode()).hexdigest(),
                                    'finish_reason': 'stop'}}
            saved_before = copy.deepcopy(saved)
            identity['workpaper_extraction_resume_hash'] = hashlib.sha256(
                json.dumps(saved, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
            extra['extraction_resume'] = saved
        with self.assertRaises(ExtractionInputReady):
            run_workpaper(report=report, pages=pages, processing_identity=identity,
                          provider=provider, work_id='6hf-offline', **extra)
        effective = [row['section_id'] for row in provider.calls[-1]['payload']['reading_scope']['sections']]
        self.assertEqual(effective, canonical[:1] if reselect else canonical)
        self.assertEqual(selected, before)
        if reselect:
            self.assertEqual(provider.calls[1]['payload']['prior_selected_section_ids'], canonical)
        if resume:
            self.assertEqual([call['purpose'] for call in provider.calls], ['extract_profile_workpaper'])
            self.assertEqual(saved, saved_before)
            self.assertEqual(provider.calls[0]['payload']['format_recovery']['prior_response'], failed)

    def test_initial_selection_consumes_effective_ids_through_packet(self):
        self.run_to_input()

    def test_reselection_uses_canonical_prior_and_effective_packet_ids(self):
        self.run_to_input(reselect=True)

    def test_hash_bound_resume_preserves_raw_selection_and_consumes_canonical_ids(self):
        self.run_to_input(resume=True)
