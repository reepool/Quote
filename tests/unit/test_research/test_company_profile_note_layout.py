"""Opt-in PDF note markers: structural corroboration, no numeric repair."""
import re

import pytest

from research.document_processing.pdf.core import _separate_layout_note_markers
from research.company_profile.workpaper_sections import build_section_packet,index_sections
from tests.unit.test_research.test_company_profile_workpaper import _report,_selection,PAGES


class GlyphPage:
    def __init__(self,*,definition=True,raised=True,small=True,prefix='Items',ambiguous=False):
        self.spans=[(prefix,100,500,12),('2',130,504 if raised else 500,8 if small else 12),
            ('12.34',134,500,12),('2',50,100,6),('Explanation of note',55,100,6)]
        self.definition=definition;self.layout=prefix+'212.34    45.67'
        if ambiguous:self.layout+='\n'+self.layout
    def extract_text(self,*,visitor_text):
        for text,x,y,size in self.spans:visitor_text(text,[1,0,0,1,0,0],[1,0,0,1,x,y],None,size)
        return '2 Explanation of note'if self.definition else 'ordinary table text'


def test_only_marker_changes_body_and_other_columns_unchanged():
    p=GlyphPage();new,notes=_separate_layout_note_markers(p,p.layout)
    assert new=='Items[注2]12.34    45.67'and not notes
    assert new.replace('[注2]','2')==p.layout


@pytest.mark.parametrize('options',[{'definition':False},{'raised':False},{'small':False},{'prefix':'x'},{'prefix':'10'}])
def test_small_table_digits_and_formula_or_uncorroborated_superscripts_not_guessed(options):
    page=GlyphPage(**options)
    assert _separate_layout_note_markers(page,page.layout)==(page.layout,())


def test_ambiguous_layout_anchor_kept_verbatim_with_limitation():
    page=GlyphPage(ambiguous=True);text,notes=_separate_layout_note_markers(page,page.layout)
    assert text==page.layout and notes and '不可'in notes[0]


def test_new_packet_version_and_inline_warning_old_packet_unchanged():
    source=[dict(p)for p in PAGES]
    source[1]['layout_limitation']='脚注排版候选无法唯一绑定；不得强制标准化。'
    index=index_sections(PAGES);selection=_selection(index)
    old=build_section_packet(_report(),source,index,selection,remap_layout=True)
    new=build_section_packet(_report(),source,index,selection,remap_layout=True,preserve_note_markers=True)
    assert old.reading_scope.transcription_version=='shared-pdf-layout-with-native-fallback.v2'
    assert new.reading_scope.transcription_version=='shared-pdf-layout-with-native-fallback.structured-notes.v3'
    assert '脚注排版候选无法唯一绑定'not in old.model_text()
    assert '脚注排版候选无法唯一绑定'in new.model_text()
    assert new.reading_scope.unread_or_deferred==old.reading_scope.unread_or_deferred


def test_new_packet_without_warning_still_has_distinct_transcription_identity():
    index=index_sections(PAGES);selection=_selection(index)
    old=build_section_packet(_report(),PAGES,index,selection,remap_layout=True)
    new=build_section_packet(_report(),PAGES,index,selection,remap_layout=True,preserve_note_markers=True)
    assert old.reading_scope.transcription_version=='shared-pdf-pypdf-layout.v1'
    assert new.reading_scope.transcription_version=='shared-pdf-pypdf-layout.structured-notes.v1'


def test_actual_v8_extraction_request_sees_inline_layout_note_warning(monkeypatch,tmp_path):
    import hashlib
    from research.company_profile import workpaper_llm
    from tests.unit.test_research.test_company_profile_workpaper import _Provider,_draft
    pdf=tmp_path/'source.pdf';pdf.write_bytes(b'%PDF-controlled-selected-source')
    report=_report().model_copy(update={'document_version':hashlib.sha256(pdf.read_bytes()).hexdigest()})
    pages=[dict(p)for p in PAGES]
    pages[1]['layout_limitation']='脚注排版候选无法唯一绑定，保留原字形，不可强制标准化。'
    index=index_sections(PAGES);choice=_selection(index)
    packet=build_section_packet(report,pages,index,choice,remap_layout=True,skip_unlocatable_sections=True,preserve_note_markers=True)
    seen=[]
    def selected(*args,**kwargs):
        seen.append(kwargs);return tuple(pages)
    monkeypatch.setattr(workpaper_llm,'extract_selected_layout',selected)
    class Provider(_Provider):
        def workpaper_request(self,**kwargs):
            super().workpaper_request(**kwargs)
            return choice.model_dump(mode='json')if kwargs['purpose']=='select_profile_sections'else _draft(packet).model_dump(mode='json')
    provider=Provider()
    result=workpaper_llm.run_workpaper(report=report,pages=PAGES,processing_identity=workpaper_llm.workpaper_processing_identity(real=False),
        provider=provider,work_id='v8-source-request',source_pdf_path=str(pdf))
    assert result and seen[0]['preserve_note_markers']is True
    request=next(c for c in provider.calls if c['purpose']=='extract_profile_workpaper')
    assert '脚注排版候选无法唯一绑定'in request['payload']['source_text']
    assert request['payload']['reading_scope']['transcription_version']=='shared-pdf-layout-with-native-fallback.structured-notes.v3'



def test_selected_workpaper_layout_runs_with_structured_notes_in_worker(monkeypatch):
    from research.company_profile.workpaper_sections import extract_selected_layout
    from research.document_processing.pdf import NativeWorkerPool, PypdfNativeAdapter
    from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes

    content = _pdf_bytes(["Unselected page", "Report revenue and its associated expenses 123.45"])
    expected = PypdfNativeAdapter(
        extraction_mode="layout", preserve_note_markers=True,
    ).extract(content, target_pages=(2,))

    def reject_parent_parser(*args, **kwargs):
        pytest.fail("the parent process must not parse the document")

    worker_extract = NativeWorkerPool.extract

    def check_worker_result(pool, *args, **kwargs):
        result = worker_extract(pool, *args, **kwargs)
        assert result.engine_version.endswith(".structured-notes.v1")
        return result

    monkeypatch.setattr(PypdfNativeAdapter, "extract", reject_parent_parser)
    monkeypatch.setattr(NativeWorkerPool, "extract", check_worker_result)
    pages = extract_selected_layout(content, (2,), preserve_note_markers=True)
    assert [page["page"] for page in pages] == [2]
    assert pages[0]["text"] == expected.pages[0].text
    assert pages[0]["extraction_method"] == "shared-pdf-pypdf-layout.structured-notes.v1"



def test_official_annual_report_source_retains_selected_table_layout(monkeypatch, tmp_path):
    from types import SimpleNamespace

    from pypdf import PdfReader

    from research.company_profile.operations import OfficialAnnualReportPageSource
    from research.document_processing import annual_report_pdf_artifacts
    from tests.unit.test_research.test_business_profile_pdf_artifacts import _pdf_bytes

    path = tmp_path / "report.pdf"
    path.write_bytes(_pdf_bytes(["Unselected native text", "Current and prior amounts 12.34 56.78"]))
    native_text = "房地产销售收入分项列示如下"
    artifact = SimpleNamespace(
        source_pdf_path=path,
        pages=[
            SimpleNamespace(page_number=1, text="Unselected native text", native_text_status="extracted"),
            SimpleNamespace(page_number=2, text=native_text, native_text_status="extracted"),
        ],
    )
    monkeypatch.setattr(
        annual_report_pdf_artifacts, "ensure_archived_pdf_page_artifact",
        lambda *args, **kwargs: {"artifact": artifact},
    )
    report = _report()
    asset = {
        "source_asset_id": report.report_id, "instrument_id": report.instrument_id,
        "report_period": report.report_period, "published_at": report.published_at,
        "content_hash": report.document_version, "archive_path": str(path),
    }
    repository = SimpleNamespace(shared_asset_access=True, get_bound_source_asset=lambda item: asset)
    source = OfficialAnnualReportPageSource(repository)
    item = {"processing_identity": {"reading_strategy": "full_report"}}
    pages = source(item)["pages"]
    assert "layout_text" not in pages[0]
    assert pages[1]["text"] == native_text
    assert pages[1]["layout_text"] == PdfReader(path).pages[1].extract_text(extraction_mode="layout")

    path.write_bytes(b"%PDF-truncated")
    assert source(item) is None
