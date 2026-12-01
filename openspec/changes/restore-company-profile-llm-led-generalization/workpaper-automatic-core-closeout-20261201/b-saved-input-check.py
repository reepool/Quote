"""Compare original GF/GH/GI wires with current ordinary navigation, without sends.

Only report metadata, existing source caches and original wire inputs are read.
A references, prior safe profile prose and answer-bearing gap reasons are not read.
This mechanically checks availability, not source semantics or future model selection.
"""
from __future__ import annotations

import gzip
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('six_gj_saved_input_operator', HERE / 'b-operator.py')
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)


def wire_input(directory, stock, number, *, enrich=False):
    folder = directory / 'execution' / stock
    path = folder / ('wires' if enrich else 'run/wires') / f'{number:03d}.json'
    wire = op.read(path)
    return path, wire, json.loads(wire['request']['messages'][-1]['content'])


def summarize_input(path, wire, payload):
    scope = payload.get('reading_scope') or {}
    return dict(path=str(path), wire_sha256=op.sha(path), model=wire['request']['model'],
        has_targeted_reading='targeted_reading' in payload,
        supplied_source_characters=len(payload.get('source_text', '')),
        source_text_sha256=op.jd(payload.get('source_text', '')),
        supplied_sections=scope.get('sections', []),
        candidate_fields=list(payload),
        target_only_mode='targeted_reading' in payload)


def main():
    from research.company_profile.models import ReportIdentity
    from research.company_profile.workpaper_llm import run_workpaper
    from research.company_profile.workpaper_sections import index_sections

    class StopAtNavigation(Exception):
        pass

    class Capture:
        offline_only = True
        def workpaper_request(self, **kwargs):
            self.request = kwargs
            raise StopAtNavigation

    results = []
    with op.gh.offline():
        for row in op.read(op.PLAN)['sources']:
            stock = row['instrument_id']
            artifact = json.loads(gzip.decompress(Path(row['cache_path']).read_bytes()))
            pages = artifact['pages']
            report = ReportIdentity(instrument_id=stock, report_id=row['asset_id'],
                document_version=row['document_version'], report_period=row['report_period'], published_at=row['published_at'])
            current = {**op.identity(), 'execution_mode': 'offline_fake'}
            provider = Capture()
            try:
                run_workpaper(report=report, pages=pages, processing_identity=current,
                    provider=provider, work_id='6gj-offline-navigation-only')
            except StopAtNavigation:
                pass
            request = provider.request
            body = request['payload']
            index = index_sections(pages)
            assert len(body['sections']) == len(index)
            assert not {'targeted_reading', 'workpaper_enrichment', 'previous_profile', 'draft', 'reference'} & body.keys()
            prior = op.GH if stock in op.gh.STOCKS[:4] else op.GF
            # op.gh.STOCKS is adapted to all6, so select historical folder by existence.
            if not (prior / 'execution' / stock).is_dir():
                prior = op.GF
            nav_path, nav_wire, nav = wire_input(prior, stock, 1)
            path, wire, extraction = wire_input(prior, stock, 2)
            result = dict(instrument_id=stock, document_version=row['document_version'],
                current_navigation=dict(indexed_sections=len(index), supplied_sections=len(body['sections']),
                    deeper_than_level3=sum(s.level > 3 for s in index),
                    payload_sha256=op.jd(body), instructions_sha256=op.jd(request['instructions']),
                    ordinary_no_targets=True),
                previous_ordinary_navigation=dict(path=str(nav_path), sha256=op.sha(nav_path),
                    supplied_sections=len(nav['sections']), has_targeted_reading='targeted_reading' in nav),
                previous_ordinary_extraction=summarize_input(path, wire, extraction))
            if stock in ('601688.SH', '000750.SZ', '000058.SZ'):
                gi_path, gi_wire, gi_extract = wire_input(op.GI, stock, 2, enrich=True)
                result['GI_targeted_extraction'] = summarize_input(gi_path, gi_wire, gi_extract)
                assert 'targeted_reading' in gi_extract and 'targeted_reading' not in extraction
            results.append(result)
        op.save(HERE / 'b-saved-input-check.json', dict(task='6.GJ', new_model_calls=0,
            current_identity=op.identity(), ordinary_vs_targeted=results, protection=op.protected(),
            conclusions=[
                'Current v24/v18 ordinary navigation supplies every indexed level, with no enrichment goal or A answer input.',
                'GI real sources/answers were produced with targeted_reading; they prove targeted recovery only, not ordinary selection.',
                'Supplied chapter/metric presence does not prove complete earning meaning or correct responsibilities; A judges actual ordinary outputs.',
                'GG/GH stage/local-isolation fixes remain current; no additional evidenced P0-P3 application defect identified in this investigation.'
            ]))
    print(json.dumps(dict(task='6.GJ', reports=len(results), state='checked', new_model_calls=0,
        current_section_counts={r['instrument_id']: r['current_navigation']['supplied_sections'] for r in results}), ensure_ascii=False))


if __name__ == '__main__':
    main()
