"""Read terminal6.GA original-owner artifacts; persist accounting, never send models."""
from __future__ import annotations

import fcntl
import importlib.util
from pathlib import Path
import shutil
import sqlite3
import tempfile

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location('six_ga_collect_operator', HERE/'b-complete-auto-operator.py')
OP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(OP)


def collect():
    from research.company_profile.reads import CompanyProfileReadService
    OP.adapter().environment()
    plan = OP.read(OP.PLAN)
    terminal = OP.read(OP.CHECKPOINT/'group-result.json')
    temporary = Path(plan['roots']['temporary_db'])
    assert temporary.parent == OP.ROOT/'data/QuoteBak' and temporary.is_dir()
    assert not (HERE/'b-resource-summary.json').exists(), 'authoritative collection already persisted'
    with Path(plan['single_run_lock']).open('a+') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        protection = OP.protected()
        reader = CompanyProfileReadService(OP.OUTPUT)
        stocks = plan['ordered_stocks']
        queried = reader.query(stocks)
        fresh_query = CompanyProfileReadService(OP.OUTPUT).query(stocks)
        assert queried == fresh_query
        annual = {stock: reader.research_profile(stock) for stock in stocks}
        assert annual == {stock: CompanyProfileReadService(OP.OUTPUT).research_profile(stock) for stock in stocks}
        export_root = Path(tempfile.mkdtemp(prefix='collect-export-', dir=temporary))
        exporter = reader.export(stocks, export_directory=export_root)
        exported = {v['instrument_id']: v for v in OP.read(export_root/'annual_profiles.json')['profiles']} if (export_root/'annual_profiles.json').is_file() else {}
        consistency, resource, sources, owners = [], [], [], []
        for source in plan['sources']:
            stock = source['instrument_id']; run = OP.CHECKPOINT/stock/'run'
            profile = annual[stock]
            final_path = run/'automatic-final-api.json'
            first_path = run/'first-api.json'
            if stock in exported:
                assert profile == exported[stock]
            if final_path.is_file():
                assert profile == OP.read(final_path), 'saved automatic snapshot differs before A intervention'
            consistency.append(dict(instrument_id=stock, query_fresh_equal=True,
                annual_fresh_equal=True, export_equal=stock in exported,
                saved_automatic_snapshot_equal=True if final_path.is_file() else None,
                first_api_sha256=OP.digest(first_path) if first_path.is_file() else None,
                automatic_api_sha256=OP.digest(final_path) if final_path.is_file() else None))
            budget = OP.read(run/'budget.json') if (run/'budget.json').is_file() else None
            wires = []
            for path in sorted((run/'wires').glob('*.json')):
                value = OP.read(path); response = value.get('response') or {}
                wires.append(dict(path=str(path), sha256=OP.digest(path), host=value.get('host'),
                    actual_request_model=value.get('request', {}).get('model'),
                    physical_timeout_seconds=value.get('physical_timeout_seconds'),
                    status_code=value.get('status_code'), elapsed_seconds=value.get('elapsed_seconds'),
                    provider_request_id=value.get('provider_request_id'),
                    supplier_usage=response.get('usage'), error_type=value.get('error_type')))
            budget_summary = {k:v for k,v in budget.items() if k != 'attempts'} if budget else None
            resource.append(dict(instrument_id=stock, started=(run/'started.json').is_file(),
                budget=budget_summary, ledger_path=str(run/'budget.json') if budget else None,
                ledger_sha256=OP.digest(run/'budget.json') if budget else None, wire_receipts=wires,
                result_path=str(run/'result.json') if (run/'result.json').is_file() else None))
            sources.append(dict(instrument_id=stock, actual_readings=[{k:v for k,v in r.items() if k != 'evidence'}
                for r in profile.get('readings', [])],
                missing=profile.get('information_gaps', []), suggestions=profile.get('suggested_acquisitions', []),
                note='Original reading scopes, generation authors and review calls; source reference never input'))
            database = temporary/stock/'research.db'
            if database.is_file():
                with sqlite3.connect(database.as_uri()+'?mode=ro', uri=True) as connection:
                    connection.row_factory = sqlite3.Row
                    connection.execute('BEGIN')
                    tables = [r[0] for r in connection.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'business_profile_%' ORDER BY name")]
                    rows = {table: [dict(r) for r in connection.execute('SELECT * FROM "'+table.replace('"', '""')+'"')] for table in tables}
                owners.append(dict(instrument_id=stock, source_db=str(database),
                    source_files={str(p):dict(sha256=OP.digest(p), bytes=p.stat().st_size)
                        for p in database.parent.glob('research.db*') if p.is_file()},
                    table_counts={k:len(v) for k,v in rows.items()},
                    rows={k:v for k,v in rows.items() if v}))
        export_receipt = dict(state=exporter['state'], files_sha256={str(p.relative_to(export_root)):OP.digest(p)
            for p in export_root.rglob('*') if p.is_file()}, bytes=sum(p.stat().st_size for p in export_root.rglob('*') if p.is_file()))
        OP.save(HERE/'b-owner-rows.json', dict(task='6.GA', type='exact original-owner rows, not database copy', databases=owners))
        OP.save(HERE/'b-source-selection.json', dict(task='6.GA', companies=sources))
        OP.save(HERE/'b-read-consistency.json', dict(task='6.GA', companies=consistency,
            query_fresh_equal=True, missing_instrument_ids=queried['missing_instrument_ids'],
            export=export_receipt, protection=protection, model_calls=0,
            scope='This isolated run root only; no main research publication or live-service assertion'))
        OP.save(HERE/'b-resource-summary.json', dict(task='6.GA', companies=resource,
            fixed_denominator=20, unstarted=terminal['unstarted'],
            physical_requests=sum(r['budget']['physical_requests'] for r in resource if r['budget']),
            conservative_ledger=sum(r['budget']['charged_tokens'] for r in resource if r['budget']),
            wall_seconds=terminal['wall_seconds'], source_idle_wait_seconds=terminal['source_idle_wait_seconds'],
            business_seconds=terminal['business_seconds'], fees='unknown unless original per-attempt prices exist',
            automatic_quality='A independent source assessment required; no B semantic scoring'))
        # This exact duplicate export was just verified and its hashes persisted.
        assert export_root.parent == temporary and export_root.name.startswith('collect-export-')
        shutil.rmtree(export_root)
        OP.save(HERE/'b-collection-cleanup.json', dict(temporary_export=str(export_root),
            removed_regular_bytes=export_receipt['bytes'], necessary_evidence_persisted=True,
            databases='Retained until A confirms owner rows and source/raw evidence; no main DB copy',
            originals_changed=False, new_model_calls=0))


if __name__ == '__main__':
    collect()
