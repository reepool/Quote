"""6.HB B1: inspect exact GZ members and emit UNSENT plans, never dispatch.

Run with Quote's Python after sourcing scripts/quote_dev_env.sh. This command
prints B1_ARTIFACTS=<JSON>; publish that mapping with apply_patch. It deliberately
does not create an authorized plan. The explicit saved-wire policy validates
and reuses the original stages. Read readiness.json for completed controlled
proof and outstanding A freeze/external approval before any real dispatch.

dependencies_for_one(run_root, code, bundle) is the single isolated dependency
constructor for the controlled check and a later A-owned thin runner. A caller
must supply a fresh company-profile-6hb-b1-* root, never a controlled output.
No default/global research storage, old DB, runtime tree or PDF is restored.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import types

REPO = Path('/home/python/Quote')
BAK = REPO / 'data/QuoteBak'
HERE = Path(__file__).resolve().parent
GZ = HERE.parents[1] / 'workpaper-v19-prospective20-20261207'
INDEX = GZ / 'execution/original-evidence-index.json'
ARCHIVE_SHA256 = '3c9bcebb674108d3b80ab6dab5502291cdef905a65caf4498d234de30744abae'
CODES = ('002020.SZ', '603040.SH')
NETWORK_ATTEMPTS: list[str] = []


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def canonical(value) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()


def offline(event, _args):
    if event in {'socket.getaddrinfo', 'socket.connect', 'socket.connect_ex', 'socket.sendto'}:
        NETWORK_ATTEMPTS.append(event)
        raise PermissionError('6.HB B1 is offline; network is forbidden')


def private_root(path: Path) -> Path:
    path = Path(path).resolve()
    if path.parent != BAK or not path.name.startswith('company-profile-6hb-b1-'):
        raise ValueError('requires an explicit immediate QuoteBak/company-profile-6hb-b1-* run root')
    return path


def check_environment():
    if not BAK.is_mount() or not os.access(BAK, os.W_OK | os.X_OK):
        raise RuntimeError('QuoteBak must be mounted and writable; no fallback')
    for name in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'):
        if os.environ.get(name) != str(BAK):
            raise RuntimeError('source scripts/quote_dev_env.sh first')


def bootstrap(log_root: Path):
    """Avoid unrelated package re-export startup, not business implementations."""
    os.chdir(REPO)  # ConfigManager imports resolve config/ against this explicit app root.
    os.environ['QUOTE_DEV_LOG_DIR'] = str(log_root / 'logs')
    sys.path.insert(0, str(REPO))
    for name in ('research', 'research.company_profile', 'research.providers', 'utils'):
        if name not in sys.modules:
            module = types.ModuleType(name)
            module.__path__ = [str(REPO.joinpath(*name.split('.')))]
            sys.modules[name] = module
    from utils import logging_manager
    for name in dir(logging_manager):
        if name.endswith('_logger') or name in ('logger', 'LogContext', 'log_execution', 'log_performance'):
            setattr(sys.modules['utils'], name, getattr(logging_manager, name))
    logging_manager.LoggingManager().configure(logging_manager.LogConfig(
        enable_console=False, enable_file=False, log_directory=str(log_root / 'logs')))


def protection_snapshot():
    status = subprocess.check_output(['git', 'status', '--short', '--branch'], cwd=REPO, text=True)
    dirty = subprocess.check_output(['git', 'diff', '--name-only', '-z', 'HEAD'], cwd=REPO).decode().split('\0')
    paths = [REPO / name for name in dirty if name]
    paths += [REPO / 'config/13_llm.json', INDEX, INDEX.parent / 'original-execution.tar.gz']
    fingerprints = {str(p.relative_to(REPO)): sha(p.read_bytes()) if p.is_file() else None for p in paths}
    main = REPO / 'data/research/company_profile_research_v1_20261123'
    files = {str(p.relative_to(main)): sha(p.read_bytes()) for p in main.rglob('*') if p.is_file()}
    return dict(git_status=status, protected_files=fingerprints, main_root=str(main),
        main_files=len(files), main_tree_sha256=sha(canonical(files)))


def load_originals():
    """Read only selected hash-bound members in memory, never tar.extract(all)."""
    index = json.loads(INDEX.read_text())
    archive = INDEX.parent / index['archive']
    if sha(archive.read_bytes()) != ARCHIVE_SHA256 or index['sha256'] != ARCHIVE_SHA256 or len(index['files']) != 479:
        raise ValueError('GZ authoritative archive/index changed')
    entries = {f['path']: f for f in index['files']}
    bundles = {}
    with tarfile.open(archive, 'r:gz') as store:
        def read(member):
            expected = entries[member]
            info = store.getmember(member)
            if not info.isfile() or info.size != expected['bytes']:
                raise ValueError('selected member is not its indexed regular file')
            raw = store.extractfile(info).read()
            if sha(raw) != expected['sha256']:
                raise ValueError('selected original member hash changed: ' + member)
            return raw

        for code in CODES:
            prefix = f'companies/{code}/'
            member = next(n for n in entries if n.startswith(prefix + 'output/') and '/checkpoints/' not in n)
            raw = read(member)
            record = json.loads(raw)
            checkpoint = next(n for n in entries if n.startswith(prefix + 'output/') and '/checkpoints/' in n
                and not n.endswith('/' + record['work_id'] + '.json'))
            suffixes = ('budget.json', 'interruption-or-terminal-queue-snapshot.json')
            extra = [n for n in entries if n.startswith(prefix) and
                ('/receipts/' in n or n.endswith(suffixes))]
            plan_member = f'authorized_plans/{code}.authorized.json'
            config_member = 'frozen_app/config/13_llm.json'
            selected = {n: read(n) for n in [member, checkpoint, *extra, plan_member, config_member]}
            cp = json.loads(selected[checkpoint])
            queue = json.loads(next(v for n, v in selected.items() if n.endswith(suffixes[1])))
            budget = json.loads(next(v for n, v in selected.items() if n.endswith('budget.json')))
            wires = [dict(member=n, **json.loads(selected[n])) for n in sorted(selected) if '/receipts/' in n]
            pdf = Path(cp['source_pdf_path'])
            if not pdf.is_file() or sha(pdf.read_bytes()) != record['report']['document_version']:
                raise ValueError('original public PDF missing or hash changed')
            # The genuine source checkpoint is used, not text fabricated from quotes.
            page_text = {p['page']: p['text'] for p in cp['pages']}
            spans = [s for e in record['workpaper']['evidence'] for s in e['source_spans']]
            if not all(page_text[s['page']][s['start']:s['end']] == s['quote'] for s in spans):
                raise ValueError('original evidence does not match original checkpoint pages')
            bundles[code] = dict(code=code, record_member=member, record_raw=raw, record=record,
                checkpoint_member=checkpoint, checkpoint=cp, queue=queue, budget=budget, wires=wires,
                old_plan=json.loads(selected[plan_member]), pdf=pdf,
                members=[entries[n] for n in selected], source_spans_checked=len(spans))
    return bundles


def dependencies_for_one(run_root: Path, code: str, bundle=None, *, purpose='live'):
    """Fresh private storage/output/checkpoint and exact public saved-page source.

    Construction does not execute a task, authorize a call, load config/.env or
    hydrate any old checkpoint/DB. Original bytes alone populate the raw root.
    Repeated construction is allowed only on the same explicit stock binding.
    """
    from research.announcements import AnnouncementRecord
    from research.business_profile_production_operations import BusinessProfileAnnouncementFrontierRepository
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileRuntimeRecordV3
    from research.storage import ResearchStorageManager
    from utils.config_manager import ResearchConfig, ResearchStorageConfig

    root = private_root(run_root)
    if code not in CODES:
        raise ValueError('outside the two-stock contract')
    bundle = bundle or load_originals()[code]
    if bundle['code'] != code:
        raise ValueError('bundle belongs to another stock')
    if purpose not in {'planned', 'controlled', 'live'}:
        raise ValueError('purpose must explicitly distinguish planned, controlled or live outputs')
    raw_base = root / 'raw' / code
    raw_base.mkdir(parents=True, exist_ok=True)
    record = CompanyProfileRuntimeRecordV3.model_validate_json(bundle['record_raw'])
    raw_output = raw_base / 'output'
    namespace = raw_output / 'company_profile_common_core.v1'
    namespace.mkdir(parents=True, exist_ok=True)
    target = namespace / (record.work_id + '.json')
    if target.exists() and target.read_bytes() != bundle['record_raw']:
        raise ValueError('isolated raw record was modified')
    if not target.exists():
        # Generated input material, not code: retain exact archived serialization.
        target.write_bytes(bundle['record_raw'])
    base = root / purpose / code
    output = base / 'output'
    writer = CompanyProfileResearchWriter(output)
    seeded = writer.output_root / target.name
    if seeded.exists() and seeded.read_bytes() != bundle['record_raw']:
        raise ValueError('seed in explicit output root changed')
    if not seeded.exists():
        seeded.write_bytes(bundle['record_raw'])
    db = str(base / 'research.db')
    storage = ResearchStorageManager(ResearchConfig(storage=ResearchStorageConfig(db_path=db,
        financials_db_path=db, valuation_db_path=db, interests_db_path=db,
        quotes_db_path=str(base / 'quotes.db'), attach_quotes_db=False)))
    storage.initialize()
    row = next(r for r in bundle['queue']['rows'] if r['work_id'] == record.work_id)
    metadata = json.loads(row['metadata_json'])
    BusinessProfileAnnouncementFrontierRepository(storage).upsert_record(
        instrument=dict(instrument_id=code, symbol=code.split('.')[0], exchange={'SZ':'SZSE','SH':'SSE'}[code[-2:]]),
        record=AnnouncementRecord(source=row['source'], source_announcement_id=row['announcement_id'],
            announcement_key=row['source'] + ':' + row['announcement_id'], title=metadata['title'],
            published_at=metadata['published_at'], symbols=(code.split('.')[0],)))

    def source(item):
        if item.get('instrument_id') not in (None, code):
            raise ValueError('cannot cross the frozen source scope')
        return dict(report=record.report, pages=bundle['checkpoint']['pages'], source_pdf_path=str(bundle['pdf']))

    return dict(storage=storage, output_root=output, checkpoint_root=base / 'checkpoints',
        page_source=source, record=record, raw_record_path=target, raw_output_root=raw_output)


def wire_body(wire):
    """Locate original JSON body even behind the gateway's schema instruction."""
    contents = [m['content'] for m in wire['request']['messages'] if m['role'] == 'user']
    decoder = json.JSONDecoder()
    merged = {}
    for content in contents:
        # JSON body is at the end; schema/instruction braces precede it.
        for start, ch in enumerate(content):
            if ch != '{':
                continue
            try:
                value, end = decoder.raw_decode(content[start:])
            except ValueError:
                continue
            if isinstance(value, dict) and not content[start+end:].strip():
                merged.update(value)
                break
    if 'report' not in merged:
        raise ValueError('original request has no identifiable report payload')
    return merged


def saved_wire_descriptor(bundle):
    from research.company_profile.workpaper_review import SAVED_WIRE_FOLLOWUP_POLICY

    refs = {r['path']:dict(member=r['path'],sha256=r['sha256']) for r in bundle['members']}
    return dict(schema_version=SAVED_WIRE_FOLLOWUP_POLICY,
        archive=dict(path=str(INDEX.parent/'original-execution.tar.gz'),sha256=ARCHIVE_SHA256),
        record=refs[bundle['record_member']], checkpoint=refs[bundle['checkpoint_member']],
        ledger=next(r for n,r in refs.items() if n.endswith('budget.json')),
        config=refs['frozen_app/config/13_llm.json'],
        wires=[refs[w['member']] for w in bundle['wires']])


def planned_material(root, originals):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.task_entry import CompanyProfileTaskPlan
    from research.company_profile.workpaper import workpaper_elements
    from research.company_profile.workpaper_review import prepare_review_recovery, workpaper_hash, SAVED_WIRE_FOLLOWUP_POLICY

    plans, rows = {}, {}
    for code, bundle in originals.items():
        deps = dependencies_for_one(root, code, bundle, purpose='planned')
        try:
            record = deps['record']
            reader = CompanyProfileReadService(deps['output_root'])
            descriptor = saved_wire_descriptor(bundle)
            recovery = reader.plan_review_recovery(code, request_id='6hb-saved-' + code, reading_work_id=record.work_id,
                source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY, saved_review_input=descriptor)
            seed, resume, author_receipts = prepare_review_recovery(record,
                source_recheck_policy=SAVED_WIRE_FOLLOWUP_POLICY,saved_review_input=descriptor)
            assert resume is not None and record.workpaper.quality_review is None and len(author_receipts) == 2
            assert workpaper_hash(seed) == workpaper_hash(record.workpaper)
            old = bundle['old_plan']
            follow = dict(old, run_id='6hb-saved-' + code, authorization_status='planned', approval_reference='',
                action='review_batch', output_root=str(BAK / ('company-profile-6hb-b1-live-' + code) / 'live' / code / 'output'),
                checkpoint_root=str(BAK / ('company-profile-6hb-b1-live-' + code) / 'live' / code / 'checkpoints'),
                review_plans=[recovery], source_gap_follow_up=False)
            logical = resume['max_new_logical_requests']
            follow['budget'] = dict(old['budget'], seconds=logical * 2700 + 600, tokens=1_000_000 if logical == 1 else 4_000_000,
                physical_requests=logical * 2, recoveries=logical, max_per_logical_request=1)
            plans[f'plans/{code}.planned.json'] = CompanyProfileTaskPlan.model_validate_json(json.dumps(follow)).model_dump(mode='json')
            attempts = bundle['budget']['attempts']
            unknown = [a for a in attempts if a.get('usage') is None]
            facts = [f for e in workpaper_elements(seed).values() for f in e.facts]
            completed = [w for w in bundle['wires'][2:] if 'response' in w]
            pending = bundle['wires'][-1]
            assert 'response' not in pending and len(unknown) == 1
            rows[code] = dict(original_work_id=record.work_id, original_workpaper_sha256=workpaper_hash(seed),
                plan_path=str((HERE/f'plans/{code}.planned.json').relative_to(REPO)),
                plan_sha256=sha(canonical(plans[f'plans/{code}.planned.json'])),
                report=record.report.model_dump(mode='json'), original_quality_review=None,
                source_pdf=dict(path=str(bundle['pdf']), sha256=record.report.document_version, copied=False),
                source_spans_checked=bundle['source_spans_checked'], source_pages=len(bundle['checkpoint']['pages']),
                fact_count=len(facts), record_member=bundle['record_member'], source_checkpoint=bundle['checkpoint_member'],
                selected_members=bundle['members'], completed_saved_review_responses=len(completed),
                pending_request_member=pending['member'], pending_request_has_response=False,
                saved_candidate_ids=[f['fact_id'] for f in wire_body(pending).get('candidates', [])],
                recovery=recovery, validated_retained_request_ids=[r['request_id'] for r in resume['receipts']],
                desired_next_purpose='verify_profile_workpaper_repair' if logical == 1 else 'review_profile_workpaper:shard-05',
                desired_remaining_logical_requests=logical,
                original_ledger=dict(physical_requests=len(attempts), charged_tokens=bundle['budget']['charged_tokens'],
                    reported_tokens=sum(a['charged_tokens'] for a in attempts if a.get('usage') is not None),
                    unknown_reserved_tokens=sum(a['charged_tokens'] for a in unknown),
                    unknown_attempts=unknown, cost_cny='unknown'),
                dispatch_ready=False, engineering_ready=True, reason='Explicit new saved-wire policy validated; planned only, concrete external approval and host freeze remain A-owned')
        finally:
            pass  # ResearchStorageManager uses short-lived context connections.
    return plans, dict(schema_version='company_profile_6hb_selected_originals.v1',
        archive=dict(path=str((INDEX.parent / 'original-execution.tar.gz').relative_to(REPO)),
            sha256=ARCHIVE_SHA256, indexed_members=479, index_sha256=sha(INDEX.read_bytes())),
        authorization_status='planned', real_model_requests=0, network_requests=0, records=rows,
        controlled_outputs_are_inputs=False, shared_constructor='prepare_saved_followup.dependencies_for_one',
        root_contract='Explicit immediate QuoteBak/company-profile-6hb-b1-*; raw/<stock> for original inputs; controlled/ is never loaded',
        resume_contract='Explicit saved-wire policy derives retained stages in the original owner; typed plans remain unsent pending A freeze and concrete external approval.')


def main():
    check_environment()
    inventory = [str(p) for p in BAK.glob('company-profile-6hb-b1-*')]
    baseline = protection_snapshot()
    with tempfile.TemporaryDirectory(prefix='company-profile-6hb-b1-prepare-', dir=BAK) as directory:
        root = private_root(Path(directory))
        sys.addaudithook(offline)
        bootstrap(root)
        plans, manifest = planned_material(root, load_originals())
    import logging
    logging.shutdown()
    readiness = dict(state='source_owner_ready_configured_proof_pending', real_dispatch_ready=False,
        schema='spec-driven', openspec_progress_at_start=dict(complete=638, total=879, remaining=241),
        acceptance='Two original saved successors only; own-final for Jingxin; remaining shards/macro and at most one repair/own-final for XZB',
        baseline=baseline, temporary_inventory_at_start=inventory, removed_prior_unknown_roots=[],
        cleanup=dict(temporary_root=root.name, removed=not root.exists(), source_or_old_artifacts_deleted=False),
        before_owner_blockers=[dict(owner='research/company_profile/workpaper_review.py:prepare_review_recovery + review_workpaper; operations.py:execute_review_recovery',
            actual='Both actual GZ records/checkpoints have no quality_review; successful wire responses were not checkpointed as review calls. prepare_review_recovery returns resume=None.',
            effect='Native review plan starts shard-01, repeating successful stages; v19 resume requires complete shards AND macro, so partial-shard reuse cannot be expressed.',
            smallest_change='One explicit original-owner saved-wire intake: validate archived request/response/hash/report/draft/scope and ledger; derive retained calls inside owner, retain original request IDs/attribution, resume exact missing shard or own-final and persist retained/new receipts. Do not require caller-written quality_review.',
            authorization='A explicitly expanded B1 scope to workpaper_review/operations/reads/task_entry/runtime and direct tests; only the new runtime policy/hash branch was added')],
        blockers=[],
        historical_GZ='Failed: 1 complete / 2 interrupted / 17 not dispatched; 27 physical, 1261526 charged including 380298 unknown reserved; cost unknown. Not rescored.',
        network_attempts=NETWORK_ATTEMPTS, model_calls=0, git_commit=False, git_push=False)
    print('B1_ARTIFACTS=' + json.dumps({**plans, 'seed-manifest.json': manifest, 'readiness.json': readiness}, ensure_ascii=False))


if __name__ == '__main__':
    main()
