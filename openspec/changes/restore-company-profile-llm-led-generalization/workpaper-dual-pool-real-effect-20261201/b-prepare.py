"""6.GL offline packaging only; never launches a worker or a model."""
from __future__ import annotations

import ast
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
from unittest.mock import patch

ROOT = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
CHANGE = HERE.parent
BAK = ROOT / 'data/QuoteBak'


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')


def denied(*args, **kwargs):
    raise RuntimeError('6.GL preparation is offline')


def prepare():
    assert os.path.ismount(BAK) and os.access(BAK, os.W_OK)
    assert all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    assert not (HERE / 'b-snapshot.json').exists(), 'never replace an existing freeze'
    # Prior GJ/GK receipts confirm their own roots were removed. Unknown roots and A are untouched.
    prior = [CHANGE / 'workpaper-automatic-core-closeout-20261201/b-r1-cleanup.json',
        CHANGE / 'workpaper-dual-pool-alignment-20261201/b-routing-handoff.json']
    before = subprocess.check_output(['git', 'status', '--short', '--branch'], cwd=ROOT, text=True)
    main = ROOT / 'data/research/company_profile_research_v1_20261123'
    protection = {str(p): sha(p) for p in sorted(main.rglob('*')) if p.is_file()}
    assert len(protection) == 555
    dirty = subprocess.check_output(['git', 'diff', '--name-only', '-z'], cwd=ROOT).decode().split('\0')
    # Freeze source assets once, using the existing read owner; no source answers are loaded.
    import sys
    sys.path.insert(0, str(ROOT))
    from utils.config_manager import UnifiedConfigManager
    from research.company_profile.operations import _resolve_shared_asset_access
    from types import SimpleNamespace
    from dotenv import dotenv_values
    manager = UnifiedConfigManager(str(ROOT / 'config'))
    config = manager.get_llm_config()
    research = manager.get_research_config()
    research.storage.db_path = str((ROOT / research.storage.db_path).resolve())
    access = _resolve_shared_asset_access(SimpleNamespace(research_config=research))
    source_path = CHANGE / 'workpaper-automatic-core-closeout-20261201/b-source-manifest.json'
    sources = json.loads(source_path.read_text())['companies']
    stocks = ('601688.SH', '000750.SZ', '000058.SZ', '600820.SH', '600977.SH', '000069.SZ')
    assert tuple(r['instrument_id'] for r in sources) == stocks
    assets = {}
    for row in sources:
        for field, digest in (('pdf', 'document_version'), ('cache_path', 'cache_sha256')):
            assert sha(row[field]) == row[digest]
        asset = access.get_effective_asset(row['instrument_id'], fiscal_year=2025, knowledge_cutoff='2026-11-25')
        assert asset and all(asset[k] == row[k] for k in ('instrument_id', 'fiscal_year', 'report_period',
            'source', 'source_announcement_id', 'published_at', 'content_hash'))
        assets[row['instrument_id']] = {**asset, 'archive_path': row['pdf']}
        row.pop('plan_path', None)
        row.pop('plan_sha256', None)
    task_root = Path(tempfile.mkdtemp(prefix='company-profile-6gl-b-', dir=BAK))
    task_root.chmod(0o700)
    snapshot = task_root / 'snapshot'
    snapshot.mkdir()
    # Only runtime Python packages/configuration, never data, docs, results, .git or source PDFs.
    paths = {p for name in ('research', 'utils', 'database') for p in (ROOT / name).rglob('*.py')
        if '__pycache__' not in p.parts}
    paths.update(p for p in (ROOT / 'config').glob('*.json') if p.is_file())
    paths.add(ROOT / 'scripts/research_business_profile_pdf_artifact.py')
    paths.add(ROOT / 'proxy_patch_bootstrap.py')
    if (ROOT / 'scripts/__init__.py').is_file():
        paths.add(ROOT / 'scripts/__init__.py')
    # Test imports form a small explicit transitive closure, without the repository conftest.
    todo = [ROOT / 'tests/unit/test_research/test_company_profile_6gk_dual_pool_plan.py']
    while todo:
        p = todo.pop()
        if p in paths:
            continue
        paths.add(p)
        for node in ast.walk(ast.parse(p.read_text())):
            if isinstance(node, ast.ImportFrom) and (node.module or '').startswith('tests.'):
                candidate = ROOT / (node.module.replace('.', '/') + '.py')
                if candidate.is_file() and candidate not in paths:
                    todo.append(candidate)
        for parent in p.relative_to(ROOT).parents:
            init = ROOT / parent / '__init__.py'
            if init.is_file():
                paths.add(init)
    provenance = {}
    for p in sorted(paths):
        target = snapshot / p.relative_to(ROOT)
        target.parent.mkdir(parents=True, exist_ok=True)
        initial = sha(p)
        shutil.copyfile(p, target)
        assert sha(p) == initial == sha(target), 'concurrent source change during copy'
        provenance[str(p.relative_to(ROOT))] = initial
    helpers = {
        'b-stage-dispatch.py': 'workpaper-complete-auto-prospective20-20261129/b-complete-auto-operator.py',
        'b-stage-company.py': 'workpaper-prospective20-closeout-20261128/prospective20_operator.py',
        'b-stage-phases.py': 'workpaper-current-version-acceptance-20261125/acceptance-operator-corrected.py',
    }
    for target, relative in helpers.items():
        p = CHANGE / relative
        initial = sha(p)
        content = p.read_text()
        old = "ROOT = Path('/home/python/Quote')"
        assert content.count(old) == 1
        # Mechanical relocation only. The original business-phase functions are byte-identical.
        (snapshot / target).write_text(content.replace(old, 'ROOT = Path(__file__).resolve().parent'))
        assert sha(p) == initial
        provenance[str(p.relative_to(ROOT))] = initial
    for name in ('b-operator.py', 'b-check.py'):
        shutil.copyfile(HERE / name, snapshot / name)
        provenance[str((HERE / name).relative_to(ROOT))] = sha(HERE / name)
    shutil.copyfile(ROOT / 'scripts/quote_dev_env.sh', snapshot / 'b-dev-env.sh')
    # Keep only the permitted route credentials; they are local-only and never archived.
    local_env = dotenv_values(ROOT / '.env')
    keys = {p.api_key_env for role in ('semantic_extraction', 'workpaper_review')
        for p in config.concrete_profiles_for(role)}
    secrets = {k: os.environ.get(k) or local_env.get(k) for k in keys}
    assert all(secrets.values()), 'a permitted route credential is missing'
    (snapshot / '.env').write_text('\n'.join(k + '=' + json.dumps(v) for k, v in sorted(secrets.items())) + '\n')
    (snapshot / '.env').chmod(0o400)
    save(task_root / 'b-sources.json', sources)
    save(task_root / 'b-assets.json', assets)
    save(task_root / 'b-protection.json', protection)
    save(task_root / 'b-owner.json', dict(task='6.GL', role='B', snapshot=str(snapshot),
        cleanup='A finishes archival/hash/read-back and approves retirement; never while a run is active'))
    save(task_root / 'b-source-provenance.json', provenance)
    frozen = {str(p.relative_to(task_root)): sha(p) for p in sorted(snapshot.rglob('*')) if p.is_file()}
    for name in ('b-sources.json', 'b-assets.json', 'b-protection.json', 'b-source-provenance.json', 'b-owner.json'):
        frozen[name] = sha(task_root / name)
    save(task_root / 'b-integrity.json', frozen)
    # No runtime field reads shared configuration; pool parameters are unmodified copies.
    receipt = dict(task='6.GL', state='offline_snapshot_draft', authorized=False, supplier_sends=0,
        root=str(task_root), snapshot=str(snapshot), head=subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
        source_manifest=dict(path=str(source_path), sha256=sha(source_path)),
        source_provenance=provenance, frozen_files=frozen, integrity_sha256=sha(task_root / 'b-integrity.json'),
        dirty_dependencies={p: provenance[p] for p in dirty if p in provenance},
        git_baseline=before, main_companies=99, main_files=555, main_manifest_sha256=sha(task_root / 'b-protection.json'),
        prior_cleanup_receipts={str(p): sha(p) for p in prior},
        predevelopment_deleted_bytes=0, prior_B_roots_found=[str(p) for p in BAK.glob('company-profile-6g[ijk]-b-*')],
        A_and_unknown_roots_untouched=True, secrets='snapshot/.env only; not in evidence/archive; mode0400/root0700',
        source_PDF_cache_copied=False, code_files=len(provenance), snapshot_bytes=sum(p.stat().st_size for p in snapshot.rglob('*') if p.is_file()))
    save(HERE / 'b-snapshot.json', receipt)
    print(json.dumps({k: receipt[k] for k in ('state', 'root', 'code_files', 'snapshot_bytes', 'dirty_dependencies')}, ensure_ascii=False))


if __name__ == '__main__':
    with patch.object(socket, 'getaddrinfo', denied), patch.object(socket.socket, 'connect', denied), patch.object(socket.socket, 'connect_ex', denied):
        import sys
        if '--handoff' in sys.argv:
            receipt = json.loads((HERE / 'b-snapshot.json').read_text())
            task_root = Path(receipt['root'])
            plan_path = task_root / 'b-plan.json'
            check_path = task_root / 'b-offline-check.json'
            check = json.loads(check_path.read_text())
            assert len(check['passed']) == 3 and check['supplier_sends'] == 0
            assert not (task_root / 'b-execution/group-started.json').exists()
            plan = json.loads(plan_path.read_text())
            source_freeze = HERE / 'a-source-freeze.json'
            sources = json.loads(source_freeze.read_text())['sources']
            references = {r['instrument_id']: dict(path=r['reference_path'], sha256=r['reference_sha256']) for r in sources}
            for binding in references.values():
                assert sha(binding['path']) == binding['sha256']
            card = CHANGE / 'company-profile-dual-pool-real-effect-card.md'
            freeze = dict(task='6.GL', authorized=False, approval_reference='', plan_sha256=sha(plan_path),
                integrity_sha256=sha(task_root / 'b-integrity.json'), limits=plan['limits'],
                runtime_stop_file=str(task_root / 'a-stop.json'), source_freeze_sha256=sha(source_freeze),
                method=dict(path=str(card), sha256=sha(card)), full_group_source_references_frozen=True, references=references)
            save(HERE / 'b-freeze-draft.json', freeze)
            save(HERE / 'b-ready.json', dict(task='6.GL', state='offline_ready_for_A_freeze', authorized=False,
                supplier_sends=0, explicit_network_probes=0, root=str(task_root), snapshot=receipt['snapshot'],
                plan_sha256=sha(plan_path), integrity_sha256=freeze['integrity_sha256'],
                checks=check, runtime=plan['runtime'], main_protection=json.loads((task_root/'b-protection.json').read_text()),
                dirty_dependencies=receipt['dirty_dependencies'], freeze_draft_sha256=sha(HERE/'b-freeze-draft.json'),
                preparation_consumes_company_entry=False, group_marker_exists=False,
                cleanup='No prior owned roots remained. Each direct test root was removed by TemporaryDirectory. Keep this runtime root only until A completes run, archives necessary evidence and verifies hashes/read-back.'))
            print(json.dumps(dict(state='offline_ready_for_A_freeze', plan_sha256=sha(plan_path), integrity_sha256=freeze['integrity_sha256'])))
        elif '--refresh-draft' in sys.argv:
            receipt = json.loads((HERE / 'b-snapshot.json').read_text())
            task_root = Path(receipt['root'])
            assert not (HERE / 'a-execution-freeze.json').exists()
            assert not (task_root / 'b-execution/group-started.json').exists()
            snapshot = task_root / 'snapshot'
            provenance = json.loads((task_root / 'b-source-provenance.json').read_text())
            for source, target in ((HERE / 'b-operator.py', snapshot / 'b-operator.py'),
                    (HERE / 'b-check.py', snapshot / 'b-check.py'),
                    (ROOT / 'proxy_patch_bootstrap.py', snapshot / 'proxy_patch_bootstrap.py')):
                shutil.copyfile(source, target)
                provenance[str(source.relative_to(ROOT))] = sha(source)
            save(task_root / 'b-source-provenance.json', provenance)
            frozen = {str(p.relative_to(task_root)): sha(p) for p in snapshot.rglob('*')
                if p.is_file() and (p.suffix in {'.py', '.json', '.sh'} or p.name == '.env') and 'log' not in p.parts}
            for name in ('b-sources.json', 'b-assets.json', 'b-protection.json', 'b-source-provenance.json', 'b-owner.json'):
                frozen[name] = sha(task_root / name)
            save(task_root / 'b-integrity.json', frozen)
            receipt.update(source_provenance=provenance, frozen_files=frozen,
                integrity_sha256=sha(task_root / 'b-integrity.json'))
            save(HERE / 'b-snapshot.json', receipt)
            print('unapproved draft adapter synchronized; no worker launched')
        else:
            prepare()
