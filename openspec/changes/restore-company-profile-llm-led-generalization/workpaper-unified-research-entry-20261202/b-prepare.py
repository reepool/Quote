"""GM offline snapshot packaging. No Git, server, DNS, TLS or model calls."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import tempfile
from unittest.mock import patch

REPO = Path('/home/python/Quote')
BAK = REPO / 'data/QuoteBak'
HERE = Path(__file__).resolve().parent
STOCKS = ('601688.SH', '000750.SZ', '600977.SH')


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def copy_one(source, target):
    initial = sha(source)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        target.chmod(0o600)
    shutil.copyfile(source, target)
    assert initial == sha(source) == sha(target), 'source changed while copying'
    target.chmod(0o400)
    return initial


def runtime(root):
    spec = importlib.util.spec_from_file_location('gm_runtime', root / 'snapshot/b-runtime.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def initial_snapshot():
    assert not (HERE / 'b-snapshot.json').exists(), 'initial snapshot already exists'
    assert os.path.ismount(BAK) and os.access(BAK, os.W_OK)
    assert all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    gl = HERE.parent / 'workpaper-dual-pool-real-effect-20261201'
    prior = json.loads((gl / 'b-final-close.json').read_text())
    deleted = [row['path'] for row in prior['removed_roots']]
    assert len(deleted) == 2 and all(not Path(p).exists() for p in deleted)
    root = Path(tempfile.mkdtemp(prefix='company-profile-6gm-b3-', dir=BAK))
    root.chmod(0o700)
    snapshot = root / 'snapshot'
    paths = {p for name in ('research', 'utils', 'database') for p in (REPO / name).rglob('*.py')}
    paths.update((REPO / 'config').glob('*.json'))
    paths.update(REPO / p for p in ('api/__init__.py', 'api/company_profile_routes.py',
        'proxy_patch_bootstrap.py', 'scripts/research_business_profile_pdf_artifact.py'))
    if (REPO / 'scripts/__init__.py').is_file():
        paths.add(REPO / 'scripts/__init__.py')
    provenance = {str(p.relative_to(REPO)): copy_one(p, snapshot / p.relative_to(REPO))
                  for p in sorted(paths) if '__pycache__' not in p.parts}
    for name in ('b-runtime.py', 'b-client.py'):
        copy_one(HERE / name, snapshot / name)
    save(root / 'b-owner.json', {'task': '6.GM', 'role': 'B3', 'root': str(root),
        'head_supplied_by_A': '9d14cd38', 'git_operations': 0,
        'cleanup': 'Keep until A independent audit and authoritative evidence archival; no automatic deletion.'})
    save(root / 'b-provenance.json', provenance)
    # Import only from the frozen snapshot, with local logging under this root.
    module = runtime(root)
    from types import SimpleNamespace
    from utils.config_manager import UnifiedConfigManager
    from research.company_profile.operations import _resolve_shared_asset_access
    from dotenv import dotenv_values
    manager = UnifiedConfigManager(str(snapshot / 'config'))
    research = manager.get_research_config()
    research.storage.db_path = str((REPO / research.storage.db_path).resolve())
    access = _resolve_shared_asset_access(SimpleNamespace(research_config=research))
    assert access is not None
    manifest_path = HERE.parent / 'workpaper-automatic-core-closeout-20261201/b-source-manifest.json'
    old = {r['instrument_id']: r for r in json.loads(manifest_path.read_text())['companies']}
    source_freeze = json.loads((HERE / 'a-source-freeze.json').read_text())
    assert tuple(r['instrument_id'] for r in source_freeze['sources']) == STOCKS
    rows, assets = [], {}
    for ref in source_freeze['sources']:
        row = {k: v for k, v in old[ref['instrument_id']].items() if k not in ('plan_path', 'plan_sha256')}
        assert row['document_version'] == ref['document_version'] == sha(ref['source_pdf'])
        assert sha(ref['reference_path']) == ref['reference_sha256']
        assert sha(row['cache_path']) == row['cache_sha256']
        asset = access.get_effective_asset(row['instrument_id'], fiscal_year=2025, knowledge_cutoff='2026-11-25')
        assert asset and all(asset[k] == row[k] for k in ('instrument_id', 'report_period',
            'source', 'source_announcement_id', 'published_at', 'content_hash'))
        assets[row['instrument_id']] = {**asset, 'archive_path': row['pdf']}
        rows.append(row)
    save(root / 'b-sources.json', rows)
    save(root / 'b-assets.json', assets)
    llm = manager.get_llm_config()
    keys = {p.api_key_env for role in ('semantic_extraction', 'workpaper_review')
            for p in llm.concrete_profiles_for(role)}
    local_env = dotenv_values(REPO / '.env')
    selected = {key: os.environ.get(key) or local_env.get(key) for key in keys}
    assert all(selected.values()), 'missing frozen pool credential'
    selected['QUOTE_COMPANY_PROFILE_TASK_TOKEN'] = secrets.token_urlsafe(36)
    env = snapshot / '.env'
    env.write_text(''.join(k + '=' + json.dumps(v) + '\n' for k, v in sorted(selected.items())))
    env.chmod(0o400)
    receipt = {'task': '6.GM', 'state': 'initial_snapshot_waiting_for_owner_hashes',
        'authorized': False, 'root': str(root), 'snapshot': str(snapshot),
        'base_HEAD_supplied': '9d14cd38', 'git_operations': 0,
        'copied_files': len(provenance), 'snapshot_bytes': sum(p.stat().st_size for p in snapshot.rglob('*') if p.is_file()),
        'prior_GL_B_roots_absent': deleted,
        'prior_GL_A_roots_present': [str(p) for p in BAK.glob('company-profile-6gl-a-*')],
        'A_confirmed_old_A_root_deleted': True, 'deleted_bytes_this_task': 0,
        'source_manifest_sha256': sha(manifest_path), 'source_freeze_sha256': sha(HERE / 'a-source-freeze.json'),
        'supplier_sends': 0, 'network_probes': 0, 'services_started': 0,
        'source_PDF_cache_old_answers_or_DB_copied': False,
        'initialdirty_and_parallelfutures': 'preserved; snapshot bytes only, no Git or source edits',
        'secrets': 'local snapshot/.env only; root0700/env0400; never archive raw environment/config'}
    save(HERE / 'b-snapshot.json', receipt)
    module.prepare_inputs()
    print(json.dumps({'state': receipt['state'], 'root': str(root), 'files': len(provenance)}))


def finalize(owner_freeze):
    receipt = json.loads((HERE / 'b-snapshot.json').read_text())
    root = Path(receipt['root'])
    assert not (root / 'b-group-started.json').exists()
    assert not (HERE / 'a-execution-freeze.json').exists(), 'execution already frozen'
    binding = json.loads(owner_freeze.read_text())
    allowed = {'research/company_profile/task_entry.py', 'research/company_profile/http_tasks.py',
        'research/company_profile/workpaper_llm.py', 'research/company_profile/workpaper_review.py',
        'research/company_profile/workpaper_sections.py', 'research/company_profile/workpaper.py',
        'research/company_profile/operations.py'}
    assert binding['owners'] and set(binding['owners']) <= allowed
    for relative, digest in binding['owners'].items():
        assert sha(REPO / relative) == digest
        assert copy_one(REPO / relative, root / 'snapshot' / relative) == digest
    for name in ('b-runtime.py', 'b-client.py'):
        copy_one(HERE / name, root / 'snapshot' / name)
    save(root / 'b-owner-freeze.json', binding)
    module = runtime(root)
    module.prepare_policy(binding['plan_fields'])
    module.check()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--owner-freeze', type=Path)
    args = parser.parse_args()
    def denied(*_args, **_kwargs):
        raise RuntimeError('GM preparation forbids network access')
    with patch.object(socket, 'getaddrinfo', denied), patch.object(socket.socket, 'connect', denied), patch.object(socket.socket, 'connect_ex', denied):
        if args.owner_freeze:
            finalize(args.owner_freeze)
        else:
            initial_snapshot()
