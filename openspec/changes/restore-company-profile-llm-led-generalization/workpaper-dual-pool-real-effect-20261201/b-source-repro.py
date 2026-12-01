"""Minimal local source replay evidence: base HEAD, four-owner diff, dirty dependencies.

No full application archive, model/API calls, credentials or shared-worktree edits.
Run with final collection after A confirms the R1 group has terminated.
"""
from __future__ import annotations

import difflib
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from unittest.mock import patch
from urllib.parse import urlsplit, urlunsplit

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
WORKSPACE = Path('/home/python/Quote')
BAK = WORKSPACE / 'data/QuoteBak'
FIRST = BAK / 'company-profile-6gl-b-sz_3hz4l'
R1 = BAK / 'company-profile-6gl-r1-b-w2uk4pf_'
HEAD = '79b46bef547c82db9f1fcfac8372f54bef317a4f'
OWNERS = ('workpaper_llm.py', 'workpaper_review.py', 'task_entry.py', 'workpaper_metric_format.py')
DIRTY = ('core_evidence_selection.py', 'core_skeleton.py')


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def put(path, content):
    if path.exists():
        assert path.read_bytes() == content, 'never replace different replay evidence'
    else:
        with path.open('xb') as stream:
            stream.write(content)


def patch_for(relative, content):
    original = subprocess.check_output(['git', 'show', HEAD + ':' + relative], cwd=WORKSPACE)
    return original, ''.join(difflib.unified_diff(original.decode().splitlines(keepends=True),
        content.decode().splitlines(keepends=True), fromfile='a/' + relative, tofile='b/' + relative)).encode()


def denied(*args, **kwargs):
    raise RuntimeError('source reproduction collection is offline')


def collect():
    if not (R1 / 'b-execution/group-result.json').exists():
        return dict(state='pending_R1_terminal', output_written=False)
    with (R1 / 'b-run.lock').open('rb') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(state='pending_run_lock_release', output_written=False)
        first_seal = read(HERE / 'b-original-run-seal.json')
        assert all(sha(FIRST / p) == h for p, h in first_seal['original_manifest'].items())
        freeze = read(HERE / 'a-r1-execution-freeze.json')
        assert sha(R1 / 'b-integrity.json') == freeze['integrity_sha256']
        assert all(sha(R1 / p) == h for p, h in read(R1 / 'b-integrity.json').items())
        target = HERE / 'b-source-repro'
        target.mkdir(exist_ok=True)
        patches, owners, dirty = [], {}, {}
        for name in OWNERS:
            relative = 'research/company_profile/' + name
            source = R1 / 'snapshot' / relative
            content = source.read_bytes()
            baseline, difference = patch_for(relative, content)
            assert baseline == (FIRST / 'snapshot' / relative).read_bytes(), 'first owner differs from base HEAD'
            patches.append(difference)
            owners[relative] = dict(base_sha256=hashlib.sha256(baseline).hexdigest(),
                frozen_R1_sha256=sha(source), changes='current task product owner increment only')
        put(target / 'b-four-owner-increment.patch', b''.join(patches))
        for name in DIRTY:
            relative = 'research/company_profile/' + name
            source = FIRST / 'snapshot' / relative
            baseline, difference = patch_for(relative, source.read_bytes())
            assert sha(source) == sha(R1 / 'snapshot' / relative)
            put(target / ('b-existing-dirty-' + name), source.read_bytes())
            put(target / ('b-existing-dirty-' + name + '.patch'), difference)
            dirty[relative] = dict(base_sha256=hashlib.sha256(baseline).hexdigest(), frozen_sha256=sha(source),
                diff_sha256=hashlib.sha256(difference).hexdigest(), preexisting_user_change=True,
                product_commit_scope=False, original_worktree_modified=False)
        # Read only the frozen LLM configuration and persist its public permission contract.
        prior_cwd, prior_log = Path.cwd(), os.environ.get('QUOTE_DEV_LOG_DIR')
        with tempfile.TemporaryDirectory(prefix='company-profile-6gl-b-repro-', dir=BAK) as temporary:
            os.environ['QUOTE_DEV_LOG_DIR'] = str(Path(temporary) / 'logs')
            sys.path.insert(0, str(R1 / 'snapshot'))
            os.chdir(R1 / 'snapshot')
            try:
                from utils.config_manager import UnifiedConfigManager
                config = UnifiedConfigManager(str(R1 / 'snapshot/config')).get_llm_config()
                routes, pools, profiles, resources = {}, {}, {}, {}
                for role in ('semantic_extraction', 'workpaper_review'):
                    route = config.route_for_profile(role)
                    routes[role] = route.safe_dict()
                    pools[route.pool] = config.pools[route.pool].safe_dict()
                    for profile in config.concrete_profiles_for(role):
                        public = profile.safe_dict()
                        for key in tuple(public):
                            if key in {'api_key_env', 'headers', 'api_key', 'token', 'authorization'}:
                                public.pop(key)
                        url = urlsplit(public['base_url'])
                        public['base_url'] = urlunsplit((url.scheme, url.hostname or '', url.path, '', ''))
                        profiles[profile.name] = public
                        resource = config.resource_for_profile(profile)
                        resources[resource.name] = resource.safe_dict()
                safe = dict(routes=routes, pools=pools, profiles=profiles, provider_resources=resources,
                    route_snapshots=read(R1 / 'b-runtime.json')['route_snapshots'],
                    credentials='not archived; supply independently by approved local environment',
                    first_and_R1_routes_unchanged=True)
                put(target / 'b-safe-route-config.json', json.dumps(safe, ensure_ascii=False, indent=2).encode())
            finally:
                logging.shutdown()
                os.chdir(prior_cwd)
                if prior_log is None:
                    os.environ.pop('QUOTE_DEV_LOG_DIR', None)
                else:
                    os.environ['QUOTE_DEV_LOG_DIR'] = prior_log
        manifest = dict(task='6.GL', base_HEAD=HEAD, owners=owners, preexisting_dirty_dependencies=dirty,
            files_sha256={p.name: sha(p) for p in target.iterdir() if p.is_file() and p.name != 'b-manifest.json'},
            full_application_archive=False, credentials_headers_tokens_archived=False,
            shared_dirty_must_not_enter_product_Git=True, new_model_calls=0, network_calls=0)
        put(target / 'b-manifest.json', json.dumps(manifest, ensure_ascii=False, indent=2).encode())
        return dict(state='minimal_source_repro_collected', path=str(target), base_HEAD=HEAD,
            bytes=sum(p.stat().st_size for p in target.iterdir() if p.is_file()), product_owners=4, dirty_dependencies=2)


if __name__ == '__main__':
    assert os.path.ismount(BAK) and all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    with patch.object(socket, 'getaddrinfo', denied), patch.object(socket.socket, 'connect', denied), patch.object(socket.socket, 'connect_ex', denied):
        print(json.dumps(collect(), ensure_ascii=False))
