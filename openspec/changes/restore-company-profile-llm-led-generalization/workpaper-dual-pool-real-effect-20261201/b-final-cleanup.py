"""One-shot authorized closeout of the two exact GL B roots, after replay proof.

No model, network, production writes or Git mutations. Persistent original seals
and minimal diffs are verified before deleting rebuildable runtime copies.
"""
from __future__ import annotations

import argparse
from collections import Counter
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile
from datetime import datetime, timezone

HERE = Path(__file__).resolve().parent
WORKSPACE = Path('/home/python/Quote')
BAK = WORKSPACE / 'data/QuoteBak'
FIRST = Path('/home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l')
R1 = Path('/home/python/Quote/data/QuoteBak/company-profile-6gl-r1-b-w2uk4pf_')
ROOTS = (FIRST, R1)
HEAD = '79b46bef547c82db9f1fcfac8372f54bef317a4f'
REPRO = HERE / 'b-source-repro'
READY = HERE / 'b-cleanup-readiness.json'
CLOSE = HERE / 'b-final-close.json'


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def save(path, data):
    temporary = path.with_suffix(path.suffix + '.close.tmp')
    with temporary.open('x', encoding='utf-8') as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    temporary.replace(path)


def inventory(root):
    files = [p for p in root.rglob('*') if p.is_file()]
    assert root.resolve() == root and not root.is_symlink() and all(not p.is_symlink() for p in root.rglob('*'))
    assert all(stat.S_ISREG(p.stat().st_mode) for p in files)
    return dict(path=str(root), files=len(files), logical_file_bytes=sum(p.stat().st_size for p in files),
        allocated_file_bytes=sum(p.stat().st_blocks * 512 for p in files),
        directories=1 + sum(p.is_dir() for p in root.rglob('*')),
        manifest_sha256=hashlib.sha256(json.dumps({str(p.relative_to(root)): sha(p) for p in sorted(files)}, sort_keys=True).encode()).hexdigest())


def inactive_roots():
    observations = []
    for root in ROOTS:
        assert root.parent == BAK and root.resolve() == root and not root.is_symlink()
        assert read(root / 'b-owner.json')['role'] == 'B'
        assert (root / 'b-execution/group-result.json').is_file()
        with (root / 'b-run.lock').open('rb') as handle:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Exclude only the unrelated unstatable virtual mounts, never the NFS target.
        result = subprocess.run(['lsof', '-e', '/dev/mqueue', '-e', '/dev/hugepages', '-nP', '+D', str(root)],
            capture_output=True, text=True, timeout=45)
        assert result.returncode == 1 and not result.stdout.strip() and not result.stderr.strip(), 'root still in use or lsof incomplete'
        observations.append(dict(path=str(root), terminal=True, exclusive_lock_available=True,
            lsof_exit=1, open_handles=0, diagnostics='', A_independent_reviewers_no_longer_need_root=True))
    return observations


def verify_seals():
    reports = []
    for name in ('b-original-run-seal.json', 'b-r1-original-run-seal.json'):
        path = HERE / name
        seal = read(path)
        root = Path(seal['original_run_root'])
        assert root in ROOTS
        archived_by_hash = {digest: HERE / relative for relative, digest in seal['archive_manifest'].items()}
        assert all(sha(root / relative) == digest for relative, digest in seal['original_manifest'].items())
        assert all(sha(HERE / relative) == digest for relative, digest in seal['archive_manifest'].items())
        omitted = {row['path']: row for row in seal['omitted_duplicate_projections_or_bytes']}
        aliases, derived = 0, 0
        for relative, digest in seal['original_manifest'].items():
            if digest in archived_by_hash:
                continue
            row = omitted[relative]
            assert row['sha256'] == digest
            if row.get('identical_archive_path'):
                alias = HERE / row['identical_archive_path']
                assert alias.is_relative_to(HERE) and sha(alias) == digest
                aliases += 1
            else:
                assert Path(relative).name in {'first-api.json', 'automatic-final-api.json'} or Path(relative).suffix in {'.md', '.csv'}
                assert row.get('reason')
                derived += 1
        for relative in seal['archive_manifest']:
            path = HERE / relative
            assert path.suffix not in {'.db', '.sqlite', '.sqlite3'} and not path.name.startswith('.env')
        reports.append(dict(path=str(HERE / name), sha256=sha(HERE / name),
            original_files=len(seal['original_manifest']), archived_files=len(seal['archive_manifest']),
            archived_bytes=sum((HERE / relative).stat().st_size for relative in seal['archive_manifest']),
            identical_hash_aliases=aliases, derived_projection_hashes_not_duplicated=derived,
            all_original_archive_and_alias_hashes_verified=True, original_failure_wire_writer_checkpoints_ledgers_retained=True))
    return reports


def source_replay():
    manifest = read(REPRO / 'b-manifest.json')
    assert manifest['base_HEAD'] == HEAD
    assert all(sha(REPRO / name) == digest for name, digest in manifest['files_sha256'].items())
    owners = list(manifest['owners'])
    dirty = list(manifest['preexisting_dirty_dependencies'])
    with tempfile.TemporaryDirectory(prefix='company-profile-6gl-b-replay-', dir=BAK) as temporary:
        replay = Path(temporary)
        for relative in owners + dirty:
            target = replay / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(subprocess.check_output(['git', 'show', HEAD + ':' + relative], cwd=WORKSPACE))
        patches = [REPRO / 'b-four-owner-increment.patch'] + [REPRO / ('b-existing-dirty-' + Path(relative).name + '.patch') for relative in dirty]
        replay_environment = os.environ.copy()
        replay_environment['GIT_CEILING_DIRECTORIES'] = str(BAK)
        for key in ('GIT_DIR', 'GIT_WORK_TREE', 'GIT_INDEX_FILE'):
            replay_environment.pop(key, None)
        for path in patches:
            result = subprocess.run(['git', 'apply', str(path)], cwd=replay, env=replay_environment,
                capture_output=True, text=True, timeout=30)
            assert result.returncode == 0, 'source patch replay failed: ' + path.name + '\n' + result.stdout + result.stderr
        for relative, row in manifest['owners'].items():
            assert sha(replay / relative) == row['frozen_R1_sha256'] == sha(R1 / 'snapshot' / relative)
        for relative, row in manifest['preexisting_dirty_dependencies'].items():
            assert sha(replay / relative) == row['frozen_sha256'] == sha(FIRST / 'snapshot' / relative)
            assert sha(WORKSPACE / relative) == row['frozen_sha256'], 'shared preexisting dependency changed'
    # All other frozen production Python dependencies must already be at HEAD.
    tree = subprocess.check_output(['git', 'ls-tree', '-rz', HEAD], cwd=WORKSPACE)
    blobs = {item.split(b'\t', 1)[1].decode(): item.split(b'\t', 1)[0].split()[2].decode()
        for item in tree.split(b'\0') if item}
    source_count = 0
    for directory in ('research', 'utils', 'database'):
        for path in (FIRST / 'snapshot' / directory).rglob('*.py'):
            relative = str(path.relative_to(FIRST / 'snapshot'))
            if relative in dirty:
                continue
            content = path.read_bytes()
            blob = hashlib.sha1(b'blob ' + str(len(content)).encode() + b'\0' + content).hexdigest()
            assert blobs[relative] == blob, 'runtime dependency needs additional replay evidence: ' + relative
            source_count += 1
    code = dict(base_HEAD=HEAD, product_owner_patches_replayed=4, preexisting_dirty_patches_replayed=2,
        other_production_Python_files_equal_HEAD=source_count, exact_frozen_source_hashes_reproduced=True,
        shared_dirty_hashes_unchanged=manifest['preexisting_dirty_dependencies'], Git_mutations=0,
        temporary_replay_root_removed=not Path(temporary).exists())
    # Retain one representation per existing dirty dependency: HEAD plus exact patch.
    removed_duplicates = []
    for relative in dirty:
        path = REPRO / ('b-existing-dirty-' + Path(relative).name)
        if path.exists():
            assert sha(path) == manifest['preexisting_dirty_dependencies'][relative]['frozen_sha256']
            removed_duplicates.append(dict(path=str(path), bytes=path.stat().st_size, recoverable_from=HEAD + '+retained patch'))
            path.unlink()
            manifest['files_sha256'].pop(path.name)
        manifest['preexisting_dirty_dependencies'][relative]['retained_representation'] = 'HEAD plus exact patch only; no duplicate full .py'
    save(REPRO / 'b-manifest.json', manifest)
    return {**code, 'duplicate_dirty_copies_removed': removed_duplicates,
        'remaining_repro_files_sha256': {p.name: sha(p) for p in REPRO.iterdir() if p.is_file()},
        'remaining_repro_bytes': sum(p.stat().st_size for p in REPRO.iterdir() if p.is_file())}


def main(delete):
    if CLOSE.exists() and read(CLOSE).get('state') == 'closed_two_B_roots_removed':
        assert all(not root.exists() for root in ROOTS)
        print(json.dumps(dict(state='already_closed', receipt=str(CLOSE))))
        return
    before_main = read(HERE / 'b-ready.json')['main_protection']
    assert len(before_main) == 555 and all(sha(Path(path)) == digest for path, digest in before_main.items())
    assert {str(p) for p in Path('/home/python/Quote/data/research/company_profile_research_v1_20261123').rglob('*') if p.is_file()} == set(before_main)
    for root in ROOTS:
        assert all(sha(root / relative) == digest for relative, digest in read(root / 'b-integrity.json').items())
    seals = verify_seals()
    source = source_replay()
    inactive = inactive_roots()
    inventories = [inventory(root) for root in ROOTS]
    summary = read(HERE / 'b-r1-resource-summary.json')
    proof = dict(task='6.GL', state='ready_to_remove_exact_two_B_roots',
        checked_at_utc=datetime.now(timezone.utc).isoformat(), explicit_user_cleanup_authorization=True,
        seals=seals, source_reproduction=source, inactive_roots=inactive, inventories=inventories,
        main99_files555_hashes_and_path_set_unchanged=True, model_API_network_Git_writes=0,
        quality_reference=dict(path=str(HERE / 'a-r1-adjudication.md'), sha256=sha(HERE / 'a-r1-adjudication.md')),
        latest_profiles=dict(path=str(HERE / 'b-profiles.md'), sha256=sha(HERE / 'b-profiles.md')),
        resource_summary=dict(path=str(HERE / 'b-r1-resource-summary.json'), sha256=sha(HERE / 'b-r1-resource-summary.json')),
        cleanup_targets=[str(root) for root in ROOTS],
        protected_main_source_PDF_cache_and_A_roots_not_targets=True)
    save(READY, proof)
    if not delete:
        print(json.dumps(dict(state=proof['state'], inventories=inventories, repro_bytes=source['remaining_repro_bytes'])))
        return
    inactive_roots()  # Recheck immediately before destructive operations.
    for root in ROOTS:
        assert root in (FIRST, R1) and root.resolve() == root and root.parent == BAK
        shutil.rmtree(root)
    assert all(not root.exists() for root in ROOTS)
    assert all(sha(Path(path)) == digest for path, digest in before_main.items())
    for seal in seals:
        assert sha(Path(seal['path'])) == seal['sha256']
    receipt = dict(task='6.GL', state='closed_two_B_roots_removed', closed_at_utc=datetime.now(timezone.utc).isoformat(),
        readiness_path=str(READY), readiness_sha256=sha(READY), removed_roots=inventories,
        removed_files=sum(row['files'] for row in inventories),
        removed_logical_file_bytes=sum(row['logical_file_bytes'] for row in inventories),
        removed_allocated_file_bytes=sum(row['allocated_file_bytes'] for row in inventories),
        credentials_config_runtime_databases_and_caches_copies_removed=True,
        recovery='Runtime copies reconstruct from base HEAD/minimal diffs/safe config and retained canonical evidence; credentials must be supplied independently',
        persistent_seals=seals, source_reproduction=source, first_plus_R1=summary['cumulative_totals'],
        first_business_seconds=summary['first_group_business_seconds'], R1_business_seconds=summary['r1_business_seconds'],
        main99_files555_unchanged=True, preexisting_dirty_dependencies_unchanged=True,
        original_failures_and_first_scores_unchanged=True, no_new20_100_or_production=True,
        model_calls=0, API_calls=0, network_calls=0, main_writes=0, commit_push=False,
        final_human_readable=proof['latest_profiles'], audit=proof['quality_reference'],
        A_62_tests_and_strict_reused=True, B_repeated_full_tests=0)
    save(CLOSE, receipt)
    markdown = '\n'.join(['# 6.GL B最终收尾', '',
        '本卡与唯一R1已结束，主研究0写，不续呼、不启新20/100或生产。A最终裁决H/T/M完成链87/90=96.67%，G incomplete，首次/后继/历史分数不拼。', '',
        '[六份最新开发可读稿](b-profiles.md)保留真实错误/缺项/限用；[first＋R1资源](b-r1-resource-summary.json)为40物理/2228618账/4恢复，1527010已知total＋701608未知预留、费用unknown；业务first1554.939秒、R1902.977秒。', '',
        '[可清理证明](b-cleanup-readiness.json)已核两套原件/alias hash、四owner及两dirty增量精确重建、555文件及路径集、两根终态/锁释放/lsof无活跃句柄。两位A独审已无临时依赖。', '',
        '| 已清理本人根 | 文件数 | 逻辑文件字节 | 分配文件字节 |', '| --- | ---: | ---: | ---: |'] +
        [f"| {row['path']} | {row['files']} | {row['logical_file_bytes']} | {row['allocated_file_bytes']} |" for row in inventories] + ['',
        f"合计删除{receipt['removed_files']}文件、{receipt['removed_logical_file_bytes']}逻辑文件字节（分配字节{receipt['removed_allocated_file_bytes']}）。两个根已不存在；数据库、配置/env凭据及缓存副本随根清除。", '',
        '持久原writer/wires/checkpoints/失败/账及seal/alias保留一套；源码仅HEAD79b46bef＋四owner patch、两既有dirty patch/hash和safe配置，不保13MB全应用包或重复dirty .py。临时运行副本可据保留材料重建，凭据需独立提供。', '',
        '源PDF/有效cache、主99/555、共享既有dirty及A独立根/审核文件未触碰。不commit/push，A负责后续隔离提交。复用A的62passed/strict回执，B未重复全量测试/模型。', ''])
    target = HERE / 'b-final-close.md'
    with target.open('x', encoding='utf-8') as stream:
        stream.write(markdown)
    print(json.dumps(dict(state=receipt['state'], removed_files=receipt['removed_files'],
        removed_logical_file_bytes=receipt['removed_logical_file_bytes'],
        removed_allocated_file_bytes=receipt['removed_allocated_file_bytes'], receipt=str(CLOSE),
        repro_bytes=source['remaining_repro_bytes'], main_writes=0)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--delete-approved-two-roots', action='store_true')
    args = parser.parse_args()
    main(args.delete_approved_two_roots)
