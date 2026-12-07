"""One short old GR/GZ fixture through unchanged HB real finite host; no network.

submit/collect are a split caller-exit check. Worker produces only temporary
DB/source/wire data; collect retains a compact receipt and removes owned roots.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

from hosted_run import hb, write
from prepare import (
    BAK,
    GZ,
    HB,
    HERE,
    REPO,
    environment,
    module,
    offline,
    read,
    save,
    sha,
)


def worker(root):
    os.chdir(REPO)  # HB private host cwd must not change app-relative config.
    os.environ['QUOTE_DEV_LOG_DIR'] = str(root/'logs')
    sys.addaudithook(offline)
    old = module('unchanged_gz_fixture', GZ/'controlled_verify.py')
    old.HERE = root  # even a failed harness cannot overwrite historical evidence
    old.bootstrap()
    try:
        proof = old.run(root, case='v19_core')
        stages = [c['stage'] for c in proof['calls']]
        assert stages == ['select','extract','shard','macro','repair','final']*2
        assert proof['query_export_fresh_equal'] and proof['one_client_one_budget']
        write(root/'fixture-proof.json', dict(state='passed', started_from='HB actual finite transient worker',
            original_owner='execute_configured_task(action=run)', old_fixture='GR only; GZ v19_core harness reused',
            real_supplier_calls=0, network_attempts=proof['network_attempts'], mock_physical=12,
            stages=stages, one_budget=proof['one_client_one_budget'],
            one_core_enrich=proof['one_enrichment_only'], pending_preserved=proof['parent_unchanged'],
            optional_gaps_preserved=proof['optional_gaps_preserved'],
            nonempty_repair_final=proof['nonempty_repair_and_own_final_each_reading'],
            query_export_fresh_equal=proof['query_export_fresh_equal'],
            fixture_ledger_tokens=proof['ledger']['charged_tokens'], semantic_quality='not_assessed',
            new20_source_or_answers_used=False, task_entry_sha256=sha(REPO/'research/company_profile/task_entry.py'),
            operations_sha256=proof['verified_operations_sha256']))
    finally:
        logging.shutdown()


def submit():
    environment()
    root = Path(tempfile.mkdtemp(prefix='company-profile-6hc-b2-controlled-'))
    host_root = BAK/('company-profile-6hb-b2-6hc-controlled-'+root.name.rsplit('-', 1)[-1])
    command = ['/bin/bash', str(REPO/'scripts/quote_dev_env.sh'), sys.executable, str(HERE/'controlled.py'),
               'worker', '--root', str(root)]
    status = hb().start(host_root, command, business_window_sec=90, shutdown_margin_sec=10, stop_grace_sec=5)
    save('controlled-pending.json', dict(root=str(root), host_root=str(host_root), submitted_wall=time.time(),
          state=status, ownership='6.HC/B2 only; reused unchanged HB path constraint'))
    print(json.dumps(dict(state='submitted_then_caller_exits', root=str(root), status=status)))


def collect():
    pending = read(HERE/'controlled-pending.json')
    root, host_root = Path(pending['root']), Path(pending['host_root'])
    assert root.parent==BAK and root.name.startswith('company-profile-6hc-b2-controlled-')
    assert host_root.parent==BAK and host_root.name.startswith('company-profile-6hb-b2-6hc-controlled-')
    host = hb()
    terminal = host.status(host_root)
    if terminal['state'] != 'terminal':
        raise ValueError('worker not terminal; retain marker and await bounded host result')
    if terminal['result']!='normal' or not (root/'fixture-proof.json').exists():
        save('controlled-host-result.json', dict(state='failed', host=terminal, retained_root=str(root)))
        raise ValueError('controlled host failed; retain exact failure evidence')
    result = read(root/'fixture-proof.json')
    result.update(host_terminal=terminal, hb_operator_sha256=sha(HB/'hosted_execution.py'),
        completed_after_submit=terminal['finished_at']>pending['submitted_wall'])
    # Exercise HB's real duplicate-start rejection without another process.
    try:
        host.start(host_root, ['/bin/false'], business_window_sec=90, shutdown_margin_sec=10)
    except FileExistsError:
        result['duplicate_host_start_rejected'] = True
    else:
        raise AssertionError('duplicate host start was accepted')
    size = sum(p.stat().st_size for base in (root,host_root) for p in base.rglob('*') if p.is_file())
    result['cleanup'] = dict(roots=[str(root),str(host_root)], logical_bytes=size,
                            terminal_verified=True, reconstructable=True)
    save('controlled-host-result.json', result)
    shutil.rmtree(root)
    shutil.rmtree(host_root)
    (HERE/'controlled-pending.json').unlink()
    print(json.dumps({k:result[k] for k in ('state','mock_physical','real_supplier_calls','query_export_fresh_equal','cleanup')}))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('submit','worker','collect'))
    parser.add_argument('--root', type=Path)
    args=parser.parse_args()
    environment()
    if args.action=='submit':
        submit()
    elif args.action=='collect':
        collect()
    else:
        root=args.root.resolve(strict=True)
        if root.parent!=BAK or not root.name.startswith('company-profile-6hc-b2-controlled-'):
            raise ValueError('not this controlled fixture root')
        worker(root)
