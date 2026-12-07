"""A-only short real-host checks; zero supplier calls and no quote-system changes."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import time


REPO = Path('/home/python/Quote')
BAK = REPO / 'data/QuoteBak'
HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('hosted_6hb', HERE / 'hosted_execution.py')
assert spec is not None and spec.loader is not None
host = importlib.util.module_from_spec(spec)
spec.loader.exec_module(host)


def save(path, value):
    with path.open('x', encoding='utf-8') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def command(body):
    return ['/bin/bash', str(REPO / 'scripts/quote_dev_env.sh'), '/usr/bin/python3', '-c', body]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('submit', 'complete'))
    parser.add_argument('--root', type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve(strict=True)
    assert root.parent == BAK and root.name.startswith('company-profile-6hb-b2-a-live-')
    assert all(os.environ.get(k) == str(BAK) for k in ('TMPDIR','TMP','TEMP','SQLITE_TMPDIR'))
    if args.action == 'submit':
        result = host.start(root / 'normal', command(
            'import json,os,time;from pathlib import Path;time.sleep(5);'
            'keys=("TMPDIR","TMP","TEMP","SQLITE_TMPDIR");'
            'assert all(os.environ.get(k)=="/home/python/Quote/data/QuoteBak" for k in keys);'
            'Path("once.json").write_text(json.dumps({"at":time.time(),"executions":1,"temp_values_fixed":True}))'),
            business_window_sec=20, shutdown_margin_sec=5, stop_grace_sec=5)
        receipt = dict(returned_at=time.time(), caller_pid=os.getpid(), result=result)
        assert not (root / 'normal/work/once.json').exists(), 'worker finished before submission returned'
        save(root / 'submit.json', receipt)
        print(json.dumps(dict(state='submitted_then_caller_exits', root=str(root), **receipt)))
        return
    prior = json.loads((root / 'submit.json').read_text())
    cases = ('normal','nonzero','stopped','limited')
    try:
        host.start(root / 'nonzero', command('raise SystemExit(7)'),
            business_window_sec=15, shutdown_margin_sec=5, stop_grace_sec=5)
        host.start(root / 'limited', command('import time;time.sleep(30)'),
            business_window_sec=1, shutdown_margin_sec=5, stop_grace_sec=5)
        host.start(root / 'stopped', command('import time;time.sleep(30)'),
            business_window_sec=30, shutdown_margin_sec=5, stop_grace_sec=5)
        stop = host.stop(root / 'stopped')
        end = time.monotonic() + 20
        while time.monotonic() < end and any(not (root / c / 'terminal.json').exists() for c in cases):
            time.sleep(0.1)
        terminals = {c:host.status(root / c) for c in cases}
        assert terminals['normal']['result'] == 'normal', terminals
        assert terminals['nonzero']['telemetry']['EXIT_STATUS'] == '7', terminals
        assert terminals['stopped']['result'] == 'explicit-stop', terminals
        assert terminals['limited']['telemetry']['SERVICE_RESULT'] == 'timeout', terminals
        once = json.loads((root / 'normal/work/once.json').read_text())
        assert once['at'] > prior['returned_at']
        try:
            host.start(root / 'normal', command('raise SystemExit(99)'),
                business_window_sec=20, shutdown_margin_sec=5, stop_grace_sec=5)
        except FileExistsError:
            duplicate_blocked = True
        else:
            raise AssertionError('duplicate start executed')
        proof = dict(state='short_host_checks_passed', scope='4 finite transient user units; no models/network/main-store',
            first_caller_returned_at=prior['returned_at'], worker_completed_after_return=once,
            duplicate_blocked=duplicate_blocked, stop_result=stop, terminals=terminals,
            host_source_sha256=hashlib.sha256((HERE/'hosted_execution.py').read_bytes()).hexdigest(),
            session_limit=host.SESSION_LIMIT, no_signal_ignored=True,
            runtime_limit_label=terminals['limited']['result'])
        save(root / 'host-smoke.json', proof)
        print(json.dumps(proof, ensure_ascii=False))
    finally:
        for case in cases:
            if (root / case / 'run.json').exists() and not (root / case / 'terminal.json').exists():
                host.stop(root / case)


if __name__ == '__main__':
    main()
