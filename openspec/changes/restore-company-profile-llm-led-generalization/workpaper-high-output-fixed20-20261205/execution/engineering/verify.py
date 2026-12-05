"""Offline GU fix verification. All generated files stay under this directory."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parent
REPO = Path('/home/python/Quote')
RUNTIME = REPO / 'data/QuoteBak/company-profile-6gu-b2-runtime-20261205'
PORTABLE = os.environ.get('QUOTE_FIX_FIXTURE_ONLY') == '1'
assert ROOT == REPO / 'data/QuoteBak/company-profile-6gu-fix-b-20261205'
assert all(os.environ.get(k) == str(REPO / 'data/QuoteBak')
           for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
sys.path.insert(0, str(REPO))
sys.dont_write_bytecode = True
tempfile.tempdir = str(ROOT)
for key in ('XDG_CACHE_HOME', 'RUFF_CACHE_DIR', 'MYPY_CACHE_DIR', 'MPLCONFIGDIR', 'QUOTE_DEV_LOG_DIR'):
    os.environ[key] = str(ROOT / 'cache' / key.lower())


def bounded(event, args):
    if event in {'socket.connect', 'socket.getaddrinfo', 'os.system'}:
        raise RuntimeError('GU offline verification forbids ' + event)
    if event == 'subprocess.Popen' and Path(args[0]).name not in {'ldconfig', 'objdump', 'gcc', 'cc'}:
        raise RuntimeError('GU offline verification forbids subprocess ' + str(args[0]))
    if event == 'open':
        path, mode, flags = args
        if PORTABLE and isinstance(path, (str, bytes, os.PathLike)) and Path(os.fsdecode(path)).resolve().is_relative_to(RUNTIME):
            raise RuntimeError('Portable fixture verification forbids even reading the original runtime')
        writing = isinstance(mode, str) and any(c in mode for c in 'wax+')
        writing |= isinstance(flags, int) and bool(flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC))
        if writing and not isinstance(path, int) and path != '/dev/null' and not Path(os.fsdecode(path)).resolve().is_relative_to(ROOT):
            raise RuntimeError('GU verification write outside own directory: ' + str(path))


sys.addaudithook(bounded)
runtime = RUNTIME
protected = [REPO / 'research/company_profile/core_evidence_selection.py',
             REPO / 'research/company_profile/core_skeleton.py']
if PORTABLE:
    protected += list((REPO / 'tests/fixtures/company_profile').glob('review_owner_hint_*_6gu.json.gz'))
else:
    protected += [runtime / 'app/research/company_profile' / (name + '.py')
                  for name in ('workpaper_review', 'workpaper_llm', 'task_entry', 'runtime')]
    for task, work in (
        ('profile-http-889d13e9688765a41cb2e69a428322b5', 'bp-work-7a247da9ea5b29709a7afa4f'),
        ('profile-http-f0d21d27be6fc2207d744d90578e9ad2', 'bp-work-3fc7063233a3928e0ba2cf26'),
    ):
        protected += list((runtime / 'checkpoints/executions' / task).rglob('*.json'))
        protected += [runtime / 'output/company_profile_common_core.v1' / (work + '.json'),
                      runtime / 'output/company_profile_common_core.v1/checkpoints' / (work + '.json')]
before = {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in protected}


def main():
    import pytest
    from utils.logging_manager import LogConfig, LoggingManager

    LoggingManager().configure(LogConfig(enable_console=False, enable_file=False,
        log_directory=str(ROOT / 'logs')))
    args = sys.argv[1:] or ['tests/unit/test_research/test_company_profile_review_owner_hint.py']
    label = os.environ.get('QUOTE_FIX_VERIFY_LABEL', 'direct')
    assert label.isalnum()
    code = pytest.main(['--noconftest', '-o', 'cache_dir=' + str(ROOT / 'cache/pytest'), '--basetemp', str(ROOT / 'pytest'),
                        '--junitxml', str(ROOT / ('junit-' + label + '.xml')), '--log-file', str(ROOT / 'pytest.log'),
                        '--show-capture=no', '-q', *args])
    after = {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in protected}
    assert before == after, 'Protected originals/parallel files changed'
    changed = ['workpaper_review.py', 'workpaper_llm.py', 'task_entry.py', 'runtime.py']
    code_hashes = {name: hashlib.sha256((REPO / 'research/company_profile' / name).read_bytes()).hexdigest()
                   for name in changed}
    summary = ROOT / ('fixture-verification.json' if PORTABLE else 'verification.json')
    previous = json.loads(summary.read_text()) if summary.exists() else {}
    runs = previous.get('runs', [dict(label='direct', pytest_args=previous['pytest_args'], exit_code=previous['exit_code'])]
                        if previous.get('exit_code') == 0 else [])
    runs.append(dict(label=label, pytest_args=args, exit_code=int(code)))
    summary.write_text(json.dumps(dict(
        kind='offline_engineering_only', real_model_requests=0, new_business_tasks=0,
        pytest_args=args, exit_code=int(code), protected_unchanged=True,
        protected_sha256=before, implementation_sha256=code_hashes, runs=runs,
        original_runtime_reads_forbidden=PORTABLE), indent=2) + '\n')
    return code


if __name__ == '__main__':
    raise SystemExit(main())
