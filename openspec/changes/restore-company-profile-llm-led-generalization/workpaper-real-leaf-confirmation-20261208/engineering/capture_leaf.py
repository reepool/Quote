"""6.HD: original HC leaf, real registration, one non-forwarding HTTP capture.

--prepare is offline and creates no authority. A alone runs --capture with
--allow-dns-tls in the approved environment, once per root/stock. No dispatch,
host unit, LLM response or company profile is provided by this harness.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import importlib.util
import json
import marshal
import os
import shutil
import signal
import socket
import sys
import tarfile
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

REPO = Path('/home/python/Quote')
BAK = REPO / 'data/QuoteBak'
HERE = Path(__file__).resolve().parent
CHANGE = HERE.parent.parent
HC = CHANGE / 'workpaper-hosted-prospective20-20261207'
HC_REL = HC.relative_to(REPO) / 'engineering'
GZ_REL = CHANGE.relative_to(REPO) / 'workpaper-v19-prospective20-20261207/engineering'
CASES = ('603181.SH', '920020.BJ')
HOSTS = {'scorpio.reepool.com', 'api.deepseek.com', 'open.bigmodel.cn'}
LABEL = 'CONTROLLED_CAPTURE_ONLY'
PREFIX = 'company-profile-6hc-b2-6hd-b1-'


class BoundaryCaptured(BaseException):
    """Not a provider response/error: unwind the real owner without recovery."""


class CaptureInterrupted(BaseException):
    """A stopped the short worker; cleanup authority without retrying."""


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def read(path):
    return json.loads(Path(path).read_text())


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with path.open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def environment():
    if not os.path.ismount(BAK) or not os.access(BAK, os.W_OK):
        raise ValueError('QuoteBak must be mounted and writable')
    if any(os.environ.get(k) != str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR')):
        raise ValueError('use scripts/quote_dev_env.sh')
    # Even import bytecode/logs stay out of the source/shared cache tree.
    sys.dont_write_bytecode = True


def private_root(path):
    if Path(path).is_symlink():
        raise ValueError('root symlinks are not allowed')
    root = Path(path).resolve(strict=True)
    if (root.parent != BAK or not root.name.startswith(PREFIX)
            or root.stat().st_mode & 0o077):
        raise ValueError('requires private 0700 immediate QuoteBak/' + PREFIX + '*')
    return root


class SocketAudit:
    """Only original dns_tls can temporarily resolve/connect permitted TLS hosts."""

    def __init__(self):
        self.in_preflight = False
        self.addresses = set()
        self.events = []
        self.resolver_hook = None

    def __call__(self, event, args):
        network = event.startswith('socket.') and event not in {'socket.__new__', 'socket.gethostname'}
        if not network and event not in {'http.client.connect', 'http.client.send'}:
            return
        permitted = False
        if self.in_preflight and event == 'socket.getaddrinfo':
            permitted = args[0] in HOSTS and args[1] == 443
        elif self.in_preflight and event == 'socket.connect':
            address = args[1]
            permitted = (isinstance(address, tuple) and len(address) >= 2
                         and (address[0], address[1]) in self.addresses)
        self.events.append(dict(event=event, allowed=permitted, phase='dns_tls' if self.in_preflight else 'closed'))
        if not permitted:
            raise PermissionError('6.HD socket/HTTP boundary closed: ' + event)

    def dns_wrapper(self, original, enabled):
        def forward(hosts):
            if not enabled or not hosts or not hosts <= HOSTS or self.in_preflight:
                raise PermissionError('A must explicitly enable original permitted DNS/TLS only')
            resolver = socket.getaddrinfo
            self.resolver_hook = dict(original_source_sha256=sha(socket.__file__),
                original_code_sha256=hashlib.sha256(marshal.dumps(resolver.__code__)).hexdigest(),
                original_calls=0, original_returns=0)

            def resolve(*args, **kwargs):
                self.resolver_hook['original_calls'] += 1
                rows = resolver(*args, **kwargs)
                self.resolver_hook['original_returns'] += 1
                self.addresses.update((row[4][0], row[4][1]) for row in rows)
                return rows

            self.in_preflight = True
            socket.getaddrinfo = resolve
            try:
                return original(hosts)  # Real DNS and TLS; no success substitution.
            finally:
                socket.getaddrinfo = resolver
                self.in_preflight = False
                self.addresses.clear()
        return forward


def prepare(root):
    """Mechanical existing pins, current source seal, three compressed natives only."""
    if any(root.iterdir()):
        raise FileExistsError('prepare requires a new empty root')
    write(root / 'capture-owner.json', dict(label=LABEL, paid_authorization=False,
          cleanup='exclusive .worker.lock; partial prepare is also rebuildable'))
    prep = load('hd_prepare_source', HC / 'engineering/prepare.py')
    files = prep.identities()
    app = root / 'app'
    for name, expected in files.items():
        target = app / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO / name, target)
        if sha(target) != expected:
            raise ValueError('source changed while sealing')
    index = read(HC / 'engineering/plans-index.json')
    cohort = read(HC / 'source/cohort.json')
    caches = read(HC / 'source/cache-index.json')
    references = read(HC / 'reference-freeze.json')
    if (len(index['plans']) != 20 or cohort['order'][:2] != list(CASES)
            or index['cohort_sha256'] != sha(HC / 'source/cohort.json')
            or caches['input_cohort_sha256'] != index['cohort_sha256']
            or references['cohort_sha256'] != index['cohort_sha256']):
        raise ValueError('original 20/reference/native pins disagree')
    plans, natives = {}, {}
    missing = {code: row for code, row in caches['assets'].items()
               if not Path(row['artifact_path']).is_file()}
    if set(missing) - {'603197.SH', '002028.SZ', '920035.BJ'}:
        raise ValueError('canonical native missing; no regeneration permitted')
    # Never extractall: no historical DB, PDF, authority or source copies.
    if missing:
        with tarfile.open(HC / 'execution/original-execution.tar.gz', 'r:gz') as archive:
            for code, row in missing.items():
                member = archive.getmember('native/' + code + '.json.gz')
                if not member.isfile():
                    raise ValueError('native archive entry is not regular')
                target = root / 'native' / (code + '.json.gz')
                target.parent.mkdir(exist_ok=True)
                with archive.extractfile(member) as source, target.open('xb') as destination:
                    shutil.copyfileobj(source, destination)
                if sha(target) != row['artifact_sha256']:
                    raise ValueError('compressed native hash mismatch')
    for row in index['plans']:
        code = row['instrument_id']
        template = HC / row['path']
        plan = read(template)
        if (sha(template) != row['sha256'] or plan['authorization_status'] != 'planned'
                or plan['approval_reference']):
            raise ValueError('only original planned templates may be reused')
        base = root / 'companies' / code
        plan.update(output_root=str(base / 'output'), checkpoint_root=str(base / 'checkpoints'))
        target = root / 'planned' / (code + '.json')
        write(target, plan)
        plans[code] = dict(path=str(target), sha256=sha(target))
        native = dict(caches['assets'][code])
        if code in missing:
            target = root / 'native' / (code + '.json.gz')
            native.update(artifact_path=str(target), sealed_path=str(target))
        natives[code] = native
    bindings = {str(path): sha(path) for path in
                (HC / 'source/cohort.json', HC / 'source/cache-index.json',
                 HC / 'reference-freeze.json', REPO / GZ_REL / 'live_operator.py')}
    frozen = dict(root=str(root), app=str(app), files=files, plans=plans,
                  order=cohort['order'], companies=cohort['companies'], native=natives,
                  source_bindings=bindings, host_root=str(root / 'HOST_FORBIDDEN'),
                  authorization_status='planned', supplier_calls=0, secrets_copied=False)
    write(root / 'seal.json', frozen)
    write(root / 'capture-only.json', dict(label=LABEL, stock_options=CASES,
          seal_sha256=sha(root / 'seal.json'), harness_sha256=sha(__file__),
          paid_authorization=False, dispatch_allowed=False))
    return dict(state='prepared_capture_only_no_authority', root=str(root), plans=20,
                compressed_natives_copied=len(missing), source_files=len(files))


def controlled_authority(root, runner):
    """Exact original local validation shape; never a human fee/dispatch grant."""
    frozen = read(root / 'seal.json')
    references = read(HC / 'reference-freeze.json')
    write(root / 'a-final-freeze.json', dict(label=LABEL, seal_sha256=sha(root / 'seal.json'),
          core_conditions=60, company_count=20, human_references_excluded_from_model=True,
          reference_files={str(REPO / r['path']): r['sha256'] for r in references['references'].values()}))
    write(root / 'approval.json', dict(label=LABEL, authorization_status='authorized',
          approval_reference=LABEL, seal_sha256=sha(root / 'seal.json'), order=frozen['order'],
          a_final_freeze_sha256=sha(root / 'a-final-freeze.json'), scope='ordinary_first_run_only',
          human_paid_approval=False, capture_worker_only=True,
          budget=dict(companies=20, tokens=300000000, physical_requests=700, recoveries=160,
                      seconds=runner.GROUP_SECONDS, max_in_flight=2, successor_paid_entries=0,
                      priced_portion_cny='200', unpriced_total='unknown')))
    write(root / 'group-start.json', dict(label=LABEL, started_wall=time.time(),
          deadline_monotonic=time.monotonic() + runner.GROUP_SECONDS,
          business_seconds=runner.GROUP_SECONDS, dispatch_allowed=False))


def payload_body(payload):
    decoder = json.JSONDecoder()
    for message in payload.get('messages', []):
        if message.get('role') != 'user' or not isinstance(message.get('content'), str):
            continue
        content = message['content']
        for offset, char in enumerate(content):
            if char == '{':
                try:
                    value, end = decoder.raw_decode(content[offset:])
                except ValueError:
                    continue
                if isinstance(value, dict) and not content[offset + end:].strip() and 'report' in value:
                    return value
    raise ValueError('actual public report missing from wire payload')


class Capture:
    def __init__(self, root, stock):
        self.root, self.stock = root, stock
        self.calls, self.evidence = 0, None

    async def send(self, url, headers, payload, timeout_seconds):
        del headers  # Never retain/forward/serialize authentication.
        self.calls += 1
        if self.calls != 1:
            raise BoundaryCaptured('capture delegate reentered; no recovery allowed')
        plan = read(self.root / 'companies' / self.stock / 'first-run.json')
        run = Path(plan['checkpoint_root']) / 'executions' / plan['run_id']
        ledger, receipt = read(run / 'budget.json'), read(run / 'receipts/001.json')
        if (len(ledger['attempts']) != 1 or ledger['attempts'][0]['status'] != 'reserved'
                or receipt['request'] != payload or 'response' in receipt
                or receipt['host'] != urlsplit(url).hostname):
            raise BoundaryCaptured('original admission/receipt not established')
        body = payload_body(payload)
        headings = {key: body[key] for key in ('section_columns', 'sections', 'heading_count') if key in body}
        self.evidence = dict(url=url, report=body['report'], model=payload.get('model'),
              heading_keys=list(headings), heading_sha256=digest(headings),
              heading_count=len(body.get('sections', [])),
              heading_preview=[row[:3] for row in body.get('sections', [])[:3]],
              section_guide_version=body.get('section_guide_version'),
              payload_sha256=digest(payload), original_receipt_at_capture_sha256=sha(run / 'receipts/001.json'),
              reserved_ledger_at_capture_sha256=sha(run / 'budget.json'),
              physical_requests_at_capture=ledger['physical_requests'], headers_retained=False)
        raise BoundaryCaptured('original guard/admission/receipt reached nonforwarding delegate')

    async def close(self):
        pass

    async def release_client(self):
        pass


def classify_outputs(output_root, stock):
    """Ask the original reader for profiles; pending checkpoints are not outputs."""
    from research.company_profile.reads import CompanyProfileReadService

    reader = CompanyProfileReadService(Path(output_root))
    queried = reader.query(instrument_ids=(stock,))
    return dict(profiles_written=[profile['instrument_id'] for profile in queried['profiles']],
                profile_query_state=queried['state'],
                checkpoint_files=sorted(reader.namespace_root.joinpath('checkpoints').glob('*.json')))


class Observation:
    """Call events only: no function body assertions or identity substitution."""

    def __init__(self, root, capture):
        self.root, self.capture = root, capture
        self.events, self.identities = [], {}
        self.original_init = None
        self.client_class = None
        self.returned_report = None
        self.registration = None
        self.seen_events = set()
        self.previous_profile = None
        self.previous_thread_profile = None

    def install(self):
        self.previous_profile = sys.getprofile()
        self.previous_thread_profile = threading.getprofile()
        threading.setprofile(self.profile)
        sys.setprofile(self.profile)

    def profile(self, frame, event, arg):
        if event not in {'call', 'return'}:
            return
        code = frame.f_code
        name = code.co_qualname
        filename = code.co_filename
        tracked = (
            filename.endswith('/engineering/hosted_run.py') and name in
            {'leaf', 'verify', 'expected_wire_report', 'send_guard', 'send_guard.<locals>.send', 'dns_tls'}
            or filename.endswith('/engineering/live_operator.py') and name in {'bootstrap', 'dependencies'}
            or filename.endswith('/company_profile/task_entry.py') and name in
            {'execute_configured_task', '_TaskReceiptTransport.send'}
            or filename.endswith('/business_profile_production_operations.py') and
            name == 'register_business_profile_shared_annual_report_asset'
            or filename.endswith('/llm/budget.py') and name in {'LlmRunBudget.reserve', 'LlmRunBudget.settle'}
            or filename.endswith('/llm/client.py') and name in {'LlmClient.__init__', 'LlmClient._send_attempt'}
        )
        if not tracked:
            return
        label = str(Path(filename).relative_to(self.root / 'app')) + ':' + name
        if label not in self.identities:
            self.identities[label] = dict(source_sha256=sha(filename),
                code_sha256=hashlib.sha256(marshal.dumps(code)).hexdigest())
        key = (label, event, threading.get_ident())
        if key not in self.seen_events:
            self.seen_events.add(key)
            self.events.append(dict(function=label, event=event, thread=threading.current_thread().name))
        if event == 'return' and name == 'expected_wire_report':
            self.returned_report = arg
        if event == 'return' and name == 'register_business_profile_shared_annual_report_asset':
            self.registration = arg
        if (event == 'return' and filename == str(self.root / 'app' / GZ_REL / 'live_operator.py')
                and name == 'bootstrap' and self.original_init is None):
            # The original bootstrap has completed. Use the EXISTING constructor
            # transport argument, keeping the real class/constructor/config/budget.
            from utils.llm.client import LlmClient

            original = LlmClient.__init__
            self.original_init, self.client_class = original, LlmClient
            capture = self.capture

            def injected(client, *args, **kwargs):
                if kwargs.get('transport') is not None:
                    raise ValueError('unexpected existing transport injection')
                kwargs['transport'] = capture
                kwargs['owns_transport'] = True
                original(client, *args, **kwargs)

            LlmClient.__init__ = injected

    def restore(self):
        sys.setprofile(self.previous_profile)
        threading.setprofile(self.previous_thread_profile)
        if self.original_init is not None:
            self.client_class.__init__ = self.original_init


def capture_leaf(root, stock, audit, allow_dns_tls):
    marker = read(root / 'capture-only.json')
    if (stock not in CASES or marker['label'] != LABEL or marker['paid_authorization']
            or marker['seal_sha256'] != sha(root / 'seal.json')
            or marker['harness_sha256'] != sha(__file__)):
        raise ValueError('capture-only seal/harness identity mismatch')
    if not allow_dns_tls:
        raise PermissionError('default closed: A must opt into original real DNS/TLS')
    # This marker also rejects process reentry after a failed preflight.
    write(root / 'capture-entry.json', dict(label=LABEL, stock=stock))
    sys.path.insert(0, str(root / 'app' / HC_REL))
    runner = load('hd_original_hc', root / 'app' / HC_REL / 'hosted_run.py')
    runner.private_root(root)
    delegate = Capture(root, stock)
    observer = Observation(root, delegate)
    original_dns = runner.dns_tls
    runner.dns_tls = audit.dns_wrapper(original_dns, allow_dns_tls)
    result = dict(label=LABEL, stock=stock, supplier_http=0, llm_responses=0,
                  semantic_success=False, old_HC_277901_ledger_touched=False)
    try:
        # Authority exists only while a hard-bound audited capture worker owns it.
        controlled_authority(root, runner)
        observer.install()
        try:
            runner.leaf(root, stock)
            result['termination'] = 'ERROR_original_leaf_returned_without_boundary'
        except BoundaryCaptured:
            result['termination'] = 'BoundaryCaptured'
            # Same real verify/leaf with its original entry marker. No DNS,
            # source re-registration, new budget or delegate call is possible.
            try:
                runner.leaf(root, stock)
            except FileExistsError:
                result['duplicate_leaf'] = 'FileExistsError'
        except BaseException as exc:  # noqa: BLE001 - redact any credential-bearing exception text
            # Exception text/tracebacks may contain credentials: retain type only.
            result['termination'] = type(exc).__name__
        finally:
            observer.restore()
            runner.dns_tls = original_dns
    finally:
        # No reusable fake approval or authorized execution plan survives handler.
        for name in ('approval.json', 'a-final-freeze.json', 'group-start.json',
                     'companies/' + stock + '/first-run.json'):
            (root / name).unlink(missing_ok=True)
    template = read(read(root / 'seal.json')['plans'][stock]['path'])
    run = Path(template['checkpoint_root']) / 'executions' / template['run_id']
    ledger_path, receipt_path = run / 'budget.json', run / 'receipts/001.json'
    ledger = read(ledger_path) if ledger_path.exists() else {}
    receipt = read(receipt_path) if receipt_path.exists() else {}
    outputs = classify_outputs(template['output_root'], stock)
    result.update(capture=delegate.evidence, delegate_calls=delegate.calls,
                  observations=observer.events, original_functions=observer.identities,
                  observation_scope='first call/return per function and thread; main + new worker threads',
                  socket_events=audit.events, **outputs,
                  original_resolver_hook=audit.resolver_hook,
                  ledger=dict(sha256=sha(ledger_path) if ledger else None,
                              physical_requests=ledger.get('physical_requests'),
                              statuses=[r['status'] for r in ledger.get('attempts', [])],
                              charged_tokens=ledger.get('charged_tokens'), usage='no supplier response; test reservation only'),
                  receipt=dict(sha256=sha(receipt_path) if receipt else None,
                               error_type=receipt.get('error_type'), has_response='response' in receipt),
                  dns_tls=read(root / 'companies' / stock / 'preflight.json')
                      if (root / 'companies' / stock / 'preflight.json').exists() else None,
                  original_expected_report=observer.returned_report,
                  source_registration_result=observer.registration,
                  authority_removed=True)
    result['checkpoint_files'] = [str(p.relative_to(root)) for p in result['checkpoint_files']]
    called = {e['function'].split(':', 1)[1] for e in observer.events if e['event'] == 'call'}
    required = {'verify', 'expected_wire_report', 'send_guard.<locals>.send',
                '_TaskReceiptTransport.send', 'execute_configured_task',
                'register_business_profile_shared_annual_report_asset', 'LlmRunBudget.reserve',
                'LlmRunBudget.settle', 'LlmClient.__init__', 'dns_tls', 'bootstrap'}
    result['passed'] = bool(delegate.evidence and delegate.calls == 1 and required <= called
        and result['termination'] == 'BoundaryCaptured' and not result['profiles_written']
        and result.get('duplicate_leaf') == 'FileExistsError'
        and delegate.evidence['report'] == observer.returned_report
        and ledger.get('physical_requests') == 1 and receipt.get('error_type') == 'BoundaryCaptured'
        and 'response' not in receipt and all(r['status'] == 'failed_or_cancelled' for r in ledger['attempts']))
    write(root / 'capture-summary.json', result)
    # Original request receipt/DB remain TEMPORARY for A inspection, never copied
    # as durable evidence. --cleanup removes them after compact evidence retained.
    return dict(state='boundary_captured' if result['passed'] else 'capture_failed',
                passed=result['passed'], summary=str(root / 'capture-summary.json'))


def cleanup(root):
    """Only roots created here, after A has retained the single compact proof."""
    root = private_root(root)
    lock_path = root / '.worker.lock'
    with lock_path.open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        owner = root / 'capture-owner.json'
        marker = read(owner)
        if marker.get('label') != LABEL or marker.get('paid_authorization') is not False:
            raise ValueError('not this harness owned root')
        interrupted_authority = (root / 'approval.json').exists()
        size = sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
        for child in root.iterdir():
            if child in (lock_path, owner):
                continue
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child)
            else:
                child.unlink()
        # Retain the ownership marker if deleting another child fails.
        owner.unlink()
    # NFS must not unlink an open lock: it becomes a busy .nfs* entry and
    # prevents rmdir. Closing above also releases the exclusive worker lock.
    lock_path.unlink()
    root.rmdir()
    return dict(state='owned_rebuildable_root_removed', root=str(root), bytes_removed=size,
                interrupted_test_authority_removed=interrupted_authority)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    for action in ('prepare', 'capture', 'cleanup'):
        actions.add_argument('--' + action, action='store_true')
    parser.add_argument('--root', type=Path)
    parser.add_argument('--stock', choices=CASES)
    parser.add_argument('--allow-dns-tls', action='store_true')
    args = parser.parse_args()
    environment()
    audit = SocketAudit()
    sys.addaudithook(audit)

    def interrupted(signum, frame):
        raise CaptureInterrupted('worker stopped')

    signal.signal(signal.SIGTERM, interrupted)
    if args.prepare and args.root is None:
        root = Path(tempfile.mkdtemp(prefix=PREFIX, dir=BAK))
    elif args.root is None:
        parser.error('--root required')
    else:
        root = private_root(args.root)
    try:
        if args.prepare:
            result = prepare(root)
        elif args.cleanup:
            result = cleanup(root)
        else:
            with (root / '.worker.lock').open('a') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                if args.stock is None:
                    parser.error('--stock required')
                result = capture_leaf(root, args.stock, audit, args.allow_dns_tls)
        print(json.dumps(result, ensure_ascii=False))
        return 1 if result.get('passed') is False else 0
    except BaseException as exc:  # noqa: BLE001 - fail closed, print type only, never credentials
        print(json.dumps(dict(state='failed_closed', error_type=type(exc).__name__)))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
