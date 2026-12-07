"""Offline standard-library tests. No real user unit, network, model or PID kill.

Run from any directory with the Quote development environment:
  python3 /absolute/path/to/engineering/test_hosted_execution.py -v

A-only real-host smoke commands (in the approved host environment; zero models):

  source /home/python/Quote/scripts/quote_dev_env.sh
  operator=/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-hosted-saved-follow-up-20261207/engineering/hosted_execution.py
  smoke_root=$(mktemp -d "$TMPDIR/company-profile-6hb-b2-a-smoke-XXXXXX")
  printf '%s\n' "$smoke_root"
  python3 "$operator" start --run-directory "$smoke_root/normal" --business-window-sec 5 --shutdown-margin-sec 2 --stop-grace-sec 1 -- /usr/bin/python3 -c 'import time; from pathlib import Path; time.sleep(3); Path("once").write_text("one execution")'
  test ! -e "$smoke_root/normal/work/once"
  # The preceding assertion must pass to prove completion was not already observed.
  python3 "$operator" start --run-directory "$smoke_root/normal" --business-window-sec 5 --shutdown-margin-sec 2 --stop-grace-sec 1 -- /usr/bin/python3 -c 'raise SystemExit(99)'
  # Previous repeated start MUST exit 2 without submission (also after terminal).
  python3 "$operator" start --run-directory "$smoke_root/nonzero" --business-window-sec 5 --shutdown-margin-sec 2 --stop-grace-sec 1 -- /usr/bin/python3 -c 'raise SystemExit(7)'
  python3 "$operator" start --run-directory "$smoke_root/stopped" --business-window-sec 10 --shutdown-margin-sec 2 --stop-grace-sec 1 -- /usr/bin/python3 -c 'import time; time.sleep(30)'
  python3 "$operator" stop --run-directory "$smoke_root/stopped"
  python3 "$operator" start --run-directory "$smoke_root/limited" --business-window-sec 1 --shutdown-margin-sec 1 --stop-grace-sec 1 -- /usr/bin/python3 -c 'import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(30)'
  # Run next in a LATER tool invocation (not the launch session); no long idle test.
  # Source quote_dev_env.sh again, assign operator as above, and set smoke_root
  # to the EXACT printed path; do not depend on earlier shell variables/globs.
  for case in normal nonzero stopped limited; do python3 "$operator" status --run-directory "$smoke_root/$case"; done
  test -f "$smoke_root/normal/work/once"
  # Expected durable results: normal / failed(exit 7) / explicit-stop /
  # runtime-limit(timeout, KILL). Check normal/work/once now exists, paired with
  # the earlier absent-file assertion, to prove post-return completion.
  # Keep this one evidence root for A's review, then A cleans its exact root only.

Linger=no is a session-shutdown limitation, NOT permanent hosting. These short
checks prove host lifecycle only, not model/TaskService semantics or a long SLO.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch


SPEC = importlib.util.spec_from_file_location(
    "card_hosted_execution", Path(__file__).with_name("hosted_execution.py"),
)
assert SPEC is not None and SPEC.loader is not None
host = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(host)
REAL_SUBPROCESS_RUN = subprocess.run


class TelemetryOnly:
    """Fail if implementation attempts to inspect any non-telemetry environment."""

    def __init__(self, result="success", code="exited", status="0"):
        self.values = {"SERVICE_RESULT": result, "EXIT_CODE": code, "EXIT_STATUS": status}
        self.reads: list[str] = []

    def get(self, key):
        if key not in self.values:
            raise AssertionError("non-telemetry environment access")
        self.reads.append(key)
        return self.values[key]


class HostedExecutionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not os.path.ismount(host.QUOTE_BAK) or not os.access(host.QUOTE_BAK, os.W_OK):
            raise RuntimeError("QuoteBak must be mounted and writable; no fallback")
        # This fresh root belongs only to this suite, which mocks ALL host calls.
        cls.root = Path(tempfile.mkdtemp(prefix="company-profile-6hb-b2-unittest-", dir=host.QUOTE_BAK))

    @classmethod
    def tearDownClass(cls):
        # No real service/process can be using this suite's mocked run directories.
        assert cls.root.parent == host.QUOTE_BAK
        assert cls.root.name.startswith("company-profile-6hb-b2-unittest-")
        shutil.rmtree(cls.root)

    def setUp(self):
        self.case = self.root / self._testMethodName
        self.case.mkdir(mode=0o700)
        self.run = self.case / "run"
        self.process = patch.object(host.subprocess, "run", return_value=Mock(returncode=0))
        self.called = self.process.start()
        self.addCleanup(self.process.stop)

    def launch(self, **kwargs):
        return host.start(
            self.run, ["/usr/bin/python3", "-c", "raise SystemExit(0)"],
            business_window_sec=4, shutdown_margin_sec=2, stop_grace_sec=1, **kwargs,
        )

    def finish(self, result="success", code="exited", status="0"):
        environment = TelemetryOnly(result, code, status)
        with patch.object(host.os, "environ", environment):
            value = host._post(self.run)
        self.assertEqual(environment.reads, ["SERVICE_RESULT", "EXIT_CODE", "EXIT_STATUS"])
        return value

    def test_transient_bounded_service_returns_without_waiting(self):
        value = self.launch()
        self.assertEqual(value["result"], "unknown")
        self.assertEqual(value["submission"]["state"], "submitted")
        self.assertFalse(value["worker_started"])
        argv = self.called.call_args.args[0]
        self.assertEqual(argv[0], "/usr/bin/systemd-run")
        for option in (
            "--user", "--collect", "--property=Type=exec", "--property=Restart=no",
            "--property=KillMode=control-group", "--property=KillSignal=SIGTERM",
            "--property=SendSIGKILL=yes", "--property=RuntimeMaxSec=6s",
            "--property=TimeoutStopSec=1s", "--property=TimeoutStartSec=15s",
            "--property=UMask=0077", "--property=StandardOutput=null",
            "--property=StandardError=null", "--no-ask-password",
        ):
            self.assertIn(option, argv)
        for forbidden in ("--scope", "--wait", "--pipe", "--pty", "--no-block"):
            self.assertNotIn(forbidden, argv)
        self.assertIn("--description=Quote 6.HB bounded research worker", argv)
        self.assertIn(f"--property=WorkingDirectory={self.run}/work", argv)
        for variable in ("TMPDIR", "TMP", "TEMP", "SQLITE_TMPDIR"):
            self.assertIn(f"--setenv={variable}={host.QUOTE_BAK}", argv)
        self.assertIn("_post --run-directory", " ".join(argv))
        self.assertNotIn("env", self.called.call_args.kwargs)
        self.assertNotIn("shell", self.called.call_args.kwargs)
        self.assertEqual(self.called.call_args.kwargs["timeout"], 20)
        self.assertIn("Linger=no", value["session_limit"])
        for filename in ("run.json", "command.json", "submission.json"):
            self.assertEqual((self.run / filename).stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.run.stat().st_mode & 0o777, 0o700)

    def test_normal_exit_is_durable_without_systemctl(self):
        self.launch()
        value = self.finish()
        self.assertEqual(value["result"], "normal")
        self.called.reset_mock()
        self.assertEqual(host.status(self.run), value)
        self.called.assert_not_called()  # works even if unit was collected

    def test_nonzero_exit_is_failed_not_success(self):
        self.launch()
        value = self.finish("exit-code", "exited", "7")
        self.assertEqual(value["result"], "failed")
        self.assertEqual(value["telemetry"]["EXIT_STATUS"], "7")

    def test_exec_failure_is_failed(self):
        self.launch()
        self.assertEqual(self.finish("exit-code", "exited", "203")["result"], "failed")

    def test_explicit_stop_uses_only_exact_user_unit(self):
        self.launch()
        marker = host._read(self.run / "run.json")

        def stop_host(argv, **kwargs):
            self.assertEqual(argv, [
                "/usr/bin/systemctl", "--user", "--no-ask-password", "stop", marker["unit"],
            ])
            self.assertEqual(kwargs["timeout"], 22)
            self.assertTrue((self.run / "stop-request.json").exists())
            self.finish("success", "killed", "TERM")
            return Mock(returncode=0)

        self.called.side_effect = stop_host
        self.assertEqual(host.stop(self.run)["result"], "explicit-stop")
        self.called.reset_mock()
        host.stop(self.run)
        self.called.assert_not_called()

    def test_graceful_explicit_stop_is_not_normal(self):
        self.launch()
        host.stop(self.run)
        self.assertEqual(self.finish()["result"], "explicit-stop")

    def test_early_stop_timeout_preserves_failure_and_separate_intent(self):
        self.launch()
        host.stop(self.run)
        value = self.finish("timeout", "killed", "KILL")
        self.assertEqual(value["result"], "failed")
        self.assertEqual(value["telemetry"]["SERVICE_RESULT"], "timeout")
        self.assertTrue(value["stop_requested"])

    def test_runtime_timeout_with_later_stop_does_not_become_explicit_stop(self):
        self.launch()
        with patch.object(host.os, "execv"):
            host._execute(self.run)
        marker = host._read(self.run / "run.json")
        with patch.object(host.time, "monotonic", return_value=marker["created_monotonic"] + 8):
            host.stop(self.run)
            value = self.finish("timeout", "killed", "KILL")
        self.assertEqual(value["result"], "runtime-limit")
        self.assertEqual(value["telemetry"]["SERVICE_RESULT"], "timeout")
        self.assertTrue(value["stop_requested"])

    def test_runtime_timeout_with_stop_at_recorded_bound_is_not_manual_only(self):
        self.launch()
        with patch.object(host.os, "execv"):
            host._execute(self.run)
        started = host._read(self.run / "started.json")
        with patch.object(host.time, "monotonic", return_value=started["started_monotonic"] + 6):
            host.stop(self.run)
            value = self.finish("timeout", "killed", "KILL")
        self.assertEqual(value["result"], "runtime-limit")
        self.assertTrue(value["stop_requested"])

    def test_early_stop_timeout_is_not_runtime_just_because_post_is_late(self):
        self.launch()
        with patch.object(host.os, "execv"):
            host._execute(self.run)
        started = host._read(self.run / "started.json")
        with patch.object(host.time, "monotonic", return_value=started["started_monotonic"] + 1):
            host.stop(self.run)
        with patch.object(host.time, "monotonic", return_value=started["started_monotonic"] + 8):
            value = self.finish("timeout", "killed", "KILL")
        self.assertEqual(value["result"], "failed")
        self.assertEqual(value["telemetry"]["SERVICE_RESULT"], "timeout")
        self.assertTrue(value["runtime_limit_evidence"]["earlier_effective_stop"])

    def test_runtime_limit_including_forced_kill_is_durable(self):
        self.launch()
        with patch.object(host.os, "execv"):
            host._execute(self.run)
        marker = host._read(self.run / "run.json")
        with patch.object(host.time, "monotonic", return_value=marker["created_monotonic"] + 7):
            value = self.finish("timeout", "killed", "KILL")
        self.assertEqual(value["result"], "runtime-limit")
        self.assertEqual(host.status(self.run), value)

    def test_startup_timeout_is_not_runtime_limit(self):
        self.launch()
        self.assertEqual(self.finish("timeout", None, None)["result"], "failed")

    def test_unrequested_term_does_not_invent_explicit_stop(self):
        self.launch()
        self.assertEqual(self.finish("success", "killed", "TERM")["result"], "failed")

    def test_absent_telemetry_or_terminal_stays_unknown(self):
        self.launch()
        self.assertEqual(host.status(self.run)["result"], "unknown")
        self.assertEqual(self.finish(None, None, None)["result"], "unknown")

    def test_duplicate_start_is_rejected_even_after_collection(self):
        self.launch()
        with self.assertRaises(FileExistsError):
            self.launch()
        self.finish()
        with self.assertRaises(FileExistsError):
            self.launch()
        self.assertEqual(self.called.call_count, 1)

    def test_concurrent_duplicate_start_submits_once(self):
        def attempt():
            try:
                self.launch()
                return "submitted"
            except FileExistsError:
                return "duplicate"

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: attempt(), range(2)))
        self.assertCountEqual(results, ["submitted", "duplicate"])
        self.assertEqual(self.called.call_count, 1)

    def test_submission_timeout_stays_unknown_and_cannot_retry(self):
        self.called.side_effect = subprocess.TimeoutExpired("systemd-run", 20)
        self.assertEqual(self.launch()["submission"]["reason"], "submission-timeout")
        with self.assertRaises(FileExistsError):
            self.launch()
        self.assertEqual(host.status(self.run)["result"], "unknown")
        self.assertEqual(self.called.call_count, 1)

    def test_submission_rejection_does_not_fabricate_terminal(self):
        self.called.return_value = Mock(returncode=1)
        self.assertEqual(self.launch()["submission"]["state"], "unknown")
        self.assertFalse((self.run / "terminal.json").exists())

    def test_unavailable_manager_does_not_fallback(self):
        self.called.side_effect = OSError("not connected")
        self.assertEqual(self.launch()["result"], "unknown")
        self.assertEqual(self.called.call_count, 1)

    def test_stop_timeout_is_unknown_not_completion_or_retry(self):
        self.launch()
        self.called.side_effect = subprocess.TimeoutExpired("systemctl", 22)
        self.assertEqual(host.stop(self.run)["result"], "unknown")
        count = self.called.call_count
        host.stop(self.run)
        self.assertEqual(self.called.call_count, count)
        self.assertFalse((self.run / "terminal.json").exists())

    def test_rejected_stop_does_not_mislabel_later_normal_exit(self):
        self.launch()
        self.called.return_value = Mock(returncode=1)
        host.stop(self.run)
        value = self.finish()
        self.assertTrue(value["stop_requested"])
        self.assertEqual(value["stop_response"], {"returncode": 1})
        self.assertEqual(value["result"], "normal")

    def test_unsubmitted_stop_does_not_mislabel_later_normal_exit(self):
        self.launch()
        self.called.side_effect = OSError("cannot spawn systemctl")
        host.stop(self.run)
        self.assertEqual(self.finish()["result"], "normal")

    def test_stop_before_submission_receipt_cannot_race_launch(self):
        def submit(argv, **kwargs):
            with self.assertRaises(ValueError):
                host.stop(self.run)
            self.assertFalse((self.run / "stop-request.json").exists())
            return Mock(returncode=0)

        self.called.side_effect = submit
        self.launch()
        self.assertEqual(self.called.call_count, 1)

    def test_first_terminal_is_never_overwritten(self):
        self.launch()
        first = self.finish("exit-code", "exited", "7")
        self.assertEqual(self.finish(), first)

    def test_atomic_publication_is_exclusive_and_cleans_scratch(self):
        destination = self.case / "atomic.json"
        host._write_once(destination, {"saved": True})
        with self.assertRaises(FileExistsError):
            host._write_once(destination, {"saved": False})
        self.assertEqual(host._read(destination), {"saved": True})
        self.assertEqual(list(self.case.glob(".publish-*")), [])

    def test_literal_worker_argv_and_no_duplicate_exec(self):
        command = ["/usr/bin/python3", "-c", "pass", "$NO_EXPANSION", "%n", "with space", "中文"]
        host.start(self.run, command, business_window_sec=4, shutdown_margin_sec=2, stop_grace_sec=1)
        transport = self.called.call_args.args[0]
        self.assertNotIn("$NO_EXPANSION", transport)
        with patch.object(host.os, "execv") as execute:
            host._execute(self.run)
            execute.assert_called_once_with(command[0], command)
            with self.assertRaises(FileExistsError):
                host._execute(self.run)
            self.assertEqual(execute.call_count, 1)

    def test_invalid_scope_windows_and_relative_exec_never_submit(self):
        for directory, command, window, margin, grace in (
            (host.QUOTE_BAK / "company-profile-6hb-b1-not-ours", ["/bin/true"], 1, 1, 1),
            (Path("/var/tmp/not-ours"), ["/bin/true"], 1, 1, 1),
            (self.run, ["python3"], 1, 1, 1),
            (self.run, ["/bin/true"], 0, 1, 1),
            (self.run, ["/bin/true"], 4, 1, 2),
            (self.run, ["/bin/true"], 4, 1, 0),
            (self.run, ["/bin/true"], float("inf"), 1, 1),
        ):
            with self.subTest(directory=directory, window=window), self.assertRaises(ValueError):
                host.start(directory, command, business_window_sec=window,
                           shutdown_margin_sec=margin, stop_grace_sec=grace)
        self.called.assert_not_called()
        self.assertFalse(self.run.exists())

    def test_explicit_private_work_directory(self):
        work = self.case / "private"
        work.mkdir(mode=0o700)
        self.launch(work_directory=work)
        self.assertIn(f"--property=WorkingDirectory={work}", self.called.call_args.args[0])

    def test_shared_work_directory_is_rejected_without_modification(self):
        work = self.case / "shared"
        work.mkdir(mode=0o755)
        with self.assertRaises(ValueError):
            self.launch(work_directory=work)
        self.assertEqual(work.stat().st_mode & 0o777, 0o755)
        self.assertFalse(self.run.exists())
        self.called.assert_not_called()

    def test_cli_start_duplicate_status_and_post_do_not_leak_argv(self):
        command = [
            "start", "--run-directory", str(self.run), "--business-window-sec", "4",
            "--shutdown-margin-sec", "2", "--stop-grace-sec", "1", "--",
            "/usr/bin/python3", "-c", "private-command-must-not-be-printed",
        ]
        output, errors = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            self.assertEqual(host.main(command), 0)
            self.assertEqual(host.main(command), 2)
        self.assertNotIn("private-command", output.getvalue() + errors.getvalue())
        self.assertEqual(json.loads(output.getvalue())["result"], "unknown")

    def test_post_and_status_in_fresh_standard_library_processes(self):
        self.launch()
        # Only these explicit nonsecret variables; no environment is inspected/copied.
        environment = {
            "SERVICE_RESULT": "exit-code", "EXIT_CODE": "exited", "EXIT_STATUS": "7",
            "TMPDIR": str(host.QUOTE_BAK), "TMP": str(host.QUOTE_BAK), "TEMP": str(host.QUOTE_BAK),
            "SQLITE_TMPDIR": str(host.QUOTE_BAK), "PYTHONDONTWRITEBYTECODE": "1",
        }
        for action in ("_post", "status"):
            value = REAL_SUBPROCESS_RUN(
                ["/usr/bin/python3", str(host.SCRIPT), action, "--run-directory", str(self.run)],
                env=environment, cwd=self.case, capture_output=True, text=True,
                timeout=10, check=False,
            )
            self.assertEqual(value.returncode, 0, value.stderr)
            if action == "status":
                self.assertEqual(json.loads(value.stdout)["result"], "failed")
        self.assertEqual(self.called.call_count, 1)  # only the mocked initial submission


if __name__ == "__main__":
    unittest.main()
