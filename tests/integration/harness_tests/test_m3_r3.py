"""R3 regressions for deadline and cleanup uncertainty propagation."""

import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import run_preset
import subprocess
import sys

from test_m3_collection_helpers import utils  # noqa: F401
from test_gate_runner import gate_setup  # noqa: F401


@pytest.fixture
def slow_http():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            time.sleep(0.3)
            try:
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()
    thread.join(timeout=2)


def test_deadline_survives_requests_read_timeout_conversion(utils, slow_http):
    """Actual requests/urllib3 must not turn the outer phase into a successful return."""
    start = time.monotonic()
    with pytest.raises(utils.PhaseTimeout, match="outer HTTP"):
        with utils.phase_deadline("outer HTTP", 0.1):
            try:
                utils.requests.get(slow_http, timeout=1)
            except utils.requests.RequestException:
                pass
            time.sleep(0.2)
    assert time.monotonic() - start < 0.25


def test_deadline_checks_exit_if_caller_swallows_alarm(utils):
    start = time.monotonic()
    with pytest.raises(utils.PhaseTimeout, match="swallowed"):
        with utils.phase_deadline("swallowed", 0.05):
            try:
                time.sleep(0.2)
            except BaseException:
                pass
    assert time.monotonic() - start < 0.2


def test_nested_deadline_preserves_outer_and_inner_phase(utils):
    with pytest.raises(utils.PhaseTimeout, match="outer.*last observation.*not ready"):
        with utils.phase_deadline("outer", 0.1):
            utils.wait_phase("inner", lambda: None, 0.3)


def test_inner_deadline_does_not_consume_outer_timeout_when_caught(utils):
    started = time.monotonic()
    with pytest.raises(utils.PhaseTimeout, match="outer"):
        with utils.phase_deadline("outer", 0.18):
            with pytest.raises(utils.PhaseTimeout, match="inner"):
                with utils.phase_deadline("inner", 0.05):
                    time.sleep(0.1)
            time.sleep(0.2)
    assert time.monotonic() - started < 0.3


def test_caller_cannot_hide_passed_shorter_nested_deadline(utils):
    with pytest.raises(utils.PhaseTimeout, match="inner"):
        with utils.phase_deadline("outer", 0.3):
            with utils.phase_deadline("inner", 0.05):
                try:
                    time.sleep(0.2)
                except BaseException:
                    pass


def test_caller_cannot_hide_passed_outer_deadline_inside_inner(utils):
    with pytest.raises(utils.PhaseTimeout, match="outer"):
        with utils.phase_deadline("outer", 0.05):
            with utils.phase_deadline("inner", 0.3):
                try:
                    time.sleep(0.2)
                except BaseException:
                    pass


def test_preflight_body_exception_and_failed_job_cleanup_preserve_cause(monkeypatch):
    def body(owned):
        owned.append(("condor", "42"))
        raise OSError("Slurm submit failed")
    monkeypatch.setattr(run_preset, "_run_demo_preflight", body)
    def failed_cleanup(*args, **kwargs):
        raise subprocess.TimeoutExpired("cleanup", 10)
    monkeypatch.setattr(run_preset.subprocess, "run", failed_cleanup)
    with pytest.raises(run_preset.PreflightCleanupUncertain) as error:
        run_preset.run_demo_preflight()
    assert isinstance(error.value.__cause__, OSError)
    assert "Slurm submit failed" in str(error.value.__cause__)


def test_preflight_exception_with_failed_cleanup_does_not_reuse_vm(gate_setup, monkeypatch, tmp_path):
    preset, reports, _ = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    # Execute the real preflight wrapper: body fails after registering a job.
    monkeypatch.setattr(run_preset, "run_demo_preflight", REAL_PREFLIGHT)
    def body(owned):
        owned.append(("condor", "42"))
        raise OSError("Slurm submit failed")
    monkeypatch.setattr(run_preset, "_run_demo_preflight", body)
    previous = run_preset.subprocess.run
    def run(args, **kwargs):
        if isinstance(args, list) and args[:3] == ["vagrant", "ssh", "controller"] and "condor_rm 42" in args[-1]:
            raise subprocess.TimeoutExpired(args, 10)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", run)
    monkeypatch.setenv("KEEP_VMS", "1")
    cleaned = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: cleaned.append(reason))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert not cleaned


@pytest.mark.parametrize("cancellation", [KeyboardInterrupt(), run_preset.PresetCancelled(143)])
def test_preflight_cancellation_is_not_replaced_by_failed_cleanup(monkeypatch, cancellation):
    def body(owned):
        owned.append(("condor", "42"))
        raise cancellation
    monkeypatch.setattr(run_preset, "_run_demo_preflight", body)
    monkeypatch.setattr(run_preset.subprocess, "run", lambda *args, **kwargs:
                        (_ for _ in ()).throw(subprocess.TimeoutExpired("cleanup", 10)))
    with pytest.raises(type(cancellation)) as error:
        run_preset.run_demo_preflight()
    assert error.value is cancellation


REAL_PREFLIGHT = run_preset.run_demo_preflight


@pytest.mark.parametrize("gate", [False, True])
def test_cleanup_uncertain_survives_simultaneous_report_write_failure(
        gate_setup, monkeypatch, tmp_path, gate):
    """Pytest timeout plus absent cleanup marker and failed publication is not reusable."""
    preset, reports, _ = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    previous = run_preset._run_bounded_group
    seen = []
    def timeout(args, **kwargs):
        if "pytest" in args:
            seen.append("registered-job-42")  # Represents a killed pytest before teardown.
            raise subprocess.TimeoutExpired(args, 1)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", timeout)
    def fail_publication(*args):
        raise OSError("report write failed")
    monkeypatch.setattr(run_preset, "_publish_gate_output", fail_publication)
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    argv = ["run_preset.py", "--match", "*", "--report-dir", str(reports)]
    if gate:
        argv.append("--gate")
    else:
        monkeypatch.setenv("KEEP_VMS", "1")
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(SystemExit):
        run_preset.main()
    assert seen == ["registered-job-42"]
    assert not between
    if gate:
        import json
        verdict = json.loads((reports / "alpha/verdict.json").read_text())
        assert verdict["cleanup_failed"] is True
        assert "cleanup unconfirmed" in verdict["reason"]


def test_publication_failure_with_confirmed_cleanup_remains_ordinary(gate_setup, monkeypatch, tmp_path):
    preset, reports, _ = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    previous = run_preset._run_bounded_group
    def fail_test(args, **kwargs):
        if "pytest" in args:
            from pathlib import Path
            Path(kwargs["env"]["JOBLENS_TEST_CLEANUP_STATUS"]).write_text("clean\n")
            return 1
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_test)
    monkeypatch.setattr(run_preset, "_publish_gate_output", lambda *args: (_ for _ in ()).throw(OSError("write")))
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    monkeypatch.setenv("KEEP_VMS", "1")
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert len(between) == 1
