"""R4 regressions using real Invoke runners and real subprocess decoding."""

import shlex
import subprocess
import sys
import time

import pytest
from invoke import Context
from fabric import Connection

import run_preset
from test_m3_collection_helpers import utils  # noqa: F401
from test_gate_runner import gate_setup  # noqa: F401

REAL_PREFLIGHT = run_preset.run_demo_preflight


@pytest.mark.parametrize("method", ["run", "sudo"])
def test_remote_client_deadline_bounds_real_invoke_io_join(utils, method):
    """Actual Invoke runner, slow command with a stale 10s request timeout."""
    client = object.__new__(utils.RemoteClient)
    context = Context()
    class LocalConnection:
        def run(self, command, **kwargs):
            print(f"invoke timeout={kwargs.get('timeout'):.6f}")
            return context.run(command, **kwargs)
        def sudo(self, command, **kwargs):
            print(f"invoke timeout={kwargs.get('timeout'):.6f}")
            return context.run(command, **kwargs)
    client._conn = LocalConnection()
    command = f"exec {shlex.quote(sys.executable)} -c {shlex.quote('import time; time.sleep(.65)')}"
    start = time.monotonic()
    with pytest.raises(utils.PhaseTimeout):
        with utils.phase_deadline("actual invoke", 0.1):
            getattr(client, method)(command, hide=True, in_stream=False, timeout=10)
    elapsed = time.monotonic() - start
    print(f"invoke {method} elapsed={elapsed:.3f}s")
    assert elapsed < 0.35


def test_earlier_outer_alarm_closes_active_fabric_channel(utils, monkeypatch):
    """The prior signal may expire earlier than the newly entered phase."""
    import signal
    import threading
    client = object.__new__(utils.RemoteClient)
    connection = Connection("worker.invalid")
    closed = threading.Event()
    class Channel:
        def exec_command(self, command):
            pass
        def recv(self, count):
            closed.wait(0.65)
            return b""
        recv_stderr = recv
        def exit_status_ready(self):
            return closed.is_set()
        def recv_exit_status(self):
            return 0
        def close(self):
            closed.set()
    monkeypatch.setattr(connection, "open", lambda: None)
    monkeypatch.setattr(connection, "create_session", lambda: Channel())
    client._conn = connection
    previous = signal.getsignal(signal.SIGALRM)
    def external_alarm(signum, frame):
        raise RuntimeError("earlier external phase")
    signal.signal(signal.SIGALRM, external_alarm)
    signal.setitimer(signal.ITIMER_REAL, 0.1)
    start = time.monotonic()
    try:
        with pytest.raises((RuntimeError, utils.PhaseTimeout)):
            with utils.phase_deadline("inner", 1):
                client.run("sleep 1", hide=True, in_stream=False, timeout=10)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
    assert closed.is_set()
    assert time.monotonic() - start < 0.4


@pytest.mark.parametrize("method", ["run", "sudo"])
def test_actual_fabric_runner_closes_only_its_channel_before_phase_deadline(utils, monkeypatch, method):
    """Exercise Fabric.Remote and Invoke I/O with a controllable SSH-channel double."""
    import threading
    client = object.__new__(utils.RemoteClient)
    connection = Connection("worker.invalid")
    channel_closed = threading.Event()
    class Channel:
        def exec_command(self, command):
            self.command = command
        def recv(self, count):
            channel_closed.wait(0.65)
            return b""
        recv_stderr = recv
        def exit_status_ready(self):
            return channel_closed.is_set()
        def recv_exit_status(self):
            return 0
        def close(self):
            channel_closed.set()
    channel = Channel()
    # @opens is bypassed only at the transport boundary; actual Fabric.Remote,
    # sudo command construction and Invoke I/O/timer threads remain in use.
    monkeypatch.setattr(connection, "open", lambda: None)
    monkeypatch.setattr(connection, "create_session", lambda: channel)
    client._conn = connection
    start = time.monotonic()
    with pytest.raises(Exception):
        with utils.phase_deadline("fabric", 0.2):
            getattr(client, method)("sleep 1", hide=True, in_stream=False, timeout=10)
    elapsed = time.monotonic() - start
    print(f"fabric {method} elapsed={elapsed:.3f}s; channel_closed={channel_closed.is_set()}")
    assert elapsed < 0.4
    assert channel_closed.is_set()
    assert not connection.client.get_transport()
    if method == "sudo":
        assert channel.command.startswith("sudo ")


def test_preflight_cleanup_decode_error_is_uncertain(monkeypatch):
    def body(owned):
        owned.append(("condor", "42"))
        raise OSError("preflight body failed")
    monkeypatch.setattr(run_preset, "_run_demo_preflight", body)
    real = subprocess.run
    def output_invalid(*args, **kwargs):
        return real([sys.executable, "-c", "import sys; sys.stderr.buffer.write(b'\\xff')"],
                    capture_output=True, text=True, encoding="utf-8")
    monkeypatch.setattr(run_preset.subprocess, "run", output_invalid)
    with pytest.raises(run_preset.PreflightCleanupUncertain) as error:
        run_preset.run_demo_preflight()
    assert isinstance(error.value.__cause__, OSError)


def test_remote_timeout_clamps_to_tightest_nested_phase_and_keeps_explicit_shorter(utils):
    client = object.__new__(utils.RemoteClient)
    seen = []
    class ConnectionDouble:
        def run(self, command, **kwargs):
            seen.append(kwargs.get("timeout"))
            return "ok"
        sudo = run
    client._conn = ConnectionDouble()
    assert client.run("outside", timeout=9) == "ok"
    with utils.phase_deadline("outer", 1.0):
        with utils.phase_deadline("inner", 0.4):
            assert client.run("clamped", timeout=10) == "ok"
            assert client.sudo("short", timeout=0.01) == "ok"
        assert client.run("outer", timeout=10) == "ok"
    assert seen[0] == 9
    assert 0 < seen[1] < 0.4
    assert seen[2] == 0.01
    assert 0.4 < seen[3] < 1.0


def test_short_caller_timeout_remains_retryable_in_wait_phase(utils):
    from invoke.exceptions import CommandTimedOut
    client = object.__new__(utils.RemoteClient)
    ctx = Context()
    class LocalConnection:
        def run(self, command, **kwargs):
            return ctx.run(command, **kwargs)
    client._conn = LocalConnection()
    attempts = []
    command = f"exec {shlex.quote(sys.executable)} -c {shlex.quote('import time; time.sleep(.3)')}"
    def check():
        attempts.append(True)
        try:
            client.run(command, timeout=0.02, hide=True, in_stream=False)
        except CommandTimedOut:
            if len(attempts) == 2:
                return True
            raise utils.PhaseNotReady("command timed out; retry requested")
    # Avoid a full-second backoff while preserving the actual command timeout.
    original_sleep = utils.time.sleep
    def short_sleep(value):
        original_sleep(min(value, 0.01))
    try:
        utils.time.sleep = short_sleep
        assert utils.wait_phase("retry", check, 1.0)
    finally:
        utils.time.sleep = original_sleep
    assert len(attempts) == 2


def test_decode_failure_after_registration_never_starts_next_preset(monkeypatch, gate_setup, tmp_path, capsys):
    preset, reports, _ = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    monkeypatch.setattr(run_preset, "run_demo_preflight", REAL_PREFLIGHT)
    def body(owned):
        owned.append(("condor", "42"))
        raise OSError("Slurm submit failed")
    monkeypatch.setattr(run_preset, "_run_demo_preflight", body)
    prior = run_preset.subprocess.run
    def run(args, **kwargs):
        if isinstance(args, list) and args[:3] == ["vagrant", "ssh", "controller"] and "condor_rm 42" in args[-1]:
            raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid")
        return prior(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", run)
    monkeypatch.setenv("KEEP_VMS", "1")
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert not between
    output = capsys.readouterr().out
    assert "preflight cleanup failed for condor 42" in output
