"""M3 R2: execute the harness across privilege, timeout, and publication boundaries."""

import importlib.util
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import run_preset

from test_gate_runner import gate_setup  # noqa: F401
from test_m3_collection_helpers import utils  # noqa: F401

REAL_PREFLIGHT = run_preset.run_demo_preflight


def _conftest(utils, monkeypatch):
    monkeypatch.setitem(sys.modules, "test_cases.utils", utils)
    path = Path(__file__).resolve().parents[1] / "test_cases/conftest.py"
    spec = importlib.util.spec_from_file_location("m3_r2_conftest", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def shell_worker(tmp_path):
    """Simulate Fabric prefixing sudo, while the host shell owns && and ||."""
    bindir = tmp_path / "bin"
    bindir.mkdir()
    sudo = bindir / "sudo"
    sudo.write_text('#!/bin/sh\nexport R2_PRIVILEGED=1\nexec "$@"\n')
    sudo.chmod(0o755)
    for name in ("tail", "cat", "mkdir", "install", "rmdir"):
        tool = bindir / name
        tool.write_text(f'#!/bin/sh\n[ "$R2_PRIVILEGED" = 1 ] || exit 13\nexec /usr/bin/{name} "$@"\n')
        tool.chmod(0o755)
    env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}")
    env.pop("R2_PRIVILEGED", None)

    class Worker:
        def sudo(self, command, **kwargs):
            result = subprocess.run("sudo " + command, shell=True, env=env, capture_output=True, text=True)
            if result.returncode and not kwargs.get("warn"):
                raise RuntimeError(f"sudo shell exit {result.returncode}: {result.stderr}")
            return SimpleNamespace(ok=result.returncode == 0, stdout=result.stdout, stderr=result.stderr)
    return Worker()


def test_root_only_filewriter_export_reads_actual_content(utils, monkeypatch, shell_worker, tmp_path):
    config = _conftest(utils, monkeypatch)
    source = tmp_path / "protected-output.log"
    source.write_text('{"_job_id":42}\n')
    source.chmod(0o600)
    target = tmp_path / "export.log"
    config._export_remote_command(shell_worker, f"test -f {shlex.quote(str(source))} && tail -n 5000 {shlex.quote(str(source))}", target)
    assert target.read_text() == '{"_job_id":42}\n'


def test_export_preserves_inaccessible_file_error(utils, monkeypatch, tmp_path):
    config = _conftest(utils, monkeypatch)
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", stderr="Permission denied", ok=False)
    target = tmp_path / "output.log"
    config._export_remote_command(Worker(), "tail /denied", target)
    assert "Permission denied" in target.read_text()


def test_filewriter_export_uses_current_output_not_permission_error(utils, monkeypatch, shell_worker, tmp_path):
    config = _conftest(utils, monkeypatch)
    source = tmp_path / "output.log"
    source.write_text('{"_job_id":91,"process_data":[]}\n')
    source.chmod(0o600)
    monkeypatch.setattr(config, "JOBLENS_OUTPUT_LOG", str(source))
    monkeypatch.setattr(config, "JOBLENS_OUTPUT_EXPORT_DIR", tmp_path / "exports")
    config._export_joblens_logs(shell_worker, "case")
    assert (tmp_path / "exports/case/output.log").read_text() == source.read_text()


def test_worker_sudo_shell_keeps_all_compound_operations_privileged(utils, shell_worker, tmp_path):
    folder = tmp_path / "root-owned"
    script = f"mkdir {shlex.quote(str(folder))} && install -d {shlex.quote(str(folder / 'child'))}"
    utils.sudo_shell(shell_worker, script, hide=True)
    assert (folder / "child").is_dir()
    data = folder / "child/input"
    data.write_text("actual identity")
    result = utils.sudo_shell(shell_worker, f"test -s {shlex.quote(str(data))} && cat {shlex.quote(str(data))}", hide=True)
    assert result.stdout == "actual identity"
    utils.sudo_shell(shell_worker, f"rm -f {shlex.quote(str(data))} && rmdir {shlex.quote(str(folder / 'child'))}", hide=True)
    assert not (folder / "child").exists()


def test_natural_completion_has_one_shared_release_to_drain_deadline(utils, monkeypatch):
    """A slow scheduler consumes the same total budget as writer quiescence."""
    path = Path(__file__).resolve().parents[1] / "test_cases/test_auto_collection_flow.py"
    monkeypatch.setitem(sys.modules, "utils", utils)
    spec = importlib.util.spec_from_file_location("r2_auto", path)
    auto = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(auto)
    events = []
    monkeypatch.setattr(auto, "sample_offset", lambda worker: 0)
    monkeypatch.setattr(auto, "wait_gate_job", lambda api, work: {"JobID": "7"})
    monkeypatch.setattr(auto, "wait_gate_attached", lambda api, job: True)
    monkeypatch.setattr(auto, "wait_gate_samples", lambda *args: True)
    monkeypatch.setattr(auto, "release_gate_workload", lambda *args: events.append("release"))
    def slow_terminal(*args):
        events.append("terminal")
        time.sleep(0.12)
        return True
    def slow_quiet(*args):
        events.append("quiet")
        time.sleep(0.12)
    monkeypatch.setattr(auto, "verify_natural_completion", slow_terminal)
    monkeypatch.setattr(auto, "wait_natural_quiet", slow_quiet)
    actual_deadline = utils.phase_deadline
    monkeypatch.setattr(utils, "phase_deadline", lambda phase, seconds: actual_deadline(phase, 0.18))
    if hasattr(auto, "phase_deadline"):
        monkeypatch.setattr(auto, "phase_deadline", lambda phase, seconds: actual_deadline(phase, 0.18))
    start = time.monotonic()
    with pytest.raises(utils.PhaseTimeout):
        auto.test_auto_profile_produces_samples("condor", lambda scheduler: SimpleNamespace(worker={}),
                                               object(), object(), object())
    assert events == ["release", "terminal", "quiet"]
    assert time.monotonic() - start < 0.3


def test_failed_preflight_cleanup_forbids_next_reused_preset(gate_setup, monkeypatch, tmp_path):
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    def failed_cleanup():
        raise run_preset.PreflightCleanupUncertain("condor 42")
    monkeypatch.setattr(run_preset, "run_demo_preflight", failed_cleanup, raising=False)
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    monkeypatch.setenv("KEEP_VMS", "1")
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 1
    assert not between


def test_ordinary_test_failure_still_runs_next_reused_preset(gate_setup, monkeypatch, tmp_path):
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    outcomes = iter([False, True])
    calls = []
    def preflight():
        calls.append(True)
        return next(outcomes)
    monkeypatch.setattr(run_preset, "run_demo_preflight", preflight)
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: None)
    monkeypatch.setenv("KEEP_VMS", "1")
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert len(calls) == 2


@pytest.mark.parametrize("deploy_code,secret_available", [(0, True), (13, True), (13, False)])
def test_deploy_output_is_buffered_until_guest_secret_is_known(
        gate_setup, monkeypatch, capsys, deploy_code, secret_available):
    _, reports, _ = gate_setup
    token = "a94b6c17" * 6
    monkeypatch.delenv("JOBLENS_TRIGGER_TOKEN", raising=False)
    def ssh(node, command, check=True):
        if "deploy.sh" in command:
            if deploy_code:
                print("guest journal " + token)
                raise subprocess.CalledProcessError(deploy_code, command, output=token, stderr=token)
            return SimpleNamespace(returncode=0, stdout="successful guest journal " + token, stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")
    def secret():
        if not secret_available:
            raise ValueError("unavailable " + token)
        return dict(os.environ, JOBLENS_TRIGGER_TOKEN=token)
    monkeypatch.setattr(run_preset, "vagrant_ssh", ssh)
    monkeypatch.setattr(run_preset, "pytest_child_environment", secret)
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", lambda *args: print("diagnostic " + token))
    try:
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    except SystemExit:
        pass
    captured = capsys.readouterr()
    assert token not in captured.out + captured.err
    for path in reports.rglob("*"):
        if path.is_file():
            assert token not in path.read_text()
    if deploy_code and secret_available:
        assert "[REDACTED]" in captured.out
        assert "[REDACTED]" in (reports / "fixture/diagnostics.log").read_text()
    if not deploy_code:
        assert "successful guest journal [REDACTED]" in captured.out


def test_identity_failure_never_publishes_unredacted_nevra_or_diagnostics(gate_setup, monkeypatch, capsys):
    _, reports, _ = gate_setup
    token = "c41b26d8" * 6
    monkeypatch.setattr(run_preset, "pytest_child_environment", lambda: dict(os.environ, JOBLENS_TRIGGER_TOKEN=token))
    def fail_identity(rpm):
        raise ValueError("guest token " + token)
    monkeypatch.setattr(run_preset, "guest_installed_identity", fail_identity)
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", lambda *args: print("journal " + token))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert token not in capsys.readouterr().out
    assert token not in (reports / "fixture/diagnostics.log").read_text()
    assert "[REDACTED]" in (reports / "fixture/diagnostics.log").read_text()


def test_failure_before_deploy_does_not_publish_guest_journal_without_known_token(gate_setup, monkeypatch, capsys):
    _, reports, _ = gate_setup
    token = "9876543210abcdef" * 3
    def ssh(node, command, check=True):
        raise subprocess.CalledProcessError(3, command)
    monkeypatch.setattr(run_preset, "vagrant_ssh", ssh)
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", lambda *args: print("raw journal " + token))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert token not in capsys.readouterr().out
    text = (reports / "fixture/diagnostics.log").read_text()
    assert token not in text
    assert "withheld" in text.lower()


def test_cleanup_failure_preflight_prevents_real_reused_match(gate_setup, monkeypatch, tmp_path):
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    monkeypatch.setenv("HTCONDOR_ENABLED", "true")
    monkeypatch.setenv("KEEP_VMS", "1")
    # gate_setup replaces this function; retain the original captured at module load.
    monkeypatch.setattr(run_preset, "run_demo_preflight", REAL_PREFLIGHT)
    monkeypatch.setattr(run_preset, "_vagrant_capture", lambda *args, **kwargs: ("", ""))
    monkeypatch.setattr(run_preset, "wait_condor_job_scheduled", lambda *args, **kwargs: False)
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", lambda *args: None)
    old = run_preset.subprocess.run
    def run(args, **kwargs):
        command = args[-1]
        if isinstance(command, str) and command.startswith("condor_submit"):
            return subprocess.CompletedProcess(args, 0, stdout="1 job(s) submitted to cluster 42.\n", stderr="")
        if isinstance(command, str) and "condor_rm 42" in command:
            raise subprocess.TimeoutExpired(args, 10)
        return old(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", run)
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert not between
    assert not any("beta" in str(args) for args, _, _ in commands)


def test_pytest_owned_job_cleanup_uncertainty_refuses_reuse(gate_setup, monkeypatch, tmp_path):
    preset, reports, _ = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    monkeypatch.setenv("KEEP_VMS", "1")
    monkeypatch.setattr(run_preset, "_owned_jobs_cleanup_confirmed", lambda marker: False, raising=False)
    calls = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: calls.append(reason))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert not calls


def test_session_owned_cleanup_marker_is_written_only_after_success(utils, monkeypatch, tmp_path):
    config = _conftest(utils, monkeypatch)
    marker = tmp_path / "owned-clean"
    monkeypatch.setenv("JOBLENS_TEST_CLEANUP_STATUS", str(marker))
    utils.OWNED_CONDOR_JOBS.add("42.0")
    monkeypatch.setattr(config, "RemoteClient", lambda host: SimpleNamespace(close=lambda: None))
    def failure(controller):
        raise RuntimeError("target still present")
    monkeypatch.setattr(config, "_cleanup_condor", failure)
    session = SimpleNamespace(exitstatus=0)
    config.pytest_sessionfinish(session, 0)
    assert not marker.exists()
    assert session.exitstatus != 0
    utils.OWNED_CONDOR_JOBS.clear()
