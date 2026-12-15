"""R1 regressions for preflight cleanup and per-run secret publication."""

import os
import subprocess
from pathlib import Path

import pytest
import run_preset
from test_gate_runner import gate_setup  # noqa: F401


def test_preflight_removes_only_submitted_ids_after_failure(monkeypatch):
    commands = []
    monkeypatch.setenv("HTCONDOR_ENABLED", "true")
    monkeypatch.setenv("SLURM_ENABLED", "true")
    monkeypatch.setattr(run_preset, "_vagrant_capture", lambda *args, **kwargs: ("", ""))
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", lambda *args: None)
    monkeypatch.setattr(run_preset, "wait_condor_job_scheduled", lambda *args, **kwargs: False)
    monkeypatch.setattr(run_preset, "wait_slurm_job_scheduled", lambda *args, **kwargs: False)
    def fake(args, **kwargs):
        commands.append(args)
        command = args[-1]
        if command.startswith("condor_submit"):
            return subprocess.CompletedProcess(args, 0, stdout="1 job(s) submitted to cluster 42.\n", stderr="")
        if command.startswith("sbatch "):
            return subprocess.CompletedProcess(args, 0, stdout="Submitted batch job 84\n", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", fake)
    assert run_preset.run_demo_preflight() is False
    all_commands = [args[-1] for args in commands]
    assert any("condor_rm 42" in cmd for cmd in all_commands)
    assert any("scancel 84" in cmd for cmd in all_commands)
    assert not any("condor_rm -all" in cmd or "scancel -u" in cmd for cmd in all_commands)


def test_preflight_cleanup_failure_prevents_success(monkeypatch):
    monkeypatch.setenv("HTCONDOR_ENABLED", "true")
    monkeypatch.setenv("SLURM_ENABLED", "false")
    monkeypatch.setattr(run_preset, "_vagrant_capture", lambda *args, **kwargs: ("", ""))
    monkeypatch.setattr(run_preset, "wait_condor_job_scheduled", lambda *args, **kwargs: True)
    clock = iter([0, 21])
    monkeypatch.setattr(run_preset.time, "monotonic", lambda: next(clock))
    def fake(args, **kwargs):
        command = args[-1]
        if command.startswith("condor_submit"):
            return subprocess.CompletedProcess(args, 0, stdout="1 job(s) submitted to cluster 42.\n", stderr="")
        return subprocess.CompletedProcess(args, 1 if "condor_rm" in command else 0, stdout="42\n", stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", fake)
    with pytest.raises(run_preset.PreflightCleanupUncertain):
        run_preset.run_demo_preflight()


def test_preflight_cleanup_waits_for_submitted_job_to_leave_queue(monkeypatch):
    monkeypatch.setenv("HTCONDOR_ENABLED", "true")
    monkeypatch.setenv("SLURM_ENABLED", "false")
    monkeypatch.setattr(run_preset, "_vagrant_capture", lambda *args, **kwargs: ("", ""))
    monkeypatch.setattr(run_preset, "wait_condor_job_scheduled", lambda *args, **kwargs: True)
    probes = []
    def fake(args, **kwargs):
        command = args[-1]
        if command.startswith("condor_submit"):
            return subprocess.CompletedProcess(args, 0, stdout="1 job(s) submitted to cluster 42.\n", stderr="")
        if "condor_rm 42" in command:
            probes.append(command)
            return subprocess.CompletedProcess(args, 0, stdout="42\n" if len(probes) == 1 else "", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", fake)
    monkeypatch.setattr(run_preset.time, "sleep", lambda _: None)
    assert run_preset.run_demo_preflight() is True
    assert len(probes) == 2


def test_preflight_interrupt_still_cleans_known_job(monkeypatch):
    seen = []
    monkeypatch.setenv("HTCONDOR_ENABLED", "true")
    monkeypatch.setenv("SLURM_ENABLED", "false")
    monkeypatch.setattr(run_preset, "_vagrant_capture", lambda *args, **kwargs: ("", ""))
    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt()
    monkeypatch.setattr(run_preset, "wait_condor_job_scheduled", interrupted)
    def fake(args, **kwargs):
        seen.append(args[-1])
        if args[-1].startswith("condor_submit"):
            return subprocess.CompletedProcess(args, 0, stdout="1 job(s) submitted to cluster 42.\n", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", fake)
    with pytest.raises(KeyboardInterrupt):
        run_preset.run_demo_preflight()
    assert any("condor_rm 42" in command for command in seen)


def test_strict_report_records_guest_installed_nevra_and_kernel(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    monkeypatch.setattr(run_preset, "guest_installed_identity", lambda rpm: (
        "joblens-0:1.2.3-4.el9.x86_64", "5.14.0-427.el9.x86_64"), raising=False)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    import json
    verdict = json.loads((reports / "fixture/verdict.json").read_text())
    assert verdict["installed_nevra"] == "joblens-0:1.2.3-4.el9.x86_64"
    assert verdict["worker_kernel"] == "5.14.0-427.el9.x86_64"


@pytest.mark.parametrize("reply,ok", [
    ("joblens-0:1-1.x86_64\njoblens-0:1-1.x86_64\n5.14.0-427.el9.x86_64\n", True),
    ("joblens-0:1-1.x86_64\njoblens-0:2-1.x86_64\n5.14.0-427.el9.x86_64\n", False),
    ("joblens-0:1-1.x86_64\njoblens-0:1-1.x86_64\n\n", False),
])
def test_guest_identity_rejects_mismatch_and_missing_kernel(monkeypatch, reply, ok):
    def ssh(args, **kwargs):
        assert args[:3] == ["vagrant", "ssh", "worker"]
        return subprocess.CompletedProcess(args, 0, stdout=reply, stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    if ok:
        assert run_preset.guest_installed_identity("joblens-1.rpm") == (
            "joblens-0:1-1.x86_64", "5.14.0-427.el9.x86_64")
    else:
        with pytest.raises(ValueError):
            run_preset.guest_installed_identity("joblens-1.rpm")


@pytest.mark.parametrize("gate", [False, True])
def test_guest_token_redacts_failure_diagnostics_and_copied_logs(gate_setup, monkeypatch, gate):
    preset, reports, _ = gate_setup
    token = "abcdef0123456789" * 3
    monkeypatch.delenv("JOBLENS_TRIGGER_TOKEN", raising=False)
    monkeypatch.setattr(run_preset, "pytest_child_environment", lambda: dict(os.environ, JOBLENS_TRIGGER_TOKEN=token))
    def diagnose(*args):
        print("journal contained " + token)
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", diagnose)
    previous = run_preset._run_bounded_group
    def failing(args, **kwargs):
        if "pytest" in args:
            source = preset.parent / ".runtime/joblens-output-logs" / ("case-" + token)
            source.mkdir(parents=True)
            (source / "output.log").write_text("guest token " + token)
            return 1
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", failing)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=gate, report_dir=reports)
    files = [path for path in reports.rglob("*") if path.is_file()]
    assert files
    assert all(token not in str(path) and token not in path.read_text() for path in files)
    assert "[REDACTED]" in (reports / "fixture/diagnostics.log").read_text()
    assert any("guest token [REDACTED]" in path.read_text() for path in files)


def test_guest_token_also_redacts_preflight_failure_diagnostics(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    token = "a1b2c3d4e5f6" * 4
    monkeypatch.delenv("JOBLENS_TRIGGER_TOKEN", raising=False)
    monkeypatch.setattr(run_preset, "pytest_child_environment", lambda: dict(os.environ, JOBLENS_TRIGGER_TOKEN=token))
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: False)
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", lambda *args: print("guest journal=" + token))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    diagnostics = (reports / "fixture/diagnostics.log").read_text()
    assert token not in diagnostics
    assert "[REDACTED]" in diagnostics
