"""Exercise run_preset itself while replacing all external VM operations."""

import subprocess
import sys
from pathlib import Path

import pytest

import run_preset


@pytest.fixture
def offline_runner(monkeypatch, tmp_path):
    runtime = tmp_path / ".runtime"
    runtime.mkdir()
    for name in ("core.yaml", "trigger.yaml", "joblens.rpm"):
        (tmp_path / name).write_text("fixture")
    env = {
        "NODES_JSON_COMMON": "[]", "NODES_JSON_SLURM": "[]",
        "CONTROLLER_IP": "127.0.0.1", "WORKER_IP": "127.0.0.1",
        "CONDOR_REPO_URL": "", "HTCONDOR_ENABLED": "false", "SLURM_ENABLED": "false",
        "JOBLENS_NODES": "controller,worker", "UNIFIED_RPM_PATTERN": "joblens.rpm",
        "CORE_CONFIG_PATH": str(tmp_path / "core.yaml"),
        "TRIGGER_CONFIG_PATH": str(tmp_path / "trigger.yaml"),
        "PYTEST_FILES": "test_cases/test_fixture.py", "PYTEST_ARGS": "",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("DRY_RUN", raising=False)
    monkeypatch.delenv("KEEP_VMS", raising=False)
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", tmp_path)
    monkeypatch.setattr(run_preset, "RUNTIME_DIR", runtime)
    monkeypatch.setattr(run_preset, "find_presets", lambda **kwargs: [tmp_path / "preset.yaml"])
    monkeypatch.setattr(run_preset, "validate_preset", lambda path: True)
    monkeypatch.setattr(run_preset, "prepare_environment", lambda path: {})
    monkeypatch.setattr(run_preset, "generate_vagrantfile", lambda: None)
    monkeypatch.setattr(run_preset, "pytest_child_environment", lambda: dict(__import__("os").environ))
    monkeypatch.setattr(run_preset, "vagrant_ssh", lambda *args, **kwargs: None)
    monkeypatch.setattr(run_preset, "resolve_rpm_glob", lambda pattern: tmp_path / "joblens.rpm")
    commands = []

    def fake_run(args, **kwargs):
        commands.append(args)
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setattr(run_preset.subprocess, "run", fake_run)
    class FakeVagrantProcess:
        def __init__(self, args, **kwargs):
            assert args == ["vagrant", "destroy", "-f"]
            assert kwargs.get("start_new_session") is True
            commands.append(args)
            self.pid = 123456789

        def wait(self, timeout):
            assert timeout > 0
            return 0

    monkeypatch.setattr(run_preset.subprocess, "Popen", FakeVagrantProcess)
    monkeypatch.setattr(run_preset.os, "killpg", lambda pid, sig: (_ for _ in ()).throw(ProcessLookupError()))
    return commands


@pytest.mark.parametrize("preflight,files", [(False, "test_cases/test_fixture.py"), (True, "")])
def test_no_pytest_execution_is_failure_and_still_cleans_up(
    offline_runner, monkeypatch, preflight, files, capsys
):
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: preflight)
    monkeypatch.setenv("PYTEST_FILES", files)

    with pytest.raises(SystemExit) as exit_info:
        run_preset.run_preset("fixture", skip_vagrant_up=True)

    assert exit_info.value.code != 0
    assert not any(cmd[0] in {"bash", "pytest"} for cmd in offline_runner)
    assert ["vagrant", "destroy", "-f"] in offline_runner
    assert "完成 ✓" not in capsys.readouterr().out


def test_hosted_workflow_runner_step_propagates_failure_and_treats_selector_as_data(tmp_path):
    import yaml
    root = Path(__file__).resolve().parents[3]
    workflow = yaml.safe_load((root / ".github/workflows/integration-test.yml").read_text())
    steps = workflow["jobs"]["integration-test"]["steps"]
    step = next(item for item in steps if item.get("id") == "run_preset")
    assert not step.get("continue-on-error", False)
    marker = tmp_path / "injected"
    selector = f"fixture; touch {marker}"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    log = tmp_path / "args"
    executable = fake_bin / "python3"
    executable.write_text('#!/bin/bash\nprintf "%s\\n" "$@" > "$ARG_LOG"\nexit 37\n')
    executable.chmod(0o755)
    for name in ("vagrant", "pip"):
        path = fake_bin / name
        path.write_text("#!/bin/bash\nexit 0\n")
        path.chmod(0o755)
    import os
    output = tmp_path / "github-output"
    output.touch()
    env = dict(os.environ, PATH=f"{fake_bin}:{os.environ['PATH']}",
               PRESET_SELECTOR=selector, ARG_LOG=str(log), STRICT_GATE="0",
               RUNNER_TEMP=str(tmp_path), GITHUB_OUTPUT=str(output))
    result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", step["run"]],
                            cwd=tmp_path, env=env, text=True, capture_output=True)
    assert result.returncode == 37, result.stdout + result.stderr
    assert selector in log.read_text().splitlines()
    assert not marker.exists()


def test_hosted_strict_request_rejects_missing_reports(tmp_path):
    import os
    import yaml
    root = Path(__file__).resolve().parents[3]
    workflow = yaml.safe_load((root / ".github/workflows/integration-test.yml").read_text())
    steps = workflow["jobs"]["integration-test"]["steps"]
    step = next(item for item in steps if item.get("id") == "run_preset")
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    log = tmp_path / "args"
    for name in ("vagrant", "pip", "python3"):
        path = fake_bin / name
        body = ('if [ "$2" = verify-reports ]; then exit 1; fi\n'
                'printf "%s\\n" "$@" > "$ARG_LOG"\n') if name == "python3" else ""
        path.write_text("#!/bin/bash\n" + body + "exit 0\n")
        path.chmod(0o755)
    output = tmp_path / "github-output"
    output.touch()
    env = dict(os.environ, PATH=f"{fake_bin}:{os.environ['PATH']}",
               PRESET_SELECTOR="fixture", ARG_LOG=str(log), STRICT_GATE="1",
               RUNNER_TEMP=str(tmp_path), GITHUB_OUTPUT=str(output))
    result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", step["run"]],
                            cwd=tmp_path, env=env, text=True, capture_output=True)
    assert "--gate" in log.read_text().splitlines()
    assert result.returncode != 0, result.stdout + result.stderr
    strict_upload = next(item for item in steps if item.get("id") == "upload_strict_evidence")
    assert strict_upload["with"]["if-no-files-found"] == "error"


def test_setup_failure_still_triggers_safe_host_diagnostics(tmp_path):
    import os
    import yaml
    root = Path(__file__).resolve().parents[3]
    workflow = yaml.safe_load((root / ".github/workflows/integration-test.yml").read_text())
    steps = workflow["jobs"]["integration-test"]["steps"]
    diagnostic = next(item for item in steps if item.get("id") == "host_failure_diagnostics")
    assert "failure()" in diagnostic["if"]
    assert "steps.run_preset.outcome != 'failure'" not in diagnostic["if"]
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    marker = tmp_path / "vagrant-was-run"
    fake = fake_bin / "vagrant"
    fake.write_text(f'#!/bin/sh\necho called > "{marker}"\nexit 7\n')
    fake.chmod(0o755)
    env = dict(os.environ, PATH=f"{fake_bin}:{os.environ['PATH']}")
    result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", diagnostic["run"]],
                            cwd=tmp_path, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    assert marker.exists()
    assert "7" in result.stdout
