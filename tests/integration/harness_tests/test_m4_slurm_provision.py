"""Exercise M4 Slurm configuration from preset through real script generation."""

import importlib.util
import json
import os
import shlex
import subprocess
from pathlib import Path

import pytest
import yaml


INTEGRATION = Path(__file__).resolve().parents[1]


def module():
    spec = importlib.util.spec_from_file_location("m4_provision_runner", INTEGRATION / "run_preset.py")
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


@pytest.mark.parametrize("preset,requested", [("alm9-rule-engine", True),
                                               ("alm9-kernel-attribution-slurm", True),
                                               ("alm9-default", False)])
def test_preset_controller_output_and_worker_copy(monkeypatch, tmp_path, preset, requested):
    runner = module()
    preset_path = INTEGRATION / "presets" / f"{preset}.yaml"
    assert runner.validate_preset(preset_path)
    data = yaml.safe_load(preset_path.read_text())
    exports = runner.extract_preset_env(data)["env_exports"]
    for key, value in exports.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(runner, "SCRIPT_DIR", INTEGRATION)
    monkeypatch.setattr(runner, "RUNTIME_DIR", tmp_path)
    commands, copied = [], []
    conf = {}
    def ssh(node, command, check=True):
        commands.append((node, command))
        if "/slurm/controller.sh" in command:
            args = shlex.split(command)
            script = str(INTEGRATION / "provisioning/slurm/controller.sh")
            local_args = [f"--rpm-dir={tmp_path}" if arg == "--rpm-dir=/vagrant/rpms" else arg
                          for arg in args[3:]]
            process = subprocess.run(["bash", script, *local_args, "--dry-run"], text=True,
                                     capture_output=True, check=True, timeout=20)
            conf["controller"] = process.stdout.encode()
        if "/slurm/worker.sh" in command:
            assert any(path.endswith("slurm.conf") and content == conf["controller"]
                       for _, path, content in copied), "worker started without controller config"
        return subprocess.CompletedProcess([], 0, stdout="")
    def cat(node, path):
        return conf["controller"] if path.endswith("slurm.conf") else b"munge-key"
    monkeypatch.setattr(runner, "_redacted_ssh", ssh)
    monkeypatch.setattr(runner, "vagrant_cat", cat)
    monkeypatch.setattr(runner, "vagrant_write", lambda node, path, content: copied.append((node, path, content)))
    runner._provision_slurm_pair(exports["CONTROLLER_IP"], exports["NODES_JSON_SLURM"])
    command = next(command for node, command in commands if "/slurm/controller.sh" in command)
    assert ("--oversubscribe=2" in command) is requested
    assert (b"OverSubscribe=YES:2" in conf["controller"]) is requested
    assert b"ProctrackType=proctrack/cgroup" in conf["controller"].splitlines()
    assert next(content for node, path, content in copied if path.endswith("slurm.conf")) == conf["controller"]


def test_requested_partition_missing_from_controller_config_fails_before_worker(monkeypatch, tmp_path):
    runner = module()
    monkeypatch.setenv("SLURM_OVERSUBSCRIBE", "2")
    monkeypatch.setattr(runner, "RUNTIME_DIR", tmp_path)
    calls = []
    monkeypatch.setattr(runner, "_redacted_ssh", lambda node, *args, **kwargs: calls.append(node))
    monkeypatch.setattr(runner, "vagrant_cat", lambda node, path: b"PartitionName=debug State=UP\n")
    with pytest.raises(ValueError, match="OverSubscribe"):
        runner._provision_slurm_pair("127.0.0.1", "[]")
    assert calls == ["controller"]


def test_disabled_slurm_rejects_oversubscribe(tmp_path):
    runner = module()
    data = yaml.safe_load((INTEGRATION / "presets/alm9-default.yaml").read_text())
    data["schedulers"]["slurm"].update(enabled=False, oversubscribe=2)
    preset = tmp_path / "disabled.yaml"
    preset.write_text(yaml.safe_dump(data))
    assert not runner.validate_preset(preset)


@pytest.mark.parametrize("bad", [True, False, 0, 1, 3, "2", 2.0, None, [], {}])
def test_invalid_preset_oversubscription_is_rejected(tmp_path, bad):
    runner = module()
    data = yaml.safe_load((INTEGRATION / "presets/alm9-default.yaml").read_text())
    data["schedulers"]["slurm"]["oversubscribe"] = bad
    preset = tmp_path / "bad.yaml"
    preset.write_text(yaml.safe_dump(data))
    assert not runner.validate_preset(preset)


@pytest.mark.parametrize("argument", ["--oversubscribe=", "--oversubscribe=1", "--oversubscribe=3", "--oversubscribe=2;touch x"])
def test_controller_script_rejects_invalid_oversubscription(tmp_path, argument):
    args = ["bash", str(INTEGRATION / "provisioning/slurm/controller.sh"),
            f"--rpm-dir={tmp_path}", "--hostname=controller", "--controller-ip=127.0.0.1",
            '--nodes-json=[{"host":"worker","ip":"127.0.0.2","cpus":2}]', argument, "--dry-run"]
    assert subprocess.run(args, capture_output=True, text=True, timeout=20).returncode != 0


def test_untrusted_environment_cannot_inject_controller_option(monkeypatch):
    runner = module()
    monkeypatch.setenv("SLURM_OVERSUBSCRIBE", "2;touch /tmp/no")
    monkeypatch.setattr(runner, "_redacted_ssh", lambda *args, **kwargs: pytest.fail("guest operation"))
    with pytest.raises(ValueError):
        runner._provision_slurm_pair("127.0.0.1", json.dumps([]))


def test_run_preset_body_dispatches_to_slurm_provisioning(monkeypatch, tmp_path):
    runner = module()
    preset_path = INTEGRATION / "presets/alm9-rule-engine.yaml"
    data = yaml.safe_load(preset_path.read_text())
    exports = runner.extract_preset_env(data)["env_exports"]
    monkeypatch.delenv("DRY_RUN", raising=False)
    monkeypatch.setattr(runner, "SCRIPT_DIR", INTEGRATION)
    monkeypatch.setattr(runner, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(runner, "find_presets", lambda **kwargs: [preset_path])
    monkeypatch.setattr(runner, "generate_vagrantfile", lambda: None)
    monkeypatch.setattr(runner, "_redacted_ssh", lambda *args, **kwargs: None)
    def prepare(path):
        for key, value in exports.items():
            monkeypatch.setenv(key, value)
    monkeypatch.setattr(runner, "prepare_environment", prepare)
    calls = []
    def provision(ip, nodes):
        calls.append((ip, nodes, os.environ["SLURM_OVERSUBSCRIBE"]))
        raise RuntimeError("stop after Slurm dispatch")
    monkeypatch.setattr(runner, "_provision_slurm_pair", provision)
    with pytest.raises(RuntimeError, match="stop after Slurm dispatch"):
        runner._run_preset_body("alm9-rule-engine", True, {"gate": False}, None)
    assert calls == [(exports["CONTROLLER_IP"], exports["NODES_JSON_SLURM"], "2")]
