"""R1 regressions: exercise the M5 flow with only VM/system boundaries replaced."""

import ctypes
import json
import importlib.util
import os
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

import run_preset
import upgrade_guest
import upgrade_leveldb
from test_gate_runner import gate_setup  # noqa: F401
from test_m5_leveldb import database  # noqa: F401
from test_m5_upgrade_runner import upgrade_config


def write_store(db_path, puts, deletes=()):
    """Modify only this test's stopped, temporary real LevelDB."""
    store = upgrade_leveldb.Store(db_path)
    lib, ptr = store.lib, store.p
    opts = upgrade_leveldb.bind(lib, "writeoptions_create", ptr)()
    put = upgrade_leveldb.bind(lib, "put", None, ptr, ptr, ctypes.c_char_p,
                               ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t,
                               ctypes.POINTER(ctypes.c_char_p))
    remove = upgrade_leveldb.bind(lib, "delete", None, ptr, ptr, ctypes.c_char_p,
                                  ctypes.c_size_t, ctypes.POINTER(ctypes.c_char_p))
    try:
        error = ctypes.c_char_p()
        for key in deletes:
            remove(store.db, opts, key, len(key), ctypes.byref(error))
            assert not error.value
        for key, value in puts:
            put(store.db, opts, key, len(key), value, len(value), ctypes.byref(error))
            assert not error.value
    finally:
        upgrade_leveldb.bind(lib, "writeoptions_destroy", None, ptr)(opts)
        store.close()


@pytest.fixture
def upgrade_scenario(tmp_path, monkeypatch, database):
    db = tmp_path / "job.db"
    candidate = tmp_path / "candidate.db"
    shutil.copytree(database, db)
    shutil.copytree(database, candidate)
    legacy_active = b"j:0000000000000002"
    legacy_history = b"h:0000000000000003:0000000000000001"
    write_store(candidate, [(b"j:0000000000000004", b"candidate"), (b"c:job_id", b"5")],
                [legacy_active, legacy_history])
    config = tmp_path / "config.yaml"
    config.write_text("legacy config")
    candidate_config = tmp_path / "candidate.yaml"
    candidate_config.write_text("job_registry_config:\n  auto_discovery_types: []\n")
    output = tmp_path / "output.log"
    output.write_text("")
    monkeypatch.setattr(upgrade_guest, "DB", db)
    monkeypatch.setattr(upgrade_guest, "STATE", tmp_path / "state")
    monkeypatch.setattr(upgrade_guest, "CONFIG", config)
    monkeypatch.setattr(upgrade_guest, "MANUAL_CONFIG", candidate_config)
    monkeypatch.setattr(upgrade_guest, "OUTPUT", output)
    paths = [config] + [tmp_path / name for name in ("trigger.yaml", "gunicorn.conf.py", "secrets.env")]
    for path in paths:
        if not path.exists():
            path.write_text("sensitive fixture")
        path.chmod(0o600)
    monkeypatch.setattr(upgrade_guest, "_upgrade_permission_paths", lambda: paths, raising=False)
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: None)
    # Cleanup of the historical process is already simulated as completed.
    monkeypatch.setattr(upgrade_guest, "wait_old_ready", lambda: None)
    ids = iter((2, 3))
    monkeypatch.setattr(upgrade_guest, "old_register", lambda pid: next(ids))
    monkeypatch.setattr(upgrade_guest, "wait_old_collection", lambda pid: None)
    monkeypatch.setattr(upgrade_guest, "wait", lambda *args, **kwargs: True)
    monkeypatch.setattr(upgrade_guest, "api", lambda *args, **kwargs: {"JobID": 2, "JobPIDs": [101]})
    monkeypatch.setattr(upgrade_guest, "service", lambda *args: None)
    monkeypatch.setattr(upgrade_guest, "verified_package", lambda *args: None)
    monkeypatch.setattr(upgrade_guest, "wait_current_ready", lambda: None)
    monkeypatch.setattr(upgrade_guest, "verify_nevra", lambda package: None)
    monkeypatch.setattr(upgrade_guest, "verify_running_elf", lambda package: None)
    monkeypatch.setattr(upgrade_guest, "absent_current", lambda job: True)
    monkeypatch.setattr(upgrade_guest, "current_register", lambda pid: 4)
    monkeypatch.setattr(upgrade_guest, "wait_samples", lambda *args: None)
    def transition(action, package):
        assert action == "upgrade"
        paths[-1].chmod(0o600)  # Candidate RPM's postinstall hardening.
        db.rename(Path(str(db) + ".legacy"))
        candidate.rename(db)
    monkeypatch.setattr(upgrade_guest, "install_transition", transition)
    def checkpoint(*args, **kwargs):
        raise RuntimeError("candidate snapshot and permission checks completed")
    monkeypatch.setattr(upgrade_guest, "run", checkpoint)
    monkeypatch.setattr(upgrade_guest, "verify_maintenance_checkpoint_control", checkpoint, raising=False)
    # A real process object supports poll() in the cleanup path.
    class Process:
        def __init__(self, pid):
            self.pid = pid
        def poll(self):
            return 0
    processes = iter((Process(101), Process(102), Process(103)))
    monkeypatch.setattr(upgrade_guest, "start_workload", lambda: (next(processes), 1000))
    return candidate


@pytest.mark.parametrize("prefix,legacy_id", [("j", 2), ("j", 3), ("h", 2), ("h", 3)])
def test_upgrade_rejects_actual_candidate_leveldb_with_any_legacy_id(upgrade_scenario, prefix, legacy_id):
    candidate = upgrade_scenario
    key = f"{prefix}:{legacy_id:016x}" + (":0000000000000001" if prefix == "h" else "")
    write_store(candidate, [(key.encode(), b"incorrectly migrated legacy row")])
    with pytest.raises(ValueError, match="legacy.*candidate"):
        upgrade_guest.upgrade_flow("old.rpm", "unused", "candidate.rpm", "unused")


@pytest.mark.parametrize("fault", ["mode", "missing"])
@pytest.mark.parametrize("bad_index", range(4))
def test_upgrade_checks_rpm_file_modes_before_overwriting_fixture_config(upgrade_scenario, tmp_path, monkeypatch, bad_index, fault):
    paths = [tmp_path / name for name in ("config.yaml", "trigger.yaml", "gunicorn.conf.py", "secrets.env")]
    for path in paths:
        if not path.exists():
            path.write_text("sensitive fixture")
        path.chmod(0o600)
    if fault == "mode":
        paths[bad_index].chmod(0o640)
    else:
        paths[bad_index].unlink()
    original = (tmp_path / "candidate.yaml").read_text()
    monkeypatch.setattr(upgrade_guest, "_upgrade_permission_paths", lambda: paths, raising=False)
    if fault == "mode" and bad_index == 3:
        db = tmp_path / "job.db"
        def deficient_rpm(action, package):
            assert action == "upgrade"
            db.rename(Path(str(db) + ".legacy"))
            upgrade_scenario.rename(db)
        monkeypatch.setattr(upgrade_guest, "install_transition", deficient_rpm)
    with pytest.raises((ValueError, OSError)):
        upgrade_guest.upgrade_flow("old.rpm", "unused", "candidate.rpm", "unused")
    if bad_index != 0 or fault != "missing":
        assert paths[0].read_text() == "legacy config"
    assert (tmp_path / "candidate.yaml").read_text() == original
    if fault == "mode":
        assert paths[bad_index].stat().st_mode & 0o777 == 0o640


def test_upgrade_accepts_rpm_owned_0600_before_copying_candidate_config(upgrade_scenario, tmp_path):
    with pytest.raises(RuntimeError, match="candidate snapshot and permission checks completed"):
        upgrade_guest.upgrade_flow("old.rpm", "unused", "candidate.rpm", "unused")
    assert (tmp_path / "config.yaml").read_text() == (tmp_path / "candidate.yaml").read_text()


def test_deprecated_types_rejects_healthy_heartbeat_with_zero_watchers():
    status = {"state": "healthy", "pass_count": 1, "configured_adapters": [],
              "auto_discovery_types": [], "sources": []}
    assert not upgrade_guest.maintenance_disabled(status)


def test_deprecated_types_rejects_unknown_or_partial_maintenance_states():
    for status in ({"sources": []}, {"sources": {"state": "not_configured"}, "state": "healthy"},
                   {"sources": {"state": "not_configured"}, "pass_count": 1},
                   {"sources": [], "state": "stopped", "pass_count": 1}):
        assert not upgrade_guest.maintenance_disabled(status)


def test_deprecated_types_accepts_absent_or_explicitly_stopped_maintenance():
    assert upgrade_guest.maintenance_disabled({"sources": {"state": "not_configured"}})
    assert upgrade_guest.maintenance_disabled({"state": "stopped", "pass_count": 0,
                                                "configured_adapters": [], "auto_discovery_types": [],
                                                "sources": []})


@pytest.mark.parametrize("bad_node", ["controller", "worker"])
@pytest.mark.parametrize("reply", ["", "invalid-token", "a" * 48 + "\n" + "b" * 48])
def test_upgrade_invalid_guest_token_withholds_all_raw_artifacts_and_destroys_vm(
        gate_setup, monkeypatch, bad_node, reply):
    preset, reports, commands = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = ["test_cases/test_sample.py::test_work"]
    preset.write_text(yaml.safe_dump(data))
    secret = "f1e2d3c4" * 6
    (preset.parent / "test_cases/test_sample.py").write_text(f'def test_work():\n    print("{secret}")\n')
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "guest_upgrade_identity", lambda rpm: (
        "joblens-0:1-1.x86_64", "5.14.0.el9.x86_64"))
    def diagnose(*args):
        print("diagnostics=" + secret)
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", diagnose)
    original_run = run_preset.subprocess.run
    def subprocess_boundary(args, **kwargs):
        if args[:2] == ["vagrant", "ssh"] and "JOBLENS_TRIGGER_TOKEN" in args[-1]:
            output = reply if args[2] == bad_node else "a" * 48
            return subprocess.CompletedProcess(args, 0, stdout=output, stderr="")
        return original_run(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", subprocess_boundary)
    previous_group = run_preset._run_bounded_group
    def create_raw_export(args, **kwargs):
        if "pytest" in args:
            path = preset.parent / ".runtime/joblens-output-logs/case/output.log"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(secret)
        return previous_group(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", create_raw_export)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    directory = reports / "fixture"
    assert json.loads((directory / "verdict.json").read_text())["result"] == "FAIL"
    assert ["vagrant", "destroy", "-f"] in [args for args, _, _ in commands]
    assert not (directory / "junit.xml").exists()
    assert all(secret not in path.read_text(errors="replace") for path in directory.rglob("*") if path.is_file())


def test_upgrade_redaction_rejects_valid_and_malformed_duplicate_assignments(tmp_path, monkeypatch):
    # Run the generated guest extraction command against a local, synthetic
    # secrets file; do not replace the extraction with a pre-filtered reply.
    config = tmp_path / "secrets.env"
    config.write_text("JOBLENS_TRIGGER_TOKEN=" + "a" * 48 + "\nJOBLENS_TRIGGER_TOKEN=broken\n")
    sudo = tmp_path / "sudo"
    sudo.write_text('#!/bin/sh\nexec "$@"\n')
    sudo.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    original = run_preset.subprocess.run
    def ssh(args, **kwargs):
        command = args[-1].replace("/etc/JobLens/secrets.env", str(config))
        return original(["sh", "-c", command], capture_output=True, text=True, timeout=10)
    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    with pytest.raises(ValueError, match="credential"):
        run_preset.refresh_upgrade_redaction({})


def test_actual_guest_failure_before_token_creation_withholds_and_cleans(gate_setup, monkeypatch):
    preset, reports, commands = gate_setup
    real_case = Path(__file__).resolve().parents[1] / "test_cases/test_upgrade_rollback_flow.py"
    spec = importlib.util.spec_from_file_location("m5_real_case", real_case)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    secret = "deaf9bad" * 6
    class Client:
        def __init__(self, host):
            self.host = host
        def sudo(self, command, **kwargs):
            assert command.startswith("python3 /vagrant/upgrade_guest.py ")
            return SimpleNamespace(exited=7, stdout="sensitive=" + secret,
                                   stderr="installation failed")
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = ["test_cases/test_sample.py::test_work"]
    preset.write_text(yaml.safe_dump(data))
    (preset.parent / "test_cases/test_sample.py").write_text("def test_work(): assert False\n")
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    original_run = run_preset.subprocess.run
    def subprocess_boundary(args, **kwargs):
        if args[:2] == ["vagrant", "ssh"] and "JOBLENS_TRIGGER_TOKEN" in args[-1]:
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
        return original_run(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", subprocess_boundary)
    previous_group = run_preset._run_bounded_group
    def pytest_boundary(args, **kwargs):
        if "pytest" not in args:
            return previous_group(args, **kwargs)
        from contextlib import redirect_stdout
        child_env = kwargs["env"]
        for name in ("JOBLENS_UPGRADE_CANDIDATE", "JOBLENS_UPGRADE_BASELINE",
                     "JOBLENS_UPGRADE_CANDIDATE_SHA256", "JOBLENS_UPGRADE_BASELINE_SHA256",
                     "JOBLENS_UPGRADE_BASELINE_TAG"):
            monkeypatch.setenv(name, child_env[name])
        with redirect_stdout(kwargs["stdout"]):
            with pytest.raises(AssertionError):
                module.test_preserves_legacy_store_and_rolls_back(Client("controller"), Client("worker"))
        Path(child_env["JOBLENS_TEST_CLEANUP_STATUS"]).write_text("clean\n")
        return 1
    monkeypatch.setattr(run_preset, "_run_bounded_group", pytest_boundary)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    directory = reports / "fixture"
    assert json.loads((directory / "verdict.json").read_text())["result"] == "FAIL"
    assert ["vagrant", "destroy", "-f"] in [args for args, _, _ in commands]
    assert not (directory / "junit.xml").exists()
    assert all(secret not in path.read_text(errors="replace") for path in directory.rglob("*") if path.is_file())


def test_upgrade_redacts_distinct_guest_tokens_in_all_published_logs(gate_setup, monkeypatch):
    preset, reports, commands = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = ["test_cases/test_sample.py::test_work"]
    preset.write_text(yaml.safe_dump(data))
    tokens = {"controller": "c1" * 24, "worker": "d2" * 24}
    (preset.parent / "test_cases/test_sample.py").write_text(
        f'def test_work():\n    print("{tokens["controller"]} {tokens["worker"]}")\n')
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "guest_upgrade_identity", lambda rpm: (
        "joblens-0:1-1.x86_64", "5.14-worker"))
    original_run = run_preset.subprocess.run
    def subprocess_boundary(args, **kwargs):
        if args[:2] == ["vagrant", "ssh"] and "JOBLENS_TRIGGER_TOKEN" in args[-1]:
            return subprocess.CompletedProcess(args, 0, stdout=tokens[args[2]] + "\n", stderr="")
        return original_run(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", subprocess_boundary)
    previous_group = run_preset._run_bounded_group
    def create_raw_export(args, **kwargs):
        if "pytest" in args:
            path = Path(kwargs["env"]["JOBLENS_UPGRADE_PRIVATE_EXPORT_DIR"]) / "case/output.log"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(" ".join(tokens.values()))
        return previous_group(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", create_raw_export)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    directory = reports / "fixture"
    assert json.loads((directory / "verdict.json").read_text())["result"] == "PASS"
    published = [p.read_text(errors="replace") for p in directory.rglob("*") if p.is_file()]
    assert sum(text.count("[REDACTED]") for text in published) >= 4
    assert all(token not in text for token in tokens.values() for text in published)


def test_upgrade_verdict_uses_worker_kernel_not_controller(monkeypatch):
    calls = []
    def ssh(args, **kwargs):
        calls.append(args)
        if args[2] == "controller":
            text = "joblens-0:0.4.0-1.el9.x86_64\njoblens-0:0.4.0-1.el9.x86_64\n5.14-controller\n"
        else:
            assert args[4] == "uname -r"
            text = "5.14-worker\n"
        return subprocess.CompletedProcess(args, 0, stdout=text, stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    nevra, kernel = run_preset.guest_upgrade_identity("joblens-0.4.0.rpm")
    assert nevra == "joblens-0:0.4.0-1.el9.x86_64"
    assert kernel == "5.14-worker"
    assert [call[2] for call in calls] == ["controller", "worker"]


def test_m5_full_verdict_contains_distinct_controller_nevra_and_worker_kernel(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    preset.write_text(yaml.safe_dump(data))
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "refresh_upgrade_redaction", lambda environment: environment)
    original_run = run_preset.subprocess.run
    def subprocess_boundary(args, **kwargs):
        if args[:3] == ["vagrant", "ssh", "controller"] and "rpm -qp" in args[-1]:
            text = "joblens-0:0.4.0-1.el9.x86_64\njoblens-0:0.4.0-1.el9.x86_64\n5.14-controller\n"
            return subprocess.CompletedProcess(args, 0, stdout=text, stderr="")
        if args[:3] == ["vagrant", "ssh", "worker"] and args[-1] == "uname -r":
            return subprocess.CompletedProcess(args, 0, stdout="5.14-worker\n", stderr="")
        return original_run(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", subprocess_boundary)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    result = json.loads((reports / "fixture/verdict.json").read_text())
    assert result["result"] == "PASS"
    assert result["installed_nevra"] == "joblens-0:0.4.0-1.el9.x86_64"
    assert result["worker_kernel"] == "5.14-worker"


@pytest.mark.parametrize("node,reply", [
    ("controller", "candidate\nother\n5.14-controller\n"),
    ("worker", ""),
    ("worker", "5.14-worker\nextra\n"),
])
def test_upgrade_identity_refuses_unverified_node_data(monkeypatch, node, reply):
    def ssh(args, **kwargs):
        good = ("joblens-0:1-1.x86_64\njoblens-0:1-1.x86_64\n5.14-controller\n"
                if args[2] == "controller" else "5.14-worker\n")
        return subprocess.CompletedProcess(args, 0, stdout=reply if args[2] == node else good, stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    with pytest.raises(ValueError):
        run_preset.guest_upgrade_identity("candidate.rpm")
