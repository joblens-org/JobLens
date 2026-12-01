"""M5 R4: real pytest import layout and scoped checkpoint-race cleanup."""

import json
import os
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

import run_preset
import upgrade_guest
from test_gate_runner import gate_setup  # noqa: F401
from test_m5_upgrade_runner import upgrade_config


def test_upgrade_real_nonpackage_pytest_export_finalizer_is_private_and_redacted(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    root = preset.parent
    integration = Path(__file__).resolve().parents[1]
    cases = root / "test_cases"
    assert not (cases / "__init__.py").exists()
    for name in ("conftest.py", "utils.py", "test_upgrade_rollback_flow.py"):
        shutil.copyfile(integration / "test_cases" / name, cases / name)
    (root / ".runtime/preset_env.json").write_text(json.dumps({
        "preset_name": "fixture", "controller": {"host": "controller", "ip": "127.0.0.1"},
        "worker": {"host": "worker", "ip": "127.0.0.1"}, "trigger_url": "http://127.0.0.1:7592",
        "schedulers": {},
    }))
    token = "e1" * 24
    old_token = "d2" * 24
    fake_clients = f'''
import pytest
from types import SimpleNamespace
@pytest.fixture(scope="session", autouse=True)
def vagrant_environment():
    yield
class FakeClient:
    def sudo(self, command, **kwargs):
        if command.startswith("python3 /vagrant/upgrade_guest.py"):
            if "inspect-default-raw" in command:
                return SimpleNamespace(exited=1, stdout="default_filewriter_parent_missing=true\\n", stderr="")
            return SimpleNamespace(exited=0, stdout="", stderr="")
        return SimpleNamespace(exited=0, ok=True, stdout="raw-token={old_token}\\n", stderr="")
    def close(self): pass
@pytest.fixture(scope="session")
def worker(): return FakeClient()
@pytest.fixture(scope="session")
def controller(): return FakeClient()
'''
    with (cases / "test_upgrade_rollback_flow.py").open("a") as file:
        file.write(fake_clients)
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = [
        "test_cases/test_upgrade_rollback_flow.py::test_preserves_legacy_store_and_rolls_back"]
    preset.write_text(yaml.safe_dump(data))
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(root), str(integration), os.environ.get("PYTHONPATH", "")]))
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: root / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "refresh_upgrade_redaction", lambda env:
                        dict(env, JOBLENS_GUEST_SECRET_CONTROLLER=token, JOBLENS_GUEST_SECRET_WORKER=token))
    monkeypatch.setattr(run_preset, "guest_upgrade_identity", lambda rpm: ("joblens-0:1-1.el9.x86_64", "5.14-worker"))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert not (root / ".runtime/joblens-output-logs").exists()
    files = [p for p in (reports / "fixture").rglob("*") if p.is_file()]
    exports = [p for p in files if p.name == "output.log"]
    assert len(exports) == 1 and "[REDACTED]" in exports[0].read_text()
    assert {p.name for p in files if "joblens-output-logs" not in p.parts} == {
        "pytest.log", "junit.xml", "verdict.json", "diagnostics.log"}
    assert all(old_token not in p.read_text(errors="replace") for p in files)
    assert "default_filewriter_parent_missing=true" in (reports / "fixture/pytest.log").read_text()


def test_upgrade_nonpackage_failed_token_check_withholds_private_export(gate_setup, monkeypatch):
    preset, reports, commands = gate_setup
    root = preset.parent
    integration = Path(__file__).resolve().parents[1]
    cases = root / "test_cases"
    assert not (cases / "__init__.py").exists()
    for name in ("conftest.py", "utils.py", "test_upgrade_rollback_flow.py"):
        shutil.copyfile(integration / "test_cases" / name, cases / name)
    (root / ".runtime/preset_env.json").write_text(json.dumps({
        "preset_name": "fixture", "controller": {"host": "controller", "ip": "127.0.0.1"},
        "worker": {"host": "worker", "ip": "127.0.0.1"}, "trigger_url": "http://127.0.0.1:7592",
        "schedulers": {},
    }))
    old_token = "d2" * 24
    with (cases / "test_upgrade_rollback_flow.py").open("a") as file:
        file.write(f'''
import pytest
from types import SimpleNamespace
@pytest.fixture(scope="session", autouse=True)
def vagrant_environment(): yield
class FakeClient:
    def sudo(self, command, **kwargs):
        return SimpleNamespace(exited=1 if "inspect-default-raw" in command else 0, ok=True,
                               stdout="raw-token={old_token}", stderr="")
@pytest.fixture(scope="session")
def worker(): return FakeClient()
@pytest.fixture(scope="session")
def controller(): return FakeClient()
''')
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = [
        "test_cases/test_upgrade_rollback_flow.py::test_preserves_legacy_store_and_rolls_back"]
    preset.write_text(yaml.safe_dump(data))
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(root), str(integration), os.environ.get("PYTHONPATH", "")]))
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: root / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "refresh_upgrade_redaction", lambda env: (_ for _ in ()).throw(ValueError("invalid")))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert not (root / ".runtime/joblens-output-logs").exists()
    files = [p for p in (reports / "fixture").rglob("*") if p.is_file()]
    assert not any(p.name in {"output.log", "junit.xml"} for p in files)
    assert all(old_token not in p.read_text(errors="replace") for p in files)
    assert ["vagrant", "destroy", "-f"] in [args for args, _, _ in commands]


@pytest.mark.parametrize("unsafe", ["relative", "outside", "symlink", "parent_world_readable"])
def test_real_nonpackage_export_rejects_unsafe_upgrade_path(tmp_path, unsafe):
    import subprocess
    import sys
    root = tmp_path / "integration"
    cases = root / "test_cases"
    cases.mkdir(parents=True)
    runtime = root / ".runtime"
    runtime.mkdir()
    integration = Path(__file__).resolve().parents[1]
    for name in ("conftest.py", "utils.py"):
        shutil.copyfile(integration / "test_cases" / name, cases / name)
    (runtime / "preset_env.json").write_text(json.dumps({
        "preset_name": "fixture", "controller": {"host": "controller", "ip": "127.0.0.1"},
        "worker": {"host": "worker", "ip": "127.0.0.1"}, "trigger_url": "http://127.0.0.1:7592",
        "schedulers": {},
    }))
    private = tmp_path / "joblens-gate-private"
    private.mkdir(mode=0o700)
    destination = private / "guest-logs"
    if unsafe == "relative":
        value = "guest-logs"
    elif unsafe == "outside":
        value = str(tmp_path / "guest-logs")
    elif unsafe == "symlink":
        target = tmp_path / "outside"
        target.mkdir()
        destination.symlink_to(target, target_is_directory=True)
        value = str(destination)
    else:
        private.chmod(0o755)
        value = str(destination)
    (cases / "test_probe.py").write_text(
        'import pytest\n'
        '@pytest.fixture(scope="session", autouse=True)\ndef vagrant_environment(): yield\n'
        '@pytest.fixture(scope="session")\ndef worker(): return object()\n'
        'def test_probe(): pass\n')
    environment = dict(os.environ, JOBLENS_UPGRADE_PRIVATE_EXPORT_DIR=value,
                       PYTHONPATH=os.pathsep.join([str(root), str(integration)]), PYTEST_DISABLE_PLUGIN_AUTOLOAD="1")
    result = subprocess.run([sys.executable, "-m", "pytest", "-q", "test_cases/test_probe.py::test_probe",
                             "--skip-vagrant-up", "--skip-vagrant-destroy"], cwd=root, env=environment,
                            capture_output=True, text=True, timeout=15)
    assert result.returncode != 0
    assert "private" in result.stdout.lower() or "private" in result.stderr.lower()
    assert not (runtime / "joblens-output-logs").exists()


def test_real_nonpackage_ordinary_export_preserves_default_destination(tmp_path):
    import sys
    root = tmp_path / "integration"
    cases = root / "test_cases"
    cases.mkdir(parents=True)
    runtime = root / ".runtime"
    runtime.mkdir()
    integration = Path(__file__).resolve().parents[1]
    for name in ("conftest.py", "utils.py"):
        shutil.copyfile(integration / "test_cases" / name, cases / name)
    (runtime / "preset_env.json").write_text(json.dumps({
        "preset_name": "fixture", "controller": {"host": "controller", "ip": "127.0.0.1"},
        "worker": {"host": "worker", "ip": "127.0.0.1"}, "trigger_url": "http://127.0.0.1:7592",
        "schedulers": {},
    }))
    (cases / "test_probe.py").write_text(
        'import pytest\nfrom types import SimpleNamespace\n'
        '@pytest.fixture(scope="session", autouse=True)\ndef vagrant_environment(): yield\n'
        'class Worker:\n    def sudo(self, command, **kwargs): return SimpleNamespace(stdout="ordinary-output", stderr="")\n'
        '@pytest.fixture(scope="session")\ndef worker(): return Worker()\n'
        'def test_probe(): pass\n')
    environment = dict(os.environ, PYTHONPATH=os.pathsep.join([str(root), str(integration)]),
                       PYTEST_DISABLE_PLUGIN_AUTOLOAD="1")
    environment.pop("JOBLENS_UPGRADE_PRIVATE_EXPORT_DIR", None)
    result = subprocess.run([sys.executable, "-m", "pytest", "-q", "test_cases/test_probe.py::test_probe",
                             "--skip-vagrant-up", "--skip-vagrant-destroy"], cwd=root, env=environment,
                            capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stdout + result.stderr
    outputs = list((runtime / "joblens-output-logs").rglob("output.log"))
    assert len(outputs) == 1 and outputs[0].read_text() == "ordinary-output"


def test_raced_positive_control_explicitly_deletes_only_created_job_before_retry(monkeypatch):
    from types import SimpleNamespace
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda duration: setattr(clock, "value", clock.value + duration))
    processes = [SimpleNamespace(pid=101), SimpleNamespace(pid=102), SimpleNamespace(pid=103)]
    monkeypatch.setattr(upgrade_guest, "start_workload", lambda: (processes.pop(0), 9876))
    stopped, deletes, calls = [], [], []
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: stopped.append(process.pid))
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True)
    phase = {"name": "valid", "registered": [], "deleted": set(), "reads": 0}
    def register(pid):
        if pid == 102:
            assert deletes == [201] and stopped == [101] and phase["reads"] >= 2
        phase["registered"].append(pid)
        return pid + 100
    monkeypatch.setattr(upgrade_guest, "current_register", register)
    def api(path, payload=None, method=None):
        calls.append((method or "GET", path))
        if path.startswith("/joblens/v2/jobs/"):
            job = int(path.rsplit("/", 1)[1])
            if method == "DELETE":
                assert job == 201
                deletes.append(job)
                phase["deleted"].add(job)
                return {"status": "success", "mode": "erase", "deleted_count": 1,
                        "erased_instances": [str(job)], "record_retained": False}
            if job in phase["deleted"]:
                phase["reads"] += 1
                if phase["reads"] >= 2:
                    from urllib.error import HTTPError
                    raise HTTPError(path, 404, "not found", {}, None)
                return {"JobID": str(job), "state": "closing"}
            return {"JobID": str(job), "state": "active", "source": "manual", "scheduler_type": "",
                    "pid_identities": [{"pid": job - 100, "start_ticks": 0, "boot_id": ""}]}
        if phase["name"] == "disabled":
            dirty, sync = (1 if 103 in phase["registered"] else 0), 20
        elif not phase["registered"]:
            dirty, sync = 1, 3
        elif phase["registered"] == [101]:
            dirty, sync = 0, 4
        elif clock.value < 3:
            dirty, sync = 1, 4
        else:
            dirty, sync = 0, 5
        return {"store": {"running": True, "migration_complete": True, "dirty_records": dirty,
                          "sync_commits": sync}}
    monkeypatch.setattr(upgrade_guest, "api", api)
    def switch():
        phase["name"] = "disabled"
    upgrade_guest.verify_maintenance_checkpoint_control(switch, valid_timeout=10, observe_seconds=31)
    assert deletes == [201]
    assert phase["registered"] == [101, 102, 103]
    assert stopped == [101, 102, 103]
    assert [(method, path) for method, path in calls if method == "DELETE"] == [("DELETE", "/joblens/v2/jobs/201")]


@pytest.mark.parametrize("reply", [
    {"status": "error", "mode": "erase", "deleted_count": 1, "erased_instances": ["201"], "record_retained": False},
    {"status": "success", "mode": "stop", "deleted_count": 1, "erased_instances": ["201"], "record_retained": False},
    {"status": "success", "mode": "erase", "deleted_count": 0, "erased_instances": [], "record_retained": False},
    {"status": "success", "mode": "erase", "deleted_count": 1, "erased_instances": ["202"], "record_retained": False},
    {"status": "success", "mode": "erase", "deleted_count": 1, "erased_instances": ["201"], "record_retained": True},
])
def test_raced_control_rejects_wrong_delete_response_before_retry(monkeypatch, reply):
    monkeypatch.setattr(upgrade_guest, "start_workload", lambda: (SimpleNamespace(pid=101), 9876))
    stopped, requested = [], []
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: stopped.append(process.pid))
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True)
    monkeypatch.setattr(upgrade_guest, "current_register", lambda pid: 201)
    calls = iter([{"dirty_records": 0, "sync_commits": 1}, {"dirty_records": 1, "sync_commits": 2}])
    monkeypatch.setattr(upgrade_guest, "_control_store_status", lambda: next(calls))
    def api(path, payload=None, method=None):
        if method == "DELETE":
            requested.append(path)
            return reply
        return {"JobID": "201", "state": "active", "source": "manual", "scheduler_type": "",
                "pid_identities": [{"pid": 101, "start_ticks": 0, "boot_id": ""}]}
    monkeypatch.setattr(upgrade_guest, "api", api)
    with pytest.raises(ValueError, match="deletion"):
        upgrade_guest.verify_maintenance_checkpoint_control(lambda: pytest.fail("must not switch"), valid_timeout=5)
    assert requested == ["/joblens/v2/jobs/201"] and stopped == [101]


def test_raced_control_refuses_retry_when_deleted_job_never_returns_404(monkeypatch):
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda seconds: setattr(clock, "value", clock.value + seconds))
    started, stopped = [], []
    def start():
        started.append(101)
        return SimpleNamespace(pid=101), 9876
    monkeypatch.setattr(upgrade_guest, "start_workload", start)
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: stopped.append(process.pid))
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True)
    monkeypatch.setattr(upgrade_guest, "current_register", lambda pid: 201)
    stores = iter([{"dirty_records": 0, "sync_commits": 1}, {"dirty_records": 1, "sync_commits": 2}])
    monkeypatch.setattr(upgrade_guest, "_control_store_status", lambda: next(stores))
    def api(path, payload=None, method=None):
        if method == "DELETE":
            return {"status": "success", "mode": "erase", "deleted_count": 1,
                    "erased_instances": ["201"], "record_retained": False}
        return {"JobID": "201", "state": "active", "source": "manual", "scheduler_type": "",
                "pid_identities": [{"pid": 101, "start_ticks": 0, "boot_id": ""}]}
    monkeypatch.setattr(upgrade_guest, "api", api)
    with pytest.raises(RuntimeError, match="retire raced"):
        upgrade_guest.verify_maintenance_checkpoint_control(lambda: pytest.fail("must not switch"), valid_timeout=3)
    assert started == [101] and stopped == [101] and clock.value == 3


@pytest.mark.parametrize("duplicate", ["pid", "jobid"])
def test_raced_control_never_reuses_control_pid_or_jobid(monkeypatch, duplicate):
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda seconds: setattr(clock, "value", clock.value + seconds))
    pids = iter([101, 101 if duplicate == "pid" else 102])
    monkeypatch.setattr(upgrade_guest, "start_workload", lambda: (SimpleNamespace(pid=next(pids)), 9876))
    stopped, registrations, deleted = [], [], []
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: stopped.append(process.pid))
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True)
    def register(pid):
        registrations.append(pid)
        return 201
    monkeypatch.setattr(upgrade_guest, "current_register", register)
    stores = iter([{"dirty_records": 0, "sync_commits": 1}, {"dirty_records": 1, "sync_commits": 2},
                   {"dirty_records": 0, "sync_commits": 2}])
    monkeypatch.setattr(upgrade_guest, "_control_store_status", lambda: next(stores))
    monkeypatch.setattr(upgrade_guest, "absent_current", lambda job: job == 201)
    def api(path, payload=None, method=None):
        if method == "DELETE":
            deleted.append(path)
            return {"status": "success", "mode": "erase", "deleted_count": 1,
                    "erased_instances": ["201"], "record_retained": False}
        return {"JobID": "201", "state": "active", "source": "manual", "scheduler_type": "",
                "pid_identities": [{"pid": 101, "start_ticks": 0, "boot_id": ""}]}
    monkeypatch.setattr(upgrade_guest, "api", api)
    with pytest.raises(ValueError, match="reused"):
        upgrade_guest.verify_maintenance_checkpoint_control(lambda: pytest.fail("must not switch"), valid_timeout=5)
    assert deleted == ["/joblens/v2/jobs/201"]
    assert len(stopped) == 2
    assert len(registrations) == (1 if duplicate == "pid" else 2)


def test_candidate_bpf_manifest_uses_cmake_multidot_basename(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    integration = root / "tests/integration"
    integration.mkdir(parents=True)
    ebpf = root / "src/ebpf"
    ebpf.mkdir(parents=True)
    (ebpf / "io.debug.bpf.c").touch()
    (ebpf / "runtime.bpf.c").touch()
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", integration)
    def command(args, **kwargs):
        if args[0] == "rpm":
            return subprocess.CompletedProcess(args, 0,
                stdout="/usr/lib64/joblens/bpf_obj/io.bpf.o\n/usr/lib64/joblens/bpf_obj/runtime.bpf.o\n", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", command)
    run_preset.verify_upgrade_candidate(root / "candidate.rpm")


@pytest.mark.parametrize("duplicate", ["source", "rpm-same-path", "rpm-different-dir"])
def test_candidate_bpf_manifest_rejects_duplicate_object_names(tmp_path, monkeypatch, duplicate):
    root = tmp_path / "repo"
    integration = root / "tests/integration"
    integration.mkdir(parents=True)
    ebpf = root / "src/ebpf"
    ebpf.mkdir(parents=True)
    (ebpf / "io.debug.bpf.c").touch()
    if duplicate == "source":
        (ebpf / "io.other.bpf.c").touch()
    listing = "/usr/lib64/joblens/bpf_obj/io.bpf.o\n"
    if duplicate == "rpm-same-path":
        listing += "/usr/lib64/joblens/bpf_obj/io.bpf.o\n"
    if duplicate == "rpm-different-dir":
        listing += "/usr/lib/joblens/bpf_obj/io.bpf.o\n"
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", integration)
    monkeypatch.setattr(run_preset.subprocess, "run", lambda args, **kwargs:
                        subprocess.CompletedProcess(args, 0, stdout=listing, stderr=""))
    with pytest.raises(ValueError):
        run_preset.verify_upgrade_candidate(root / "candidate.rpm")


def test_candidate_bpf_manifest_rejects_wrong_multidot_object(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    integration = root / "tests/integration"
    integration.mkdir(parents=True)
    ebpf = root / "src/ebpf"
    ebpf.mkdir(parents=True)
    (ebpf / "io.debug.bpf.c").touch()
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", integration)
    monkeypatch.setattr(run_preset.subprocess, "run", lambda args, **kwargs:
                        subprocess.CompletedProcess(args, 0, stdout="/usr/lib/joblens/bpf_obj/io.debug.bpf.o\n", stderr=""))
    with pytest.raises(ValueError):
        run_preset.verify_upgrade_candidate(root / "candidate.rpm")
