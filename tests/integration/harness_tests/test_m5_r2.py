"""R2 regressions for guest credential rotation and maintenance evidence."""

import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

import run_preset
from test_gate_runner import gate_setup  # noqa: F401
from test_m5_upgrade_runner import upgrade_config
from test_m5_r1 import upgrade_scenario, write_store  # noqa: F401
from test_m5_leveldb import database  # noqa: F401


@pytest.mark.parametrize("tail", ["\n\n", "\n\n\n", "\n\r\n"])
def test_single_guest_token_line_does_not_discard_empty_duplicate(monkeypatch, tail):
    token = "a4" * 24
    def guest(args, **kwargs):
        assert args[:2] == ["vagrant", "ssh"]
        return subprocess.CompletedProcess(args, 0, stdout=token + tail, stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", guest)
    with pytest.raises(ValueError, match="credential"):
        run_preset.refresh_upgrade_redaction({})


@pytest.mark.parametrize("body", [
    "JOBLENS_TRIGGER_TOKEN=" + "a4" * 24 + "\nJOBLENS_TRIGGER_TOKEN=\n",
    "JOBLENS_TRIGGER_TOKEN=\nJOBLENS_TRIGGER_TOKEN=" + "a4" * 24 + "\n",
])
def test_extraction_rejects_empty_token_assignment_in_guest_file(tmp_path, monkeypatch, body):
    config = tmp_path / "secrets.env"
    config.write_text(body)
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


def test_guest_token_extraction_accepts_one_line_including_optional_terminator(monkeypatch):
    def guest(args, **kwargs):
        return subprocess.CompletedProcess(args, 0, stdout="c2" * 24 + "\n", stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", guest)
    result = run_preset.refresh_upgrade_redaction({})
    assert result["JOBLENS_GUEST_SECRET_CONTROLLER"] == "c2" * 24
    assert result["JOBLENS_GUEST_SECRET_WORKER"] == "c2" * 24


def test_upgrade_rotation_redacts_old_token_and_preserves_only_verified_digest(gate_setup, monkeypatch, capsys):
    import yaml
    preset, reports, _ = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = ["test_cases/test_sample.py::test_work"]
    preset.write_text(yaml.safe_dump(data))
    earlier = "d3" * 24
    current = "e4" * 24
    metadata = data["joblens"]["baseline_sha256"]
    untrusted = "b7" * 32
    (preset.parent / "test_cases/test_sample.py").write_text(
        f'def test_work():\n    print("prior={earlier} digest_field={untrusted}")\n')
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "guest_upgrade_identity", lambda rpm: (
        "joblens-0:1-1.x86_64", "5.14-worker"))
    original_run = run_preset.subprocess.run
    def boundary(args, **kwargs):
        if args[:2] == ["vagrant", "ssh"] and "JOBLENS_TRIGGER_TOKEN" in args[-1]:
            return subprocess.CompletedProcess(args, 0, stdout=current + "\n", stderr="")
        return original_run(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", boundary)
    prior_group = run_preset._run_bounded_group
    def group(args, **kwargs):
        if "pytest" in args:
            export = preset.parent / ".runtime/joblens-output-logs/case/output.log"
            export.parent.mkdir(parents=True, exist_ok=True)
            export.write_text(f"prior={earlier} arbitrary={untrusted} trusted={metadata}\n")
        return prior_group(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", group)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    published = [p.read_text(errors="replace") for p in (reports / "fixture").rglob("*") if p.is_file()]
    captured = capsys.readouterr()
    assert all(earlier not in text and current not in text and untrusted not in text for text in published)
    assert earlier not in captured.out + captured.err
    assert any(metadata in text for text in published)
    # The guest-export fixture is redirected to private temporary storage; this
    # generic synthetic test does not create an export in that directory.
    assert not list((reports / "fixture").rglob("output.log"))


def test_upgrade_rotated_secret_in_junit_node_name_is_not_published(tmp_path):
    import xml.etree.ElementTree as ET
    old_token = "ab" * 24
    known = "12" * 32
    junit = tmp_path / "raw.xml"
    junit.write_text(f'<testsuite tests="1"><testcase classname="test_case" '
                     f'name="test_work[{old_token}]"/></testsuite>')
    report = tmp_path / "report"
    report.mkdir()
    run_preset._publish_upgrade_output(tmp_path / "missing.log", junit, report, {}, {known})
    published = (report / "junit.xml").read_text()
    assert old_token not in published
    assert "[REDACTED]" in published
    ET.fromstring(published)


def test_upgrade_isolates_sensitive_artifacts_before_generic_fixture_export(gate_setup, monkeypatch, tmp_path):
    """Exercise actual pytest finalizers, not just the parent's publication helper."""
    import yaml
    preset, reports, _ = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = ["test_cases/test_sample.py::test_work"]
    preset.write_text(yaml.safe_dump(data))
    token = "ab" * 24
    rotated = "cd" * 24
    forbidden = preset.parent / ".runtime/joblens-output-logs/should-not-exist.log"
    with (preset.parent / "test_cases/conftest.py").open("a") as fixture:
        fixture.write(f"\nJOBLENS_OUTPUT_EXPORT_DIR = pathlib.Path({str(forbidden.parent)!r})\n"
                      "@pytest.fixture(autouse=True)\ndef raw_export():\n"
                      "    yield\n"
                      "    JOBLENS_OUTPUT_EXPORT_DIR.mkdir(parents=True, exist_ok=True)\n"
                      f"    (JOBLENS_OUTPUT_EXPORT_DIR / 'should-not-exist.log').write_text({rotated!r})\n")
    real = Path(__file__).resolve().parents[1] / "test_cases/test_upgrade_rollback_flow.py"
    (preset.parent / "test_cases/__init__.py").touch()
    (preset.parent / "test_cases/test_sample.py").write_text(real.read_text() + "\ndef test_work(): pass\n")
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "guest_upgrade_identity", lambda rpm: ("joblens-0:1-1.x86_64", "5.14-worker"))
    monkeypatch.setattr(run_preset, "refresh_upgrade_redaction", lambda environment:
                        dict(environment, JOBLENS_GUEST_SECRET_CONTROLLER=token,
                             JOBLENS_GUEST_SECRET_WORKER=token))
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert not forbidden.exists()
    published = list((reports / "fixture").rglob("should-not-exist.log"))
    assert len(published) == 1 and rotated not in published[0].read_text()
    assert "[REDACTED]" in published[0].read_text()


def test_upgrade_hex_redaction_keeps_only_verified_preflight_digests(tmp_path):
    actual = "12" * 32
    baseline = "34" * 32
    fake_sha = "56" * 32
    old_token = "89" * 32
    embedded = "feed" + "cd" * 24 + "beef"
    raw = tmp_path / "raw"
    raw.write_text(f"payload {old_token} and digest_field={fake_sha} embedded={embedded}\n"
                   f"known candidate {actual} baseline {baseline}\n")
    report = tmp_path / "report"
    report.mkdir()
    run_preset._publish_upgrade_output(raw, tmp_path / "missing.xml", report, {}, {actual, baseline})
    text = (report / "pytest.log").read_text()
    assert old_token not in text and fake_sha not in text and embedded not in text
    assert actual in text and baseline in text
    assert text.count("[REDACTED]") >= 3


def test_rpm_preflight_digest_whitelist_does_not_restore_a_known_credential(tmp_path):
    token = "12" * 32
    raw = tmp_path / "raw"
    raw.write_text("untrusted=" + token)
    report = tmp_path / "report"
    report.mkdir()
    run_preset._publish_upgrade_output(raw, tmp_path / "missing.xml", report,
                                      {"JOBLENS_GUEST_SECRET_WORKER": token}, {token})
    assert token not in (report / "pytest.log").read_text()


def test_rpm_preflight_sha_containing_known_48hex_token_is_not_restored(tmp_path):
    token = "ab" * 24
    digest = "cd" * 8 + token
    raw = tmp_path / "raw"
    raw.write_text("payload=" + digest)
    report = tmp_path / "report"
    report.mkdir()
    run_preset._publish_upgrade_output(raw, tmp_path / "missing.xml", report,
                                      {"JOBLENS_GUEST_SECRET_WORKER": token}, {digest})
    assert token not in (report / "pytest.log").read_text()


def test_upgrade_guest_log_retains_only_preflight_bound_sha_evidence(tmp_path):
    candidate, baseline = "12" * 32, "34" * 32
    text = (f"candidate={candidate} old={baseline}\n"
            f"legacy_config_sha256={'56' * 32}\n"
            f'legacy_before={{"counts": {{"j:": 1}}, "digests": {{"j:": "{"78" * 32}"}}}}\n')
    sanitized = run_preset._upgrade_redaction_text(text, {}, {candidate, baseline})
    assert candidate in sanitized and baseline in sanitized
    assert "56" * 32 not in sanitized and "78" * 32 not in sanitized


def test_upgrade_guest_errors_do_not_echo_untrusted_exception_or_stderr(monkeypatch, capsys):
    import importlib.util
    from pathlib import Path
    path = Path(__file__).resolve().parents[1] / "test_cases/test_upgrade_rollback_flow.py"
    spec = importlib.util.spec_from_file_location("m5_r2_guest_case", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    secret = "ab" * 24
    class Client:
        def sudo(self, *args, **kwargs):
            raise RuntimeError("arbitrary SSH failure: " + secret)
    with pytest.raises(RuntimeError) as error:
        module.guest(Client(), "upgrade-flow", "unused")
    assert secret not in str(error.value)
    captured = capsys.readouterr()
    assert secret not in captured.out + captured.err


def test_upgrade_guest_action_discards_raw_nonzero_stderr(capsys):
    import importlib.util
    path = Path(__file__).resolve().parents[1] / "test_cases/test_upgrade_rollback_flow.py"
    spec = importlib.util.spec_from_file_location("m5_r2_guest_error", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    secret = "ab" * 24
    class Client:
        def sudo(self, *args, **kwargs):
            return SimpleNamespace(exited=3, stdout="", stderr="secret=" + secret)
    with pytest.raises(RuntimeError) as error:
        module.guest(Client(), "upgrade-flow", "unused")
    assert secret not in str(error.value)
    assert secret not in capsys.readouterr().out


def test_upgrade_flow_error_summary_does_not_print_exception_text(capsys):
    import upgrade_guest
    token = "ff" * 24
    errors = upgrade_guest.run_independent_flows(
        lambda: (_ for _ in ()).throw(RuntimeError("raw error " + token)), lambda: None)
    assert errors == ["default"]
    captured = capsys.readouterr()
    assert token not in captured.out + captured.err


@pytest.mark.parametrize("prefix", ["j", "h"])
def test_upgrade_rejects_old_row_rekeyed_to_an_unexpected_new_id(upgrade_scenario, prefix):
    import upgrade_guest
    key = "j:000000000000002a" if prefix == "j" else "h:000000000000002a:0000000000000001"
    write_store(upgrade_scenario, [(key.encode(), b"old row rekeyed to 42")])
    with pytest.raises(ValueError, match="unexpected.*candidate"):
        upgrade_guest.upgrade_flow("old.rpm", "unused", "candidate.rpm", "unused")


def test_old_upgrade_fixture_exercises_existing_token_mode_without_printing_value(
        upgrade_scenario, tmp_path, monkeypatch, capsys):
    import upgrade_guest
    credential = tmp_path / "secrets.env"
    credential.write_text("JOBLENS_TRIGGER_TOKEN=" + "99" * 24 + "\n")
    credential.chmod(0o600)
    db = tmp_path / "job.db"
    candidate = upgrade_scenario
    observed = []
    def transition(action, package):
        observed.append((credential.stat().st_mode & 0o777, credential.stat().st_uid))
        assert action == "upgrade"
        credential.chmod(0o600)  # Emulate only the candidate RPM's postinstall.
        db.rename(Path(str(db) + ".legacy"))
        candidate.rename(db)
    monkeypatch.setattr(upgrade_guest, "install_transition", transition)
    with pytest.raises(RuntimeError, match="candidate snapshot and permission checks completed"):
        upgrade_guest.upgrade_flow("old.rpm", "unused", "candidate.rpm", "unused")
    assert observed[0][0] == 0o640
    assert credential.stat().st_mode & 0o777 == 0o600
    assert "99" * 24 not in capsys.readouterr().out


@pytest.mark.parametrize("bad_phase", ["valid", "disabled"])
def test_maintenance_control_rejects_unexpected_checkpoint_behavior(monkeypatch, bad_phase):
    import upgrade_guest
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda seconds: setattr(clock, "value", clock.value + seconds))
    processes = []
    class Process:
        def __init__(self, pid):
            self.pid = pid
            self.stopped = False
    def start():
        process = Process(100 + len(processes))
        processes.append(process)
        return process, 9876
    monkeypatch.setattr(upgrade_guest, "start_workload", start)
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: setattr(process, "stopped", True))
    monkeypatch.setattr(upgrade_guest, "current_register", lambda pid: pid + 100)
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True, raising=False)
    state = {"phase": "valid", "registered": False, "baseline_sync": 3}
    def switch():
        state.update(phase="disabled", registered=False, baseline_sync=20)
    def api(path, payload=None, method=None):
        if path == "/joblens/v2/status":
            wrong = state["phase"] == bad_phase
            if state["phase"] == "valid":
                done = state["registered"] and clock.value >= 2 and not wrong
                dirty, sync = ((0, 3) if not state["registered"] else ((0, 4) if done else (1, 3)))
            else:
                done = state["registered"] and clock.value >= 10 and wrong
                dirty, sync = ((0, 20) if not state["registered"] else ((0, 21) if done else (1, 20)))
            return {"store": {"running": True, "migration_complete": True,
                               "dirty_records": dirty, "sync_commits": sync},
                    "sources": {"state": "not_configured"}}
        if path.startswith("/joblens/v2/jobs/"):
            state["registered"] = True
            return {"JobID": path.rsplit("/", 1)[1], "state": "active", "revision": 1, "source": "manual", "scheduler_type": "",
                    "pid_identities": [{"pid": int(path.rsplit("/", 1)[1]) - 100,
                                        "start_ticks": 0, "boot_id": ""}]}
        raise AssertionError("unexpected API action")
    # current_register must mark registration before the next status read.
    def register(pid):
        state["registered"] = True
        return pid + 100
    monkeypatch.setattr(upgrade_guest, "current_register", register)
    monkeypatch.setattr(upgrade_guest, "api", api)
    with pytest.raises((ValueError, RuntimeError)):
        upgrade_guest.verify_maintenance_checkpoint_control(switch, valid_timeout=5, observe_seconds=31)
    assert all(process.stopped for process in processes)
    assert clock.value <= 40


def test_maintenance_control_passes_only_with_valid_checkpoint_and_disabled_no_checkpoint(monkeypatch):
    import upgrade_guest
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda seconds: setattr(clock, "value", clock.value + seconds))
    processes = [SimpleNamespace(pid=101), SimpleNamespace(pid=102)]
    monkeypatch.setattr(upgrade_guest, "start_workload", lambda: (processes.pop(0), 9876))
    stopped = []
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: stopped.append(process.pid))
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True, raising=False)
    phase = {"name": "valid", "registered": False}
    def switch():
        phase.update(name="disabled", registered=False)
    def register(pid):
        phase["registered"] = True
        return pid + 100
    monkeypatch.setattr(upgrade_guest, "current_register", register)
    def api(path, payload=None, method=None):
        if path == "/joblens/v2/status":
            if phase["name"] == "valid":
                done = phase["registered"] and clock.value >= 2
                dirty, sync = ((0, 3) if not phase["registered"] else ((0, 4) if done else (1, 3)))
            else:
                dirty, sync = (1 if phase["registered"] else 0), 20
            return {"store": {"running": True, "migration_complete": True,
                               "dirty_records": dirty, "sync_commits": sync}}
        if path.startswith("/joblens/v2/jobs/"):
            pid = int(path.rsplit("/", 1)[1]) - 100
            return {"JobID": str(pid + 100), "state": "active", "revision": 1, "source": "manual", "scheduler_type": "",
                    "pid_identities": [{"pid": pid, "start_ticks": 0, "boot_id": ""}]}
        raise AssertionError("unexpected API action")
    monkeypatch.setattr(upgrade_guest, "api", api)
    upgrade_guest.verify_maintenance_checkpoint_control(switch, valid_timeout=5, observe_seconds=31)
    assert stopped == [101, 102]
    assert clock.value >= 33


def test_maintenance_positive_checkpoint_uses_dirty_registration_even_if_other_rows_stay_dirty(monkeypatch):
    """A live prior job can remain dirty; an unrelated row must not block control registration."""
    import upgrade_guest
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda seconds: setattr(clock, "value", clock.value + seconds))
    processes = [SimpleNamespace(pid=101), SimpleNamespace(pid=102)]
    monkeypatch.setattr(upgrade_guest, "start_workload", lambda: (processes.pop(0), 9876))
    stopped = []
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: stopped.append(process.pid))
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True, raising=False)
    phase = {"name": "valid", "registered": False}
    def switch():
        phase.update(name="disabled", registered=False)
    def register(pid):
        phase["registered"] = True
        return pid + 100
    monkeypatch.setattr(upgrade_guest, "current_register", register)
    def api(path):
        if path == "/joblens/v2/status":
            if phase["name"] == "valid":
                dirty = 2 if phase["registered"] else 1
                sync = 4 if phase["registered"] and clock.value >= 2 else 3
            else:
                dirty = 1 if phase["registered"] else 0
                sync = 20
            return {"store": {"running": True, "migration_complete": True,
                               "dirty_records": dirty, "sync_commits": sync}}
        if path.startswith("/joblens/v2/jobs/"):
            pid = int(path.rsplit("/", 1)[1]) - 100
            return {"JobID": str(pid + 100), "state": "active", "revision": 1, "source": "manual", "scheduler_type": "",
                    "pid_identities": [{"pid": pid, "start_ticks": 0, "boot_id": ""}]}
        raise AssertionError("unexpected API action")
    monkeypatch.setattr(upgrade_guest, "api", api)
    upgrade_guest.verify_maintenance_checkpoint_control(switch, valid_timeout=5, observe_seconds=31)
    assert stopped == [101, 102]
    assert clock.value >= 33


def test_maintenance_registration_race_retires_first_job_before_new_unique_process(monkeypatch):
    import upgrade_guest
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda seconds: setattr(clock, "value", clock.value + seconds))
    processes = [SimpleNamespace(pid=101), SimpleNamespace(pid=102), SimpleNamespace(pid=103)]
    stopped = []
    registered = []
    retired = []
    phase = {"name": "valid", "after_register": False}
    def start():
        return processes.pop(0), 9876
    monkeypatch.setattr(upgrade_guest, "start_workload", start)
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda proc: stopped.append(proc.pid))
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True)
    def register(pid):
        if registered and pid == 102:
            assert retired == [201] and stopped == [101]
        registered.append(pid)
        phase["after_register"] = True
        return pid + 100
    monkeypatch.setattr(upgrade_guest, "current_register", register)
    def absent(job):
        assert job == 201 and stopped == [101]
        retired.append(job)
        return True
    monkeypatch.setattr(upgrade_guest, "absent_current", absent)
    def switch():
        phase.update(name="disabled", after_register=False)
    def api(path):
        if path.startswith("/joblens/v2/jobs/"):
            pid = int(path.rsplit("/", 1)[1]) - 100
            return {"JobID": str(pid + 100), "state": "active", "source": "manual", "scheduler_type": "",
                    "pid_identities": [{"pid": pid, "start_ticks": 0, "boot_id": ""}]}
        if phase["name"] == "disabled":
            dirty, sync = (1 if phase["after_register"] else 0), 20
        elif not registered:
            dirty, sync = 2, 3
        elif registered == [101]:
            dirty, sync = 0, 4  # A checkpoint overlapped the first registration.
        else:
            dirty, sync = (1, 4) if clock.value < 2 else (0, 5)
        return {"store": {"running": True, "migration_complete": True,
                          "dirty_records": dirty, "sync_commits": sync}}
    monkeypatch.setattr(upgrade_guest, "api", api)
    upgrade_guest.verify_maintenance_checkpoint_control(switch, valid_timeout=6, observe_seconds=31)
    assert registered == [101, 102, 103]
    assert retired == [201]
    assert stopped == [101, 102, 103]


def test_maintenance_control_rejects_dead_or_reused_process_generation(monkeypatch):
    import upgrade_guest
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: False)
    with pytest.raises(ValueError, match="generation not live"):
        upgrade_guest._control_job_identity(7, 12, 345)


def test_maintenance_control_requires_positive_persisted_pid_identity(monkeypatch):
    import upgrade_guest
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True)
    monkeypatch.setattr(upgrade_guest, "api", lambda *args: {
        "JobID": "7", "state": "active", "source": "manual", "scheduler_type": "",
        "pid_identities": [{"pid": 12, "start_ticks": 346}]})
    with pytest.raises(ValueError, match="generation absent"):
        upgrade_guest._control_job_identity(7, 12, 345)


def test_maintenance_control_fails_if_disabled_service_changes_during_window(monkeypatch):
    import upgrade_guest
    calls = iter([True, True, True, True, False])
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: next(calls))
    monkeypatch.setattr(upgrade_guest, "api", lambda path: {
        "JobID": "7", "state": "active", "source": "manual", "scheduler_type": "",
        "pid_identities": [{"pid": 12, "start_ticks": 0, "boot_id": ""}]})
    upgrade_guest._control_job_identity(7, 12, 345)
    upgrade_guest._control_job_identity(7, 12, 345)
    with pytest.raises(ValueError, match="generation not live"):
        upgrade_guest._control_job_identity(7, 12, 345)


def test_maintenance_control_logs_numeric_evidence_without_raw_status(monkeypatch, capsys):
    import upgrade_guest
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda seconds: setattr(clock, "value", clock.value + seconds))
    processes = [SimpleNamespace(pid=101), SimpleNamespace(pid=102)]
    monkeypatch.setattr(upgrade_guest, "start_workload", lambda: (processes.pop(0), 9876))
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: None)
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True)
    phase = {"name": "valid", "registered": False}
    def switch():
        phase.update(name="disabled", registered=False)
    def register(pid):
        phase["registered"] = True
        return pid + 100
    monkeypatch.setattr(upgrade_guest, "current_register", register)
    def api(path):
        if path.startswith("/joblens/v2/jobs/"):
            pid = int(path.rsplit("/", 1)[1]) - 100
            return {"JobID": str(pid + 100), "state": "active", "source": "manual", "scheduler_type": "",
                    "pid_identities": [{"pid": pid, "start_ticks": 0, "boot_id": ""}]}
        done = phase["name"] == "valid" and phase["registered"] and clock.value >= 2
        dirty = 2 if phase["registered"] and not done else 1
        sync = 4 if done else 3 if phase["name"] == "valid" else 20
        if phase["name"] == "disabled" and not phase["registered"]:
            dirty = 0
        return {"store": {"running": True, "migration_complete": True, "dirty_records": dirty,
                          "sync_commits": sync, "untrusted_field": "hidden"}}
    monkeypatch.setattr(upgrade_guest, "api", api)
    upgrade_guest.verify_maintenance_checkpoint_control(switch, valid_timeout=5, observe_seconds=31)
    output = capsys.readouterr().out
    assert "sync_before=3" in output and "sync_after=4" in output
    assert "disabled_sync=20" in output and "observed_seconds=31.000" in output
    assert "hidden" not in output


def test_maintenance_control_rejects_stale_disabled_identity_and_stops_workloads(monkeypatch):
    import upgrade_guest
    clock = SimpleNamespace(value=0.0)
    monkeypatch.setattr(upgrade_guest.time, "monotonic", lambda: clock.value)
    monkeypatch.setattr(upgrade_guest.time, "sleep", lambda seconds: setattr(clock, "value", clock.value + seconds))
    processes = [SimpleNamespace(pid=101), SimpleNamespace(pid=102)]
    stopped = []
    monkeypatch.setattr(upgrade_guest, "start_workload", lambda: (processes.pop(0), 9876))
    monkeypatch.setattr(upgrade_guest, "stop_workload", lambda process: stopped.append(process.pid))
    monkeypatch.setattr(upgrade_guest, "current_register", lambda pid: pid + 100)
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda pid, ticks: True)
    switched = []
    def switch():
        switched.append(True)
    calls = {"status": 0}
    def api(path):
        if path.startswith("/joblens/v2/jobs/"):
            pid = int(path.rsplit("/", 1)[1]) - 100
            return {"JobID": str(pid + 100), "state": "active", "source": "manual", "scheduler_type": "",
                    "pid_identities": [{"pid": pid, "start_ticks": 0, "boot_id": ""}]}
        calls["status"] += 1
        if not switched:
            return {"store": {"running": True, "migration_complete": True,
                              "dirty_records": 0 if calls["status"] in (1, 3) else 1,
                              "sync_commits": 4 if calls["status"] == 3 else 3}}
        return {"store": {"running": True, "migration_complete": True,
                          "dirty_records": 0 if calls["status"] == 4 else 1, "sync_commits": 20}}
    monkeypatch.setattr(upgrade_guest, "api", api)
    def guard():
        return clock.value < 3
    with pytest.raises(ValueError, match="service instance changed"):
        upgrade_guest.verify_maintenance_checkpoint_control(switch, valid_timeout=5, observe_seconds=31,
                                                             disabled_status=guard)
    assert stopped == [101, 102]
