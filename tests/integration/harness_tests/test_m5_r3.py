"""R3: distinguish unbound wire PIDs from complete, generation-safe identities."""

import os
from pathlib import Path

import pytest

import upgrade_guest
from test_gate_runner import gate_setup  # noqa: F401


def self_identity():
    pid = os.getpid()
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    assert fields[0] not in {"Z", "X"} and boot
    return pid, int(fields[19]), boot


def common_record(pid, identity):
    return {"status": "ok", "JobID": "7", "state": "active", "source": "manual",
            "scheduler_type": "", "pid_identities": [identity]}


def test_unbound_wire_pid_is_accepted_only_with_actual_process_generation(monkeypatch):
    pid, ticks, _ = self_identity()
    calls = []
    record = common_record(pid, {"pid": pid, "start_ticks": 0, "boot_id": ""})
    def api(path):
        calls.append(path)
        return record
    monkeypatch.setattr(upgrade_guest, "api", api)
    upgrade_guest._control_job_identity(7, pid, ticks)
    assert calls == ["/joblens/v2/jobs/7"]


@pytest.mark.parametrize("wire", ["integer", "string"])
def test_bound_wire_pid_requires_exact_same_proc_ticks_and_boot(monkeypatch, wire):
    pid, ticks, boot = self_identity()
    record = common_record(pid, {"pid": pid, "start_ticks": ticks if wire == "integer" else str(ticks),
                                 "boot_id": boot})
    monkeypatch.setattr(upgrade_guest, "api", lambda path: record)
    upgrade_guest._control_job_identity(7, pid, ticks)


@pytest.mark.parametrize("change", ["wrong_pid", "zero_pid", "duplicate_pid", "extra_pid", "bad_ticks",
                                     "wrong_boot", "partial_ticks", "partial_boot", "missing_ticks",
                                     "missing_boot", "string_pid", "bool_pid", "missing_rows",
                                     "wrong_job", "closing", "not_common"])
def test_unbound_wire_placeholder_rejects_conflicts(monkeypatch, change):
    pid, ticks, boot = self_identity()
    identity = {"pid": pid, "start_ticks": 0, "boot_id": ""}
    record = common_record(pid, identity)
    if change == "wrong_pid": identity["pid"] = pid + 1
    elif change == "zero_pid": identity["pid"] = 0
    elif change == "duplicate_pid": record["pid_identities"].append(dict(identity))
    elif change == "extra_pid": record["pid_identities"].append({"pid": pid + 1, "start_ticks": 0, "boot_id": ""})
    elif change == "bad_ticks": identity.update(start_ticks=ticks + 1, boot_id=boot)
    elif change == "wrong_boot": identity.update(start_ticks=ticks, boot_id="wrong-boot")
    elif change == "partial_ticks": identity.update(start_ticks=ticks, boot_id="")
    elif change == "partial_boot": identity.update(start_ticks=0, boot_id=boot)
    elif change == "missing_ticks": del identity["start_ticks"]
    elif change == "missing_boot": del identity["boot_id"]
    elif change == "string_pid": identity["pid"] = str(pid)
    elif change == "bool_pid": identity["pid"] = True
    elif change == "missing_rows": record["pid_identities"] = []
    elif change == "wrong_job": record["JobID"] = "8"
    elif change == "closing": record["state"] = "closing"
    elif change == "not_common": record.update(source="condor", scheduler_type="condor")
    monkeypatch.setattr(upgrade_guest, "api", lambda path: record)
    with pytest.raises(ValueError):
        upgrade_guest._control_job_identity(7, pid, ticks)


@pytest.mark.parametrize("wire", ["unbound", "bound"])
def test_process_generation_is_checked_again_after_rpc(monkeypatch, wire):
    pid, ticks, boot = self_identity()
    identity = {"pid": pid, "start_ticks": 0 if wire == "unbound" else ticks,
                "boot_id": "" if wire == "unbound" else boot}
    checks = iter([True, False])
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda actual_pid, actual_ticks: next(checks))
    monkeypatch.setattr(upgrade_guest, "api", lambda path: common_record(pid, identity))
    with pytest.raises(ValueError, match="generation"):
        upgrade_guest._control_job_identity(7, pid, ticks)


def test_control_checks_proc_before_and_after_get_for_both_wire_forms(monkeypatch):
    pid, ticks, boot = self_identity()
    events = []
    def live(actual_pid, actual_ticks):
        assert (actual_pid, actual_ticks) == (pid, ticks)
        events.append("proc")
        return True
    monkeypatch.setattr(upgrade_guest, "identity_is_live", live)
    for identity in ({"pid": pid, "start_ticks": 0, "boot_id": ""},
                     {"pid": pid, "start_ticks": ticks, "boot_id": boot}):
        events.clear()
        def api(path):
            events.append("rpc")
            return common_record(pid, identity)
        monkeypatch.setattr(upgrade_guest, "api", api)
        upgrade_guest._control_job_identity(7, pid, ticks)
        assert events == ["proc", "rpc", "proc"]


@pytest.mark.parametrize("wire", ["unbound", "bound"])
def test_control_rejects_unreadable_proc(monkeypatch, wire):
    pid, ticks, boot = self_identity()
    identity = {"pid": pid, "start_ticks": 0 if wire == "unbound" else ticks,
                "boot_id": "" if wire == "unbound" else boot}
    monkeypatch.setattr(upgrade_guest, "api", lambda path: common_record(pid, identity))
    monkeypatch.setattr(upgrade_guest, "identity_is_live", lambda *args: False)
    with pytest.raises(ValueError, match="generation"):
        upgrade_guest._control_job_identity(7, pid, ticks)


def test_unbound_placeholder_rejects_wrong_proc_start_ticks(monkeypatch):
    pid, ticks, _ = self_identity()
    record = common_record(pid, {"pid": pid, "start_ticks": 0, "boot_id": ""})
    monkeypatch.setattr(upgrade_guest, "api", lambda path: record)
    with pytest.raises(ValueError, match="generation not live"):
        upgrade_guest._control_job_identity(7, pid, ticks + 1)


def test_default_raw_missing_parent_reports_fixed_marker_and_still_fails(tmp_path, monkeypatch, capsys):
    config = tmp_path / "config.yaml"
    config.write_text("original")
    monkeypatch.setattr(upgrade_guest, "CONFIG", config)
    monkeypatch.setattr(upgrade_guest, "OUTPUT", tmp_path / "missing/output.log")
    monkeypatch.setattr(upgrade_guest, "rpm_content", lambda *args: b"original")
    monkeypatch.setattr(upgrade_guest, "ready_service", lambda: None)
    monkeypatch.setattr(upgrade_guest, "wait_current_ready", lambda: None)
    monkeypatch.setattr(upgrade_guest, "verify_trigger_ready", lambda: None)
    monkeypatch.setattr(upgrade_guest, "verify_running_elf", lambda *args: None)
    with pytest.raises(ValueError):
        upgrade_guest.inspect_default_raw("candidate.rpm")
    assert "default_filewriter_parent_missing=true" in capsys.readouterr().out


def test_guest_failure_preserves_fixed_default_marker_without_raw_stdout_or_stderr(monkeypatch, capsys):
    import importlib.util
    from types import SimpleNamespace
    path = Path(__file__).resolve().parents[1] / "test_cases/test_upgrade_rollback_flow.py"
    spec = importlib.util.spec_from_file_location("m5_r3_guest_case", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    class Client:
        def sudo(self, *args, **kwargs):
            return SimpleNamespace(exited=1, stdout="untrusted-data\ndefault_filewriter_parent_missing=true\n",
                                   stderr="unsafe-stderr")
    with pytest.raises(RuntimeError):
        module.guest(Client(), "inspect-default-raw", "candidate.rpm")
    output = capsys.readouterr().out
    assert "default_filewriter_parent_missing=true" in output
    assert "untrusted-data" not in output and "unsafe-stderr" not in output


def test_guest_failure_rejects_default_marker_from_other_actions(capsys):
    import importlib.util
    from types import SimpleNamespace
    path = Path(__file__).resolve().parents[1] / "test_cases/test_upgrade_rollback_flow.py"
    spec = importlib.util.spec_from_file_location("m5_r3_guest_case_other", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    class Client:
        def sudo(self, *args, **kwargs):
            return SimpleNamespace(exited=1, stdout="default_filewriter_parent_missing=true\n", stderr="")
    with pytest.raises(RuntimeError):
        module.guest(Client(), "upgrade-flow", "candidate.rpm")
    assert "default_filewriter_parent_missing=true" not in capsys.readouterr().out


def test_default_missing_parent_marker_survives_real_case_and_report_publish(gate_setup, monkeypatch):
    import importlib.util
    import run_preset
    import yaml
    from types import SimpleNamespace
    from test_m5_upgrade_runner import upgrade_config
    preset, reports, _ = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = ["test_cases/test_sample.py::test_work"]
    preset.write_text(yaml.safe_dump(data))
    (preset.parent / "test_cases/test_sample.py").write_text("def test_work(): assert False\n")
    path = Path(__file__).resolve().parents[1] / "test_cases/test_upgrade_rollback_flow.py"
    spec = importlib.util.spec_from_file_location("m5_r3_marker_case", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    actions = []
    class Client:
        def __init__(self, host):
            self.host = host
        def sudo(self, command, **kwargs):
            actions.append((self.host, command))
            if "inspect-default-raw" in command:
                return SimpleNamespace(exited=1, stdout="default_filewriter_parent_missing=true\n", stderr="")
            return SimpleNamespace(exited=0, stdout="", stderr="")
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / "baseline.rpm")
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "refresh_upgrade_redaction", lambda environment: environment)
    previous = run_preset._run_bounded_group
    def boundary(args, **kwargs):
        if "pytest" not in args:
            return previous(args, **kwargs)
        from contextlib import redirect_stdout
        child = kwargs["env"]
        for name in ("JOBLENS_UPGRADE_CANDIDATE", "JOBLENS_UPGRADE_BASELINE",
                     "JOBLENS_UPGRADE_CANDIDATE_SHA256", "JOBLENS_UPGRADE_BASELINE_SHA256",
                     "JOBLENS_UPGRADE_BASELINE_TAG"):
            monkeypatch.setenv(name, child[name])
        with redirect_stdout(kwargs["stdout"]):
            with pytest.raises(AssertionError):
                module.test_preserves_legacy_store_and_rolls_back(Client("controller"), Client("worker"))
        Path(child["JOBLENS_TEST_CLEANUP_STATUS"]).write_text("clean\n")
        return 1
    monkeypatch.setattr(run_preset, "_run_bounded_group", boundary)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    text = (reports / "fixture/pytest.log").read_text()
    assert "default_filewriter_parent_missing=true" in text
    assert "prepared_default_result=PASS" in text and "upgrade_result=PASS" in text
    assert any(host == "worker" and "upgrade-flow" in command for host, command in actions)
