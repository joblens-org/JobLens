"""Offline regressions for the upgrade gate's input and VM isolation boundaries."""

import json
import hashlib
import os
import shlex
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

import run_preset
from test_gate_runner import gate_setup  # noqa: F401


BASELINE_NAME = "joblens-0.3.7-el9.x86_64.rpm"
BASELINE_SHA = "2dd5fa823153ea9b4fffd995de3cdc421cad3357645ca6adbf3a7db6169857a4"


def upgrade_config():
    return {"mode": "upgrade", "baseline_tag": "ver-0.3.7",
            "baseline_rpm": BASELINE_NAME, "baseline_sha256": BASELINE_SHA}


@pytest.mark.parametrize("version", ["037", "038"])
def test_real_provisioning_verifies_each_package_at_the_guest_path(monkeypatch, version):
    root = Path(__file__).resolve().parents[1]
    data = yaml.safe_load((root / f"presets/alm9-upgrade-{version}.yaml").read_text())
    state = {"baseline_config": data["joblens"], "rpm_sha256": "a" * 64}
    rpm = root / "rpms/joblens-0.4.0-el9.x86_64.rpm"
    calls = []
    def ssh(args, **kwargs):
        assert args[:2] == ["vagrant", "ssh"] and args[3] == "-c"
        calls.append((args[2], shlex.split(args[4])))
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    run_preset.provision_upgrade_guests(state, rpm)
    old = data["joblens"]["baseline_rpm"]
    assert calls == [
        ("controller", ["sudo", "python3", "/vagrant/upgrade_guest.py", "verify-package",
                        "/vagrant/rpms/" + rpm.name, "a" * 64]),
        ("worker", ["sudo", "python3", "/vagrant/upgrade_guest.py", "verify-package",
                    "/vagrant/rpms/baseline/" + old, data["joblens"]["baseline_sha256"]]),
        ("worker", ["sudo", "python3", "/vagrant/upgrade_guest.py", "verify-package",
                    "/vagrant/rpms/" + rpm.name, "a" * 64]),
    ]


@pytest.mark.parametrize("version", ["037", "038"])
def test_provisioning_and_guest_byte_validation_share_baseline_location(tmp_path, monkeypatch, version):
    """Run host provisioning and the actual verify-package CLI across a filesystem boundary."""
    root = Path(__file__).resolve().parents[1]
    data = yaml.safe_load((root / f"presets/alm9-upgrade-{version}.yaml").read_text())
    old = tmp_path / "rpms/baseline" / data["joblens"]["baseline_rpm"]
    old.parent.mkdir(parents=True)
    old.write_bytes(b"old release fixture")
    candidate = tmp_path / "rpms/joblens-candidate.rpm"
    candidate.write_bytes(b"candidate fixture")
    config = dict(data["joblens"], baseline_sha256=hashlib.sha256(old.read_bytes()).hexdigest())
    state = {"baseline_config": config, "rpm_sha256": hashlib.sha256(candidate.read_bytes()).hexdigest()}
    original = subprocess.run
    calls = []
    def guest_boundary(args, **kwargs):
        assert args[:2] == ["vagrant", "ssh"]
        node, command = args[2], shlex.split(args[4])
        assert command[:4] == ["sudo", "python3", "/vagrant/upgrade_guest.py", "verify-package"]
        guest_package = command[4]
        calls.append((node, guest_package))
        local = tmp_path / Path(guest_package).relative_to("/vagrant")
        return original([sys.executable, str(root / "upgrade_guest.py"), "verify-package",
                         str(local), command[5]], capture_output=True, text=True, timeout=10)
    monkeypatch.setattr(run_preset.subprocess, "run", guest_boundary)
    run_preset.provision_upgrade_guests(state, candidate)
    assert calls[1] == ("worker", f"/vagrant/rpms/baseline/{old.name}")
    old.write_bytes(b"modified in transfer")
    with pytest.raises(subprocess.CalledProcessError):
        run_preset.provision_upgrade_guests(state, candidate)


@pytest.mark.parametrize("change", [
    {"mode": "other"},
    {"baseline_tag": "ver-0.3.8"},
    {"baseline_rpm": "../" + BASELINE_NAME},
    {"baseline_sha256": "a" * 63},
    {"baseline_tag": "ver-0.3.7/../../latest"},
])
def test_upgrade_schema_rejects_unapproved_or_unsafe_release(tmp_path, change):
    source = Path(__file__).resolve().parents[1] / "presets/alm9-default.yaml"
    data = yaml.safe_load(source.read_text())
    data["joblens"].update(upgrade_config())
    data["joblens"].update(change)
    path = tmp_path / "preset.yaml"
    path.write_text(yaml.safe_dump(data))
    assert not run_preset.validate_preset(path)


def test_corrupt_existing_baseline_fails_before_any_vm_or_pytest(gate_setup):
    preset, reports, commands = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    preset.write_text(yaml.safe_dump(data))
    baseline = preset.parent / "rpms/baseline" / BASELINE_NAME
    baseline.parent.mkdir()
    baseline.write_bytes(b"not the approved release")
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert json.loads((reports / "fixture/verdict.json").read_text())["result"] == "FAIL"
    assert not any(args[:2] == ["vagrant", "up"] or "pytest" in args
                   for args, _, _ in commands)


@pytest.mark.parametrize("option", ["ordinary", "skip-up", "skip-destroy", "keep"])
def test_upgrade_refuses_non_disposable_or_non_gate_execution(gate_setup, monkeypatch, option):
    preset, _, commands = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    preset.write_text(yaml.safe_dump(data))
    if option == "keep":
        monkeypatch.setenv("KEEP_VMS", "1")
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=option != "ordinary", report_dir=preset.parent / "reports",
                              skip_vagrant_up=option == "skip-up",
                              skip_vagrant_destroy=option == "skip-destroy")
    assert not any(args[:2] == ["vagrant", "up"] or "pytest" in args
                   for args, _, _ in commands)


def test_guest_refuses_corrupt_release_before_install(tmp_path):
    package = tmp_path / "old.rpm"
    package.write_bytes(b"corrupt")
    marker = tmp_path / "dnf-called"
    bindir = tmp_path / "bin"
    bindir.mkdir()
    dnf = bindir / "dnf"
    dnf.write_text(f"#!/bin/sh\ntouch {marker}\n")
    dnf.chmod(0o755)
    script = Path(__file__).resolve().parents[1] / "upgrade_guest.py"
    result = subprocess.run([sys.executable, str(script), "install-old", str(package), BASELINE_SHA, "ver-0.3.7"],
                            env=dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}"),
                            capture_output=True, text=True, timeout=10)
    assert result.returncode != 0
    assert "SHA256" in result.stderr
    assert not marker.exists()


def test_upgrade_runner_uses_distinct_guest_path_not_install_deploy(gate_setup, monkeypatch):
    preset, reports, commands = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    preset.write_text(yaml.safe_dump(data))
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / BASELINE_NAME)
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None, raising=False)
    calls = []
    def provision(state, rpm):
        calls.append((state, rpm))
        state["redaction_env"] = dict(os.environ)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests", provision, raising=False)
    monkeypatch.setattr(run_preset, "refresh_upgrade_redaction", lambda environment: environment, raising=False)
    monkeypatch.setattr(run_preset, "guest_upgrade_identity", lambda name: (
        "joblens-0:1-1.x86_64", "5.14.0.el9.x86_64"), raising=False)
    monkeypatch.setattr(run_preset, "_deploy_with_guest_redaction", lambda *a: pytest.fail("ordinary deploy used"))
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert calls
    assert json.loads((reports / "fixture/verdict.json").read_text())["result"] == "PASS"


def test_ordinary_glob_keeps_install_profiles_without_upgrade(tmp_path, monkeypatch):
    presets = tmp_path / "presets"
    presets.mkdir()
    for name, config in (("alm9-default", {}), ("alm9-custom", {}),
                         ("alm9-upgrade-037", upgrade_config())):
        (presets / f"{name}.yaml").write_text(yaml.safe_dump({"name": name, "joblens": config}))
    monkeypatch.setattr(run_preset, "PRESETS_DIR", presets)
    seen = []
    monkeypatch.setattr(run_preset, "run_preset", lambda name, **kwargs: seen.append(name))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "alm9-*"])
    run_preset.main()
    assert seen == ["alm9-custom", "alm9-default"]


def test_independent_default_failure_does_not_prevent_upgrade_flow(monkeypatch):
    import upgrade_guest
    events = []
    def failed_default():
        raise RuntimeError("default filewriter output parent missing")
    errors = upgrade_guest.run_independent_flows(failed_default, lambda: events.append("upgrade"))
    assert errors and events == ["upgrade"]


def test_package_transition_masks_services_until_configuration_is_ready(monkeypatch):
    import upgrade_guest
    calls = []
    monkeypatch.setattr(upgrade_guest, "service", lambda action, *units: calls.append((action, units)))
    monkeypatch.setattr(upgrade_guest, "run", lambda *args, **kwargs: calls.append(("exec", args)))
    upgrade_guest.install_transition("downgrade", "/fixture/old.rpm")
    assert [step[0] for step in calls] == ["mask", "exec", "unmask"]
    assert calls[0][1] == ("joblens.service", "joblens-trigger.service")
    assert calls[1][1] == ("dnf", "downgrade", "-y", "/fixture/old.rpm")


def test_upgrade_token_is_initialized_privately_before_pytest(tmp_path, monkeypatch):
    import upgrade_guest
    target = tmp_path / "secrets.env"
    upgrade_guest.ensure_test_token(target)
    content = target.read_text()
    assert target.stat().st_mode & 0o777 == 0o600
    assert len(content.splitlines()[0].split("=", 1)[1]) == 48
    original = target.read_bytes()
    upgrade_guest.ensure_test_token(target)
    assert target.read_bytes() == original


def test_future_matching_version_uses_preset_digest_not_python_allowlist(tmp_path):
    source = Path(__file__).resolve().parents[1] / "presets/alm9-default.yaml"
    data = yaml.safe_load(source.read_text())
    data["joblens"].update({"mode": "upgrade", "baseline_tag": "ver-2.3.4",
                            "baseline_rpm": "joblens-2.3.4-el9.x86_64.rpm",
                            "baseline_sha256": "a" * 64})
    path = tmp_path / "preset.yaml"
    path.write_text(yaml.safe_dump(data))
    assert run_preset.validate_preset(path)


def test_raw_install_accepts_packaged_parent_without_preparing_it(tmp_path, monkeypatch):
    import upgrade_guest
    parent = tmp_path / "packaged-log"
    parent.mkdir()
    output = parent / "output.log"
    output.write_text("sample")
    config = tmp_path / "config.yaml"
    config.write_text("package config")
    monkeypatch.setattr(upgrade_guest, "CONFIG", config)
    monkeypatch.setattr(upgrade_guest, "OUTPUT", output)
    monkeypatch.setattr(upgrade_guest, "rpm_content", lambda *args: b"package config")
    monkeypatch.setattr(upgrade_guest, "ready_service", lambda: None)
    monkeypatch.setattr(upgrade_guest, "wait_current_ready", lambda: None)
    monkeypatch.setattr(upgrade_guest, "verify_trigger_ready", lambda: None)
    monkeypatch.setattr(upgrade_guest, "verify_running_elf", lambda *args: None)
    monkeypatch.setattr(upgrade_guest, "writer_status", lambda: {"writers": [{"name": "file_writer"}]})
    checked = []
    monkeypatch.setattr(upgrade_guest, "default_flow", lambda *args: checked.append(True))
    upgrade_guest.inspect_default_raw("candidate")
    assert checked == [True]


def test_guest_verifies_process_identity_from_completed_process(monkeypatch, capsys):
    import upgrade_guest
    monkeypatch.setattr(upgrade_guest, "rpm_content", lambda *args: Path("/proc/self/exe").read_bytes())
    def execute(*args, **kwargs):
        return subprocess.CompletedProcess(args, 0, stdout=f"{os.getpid()}\n".encode(), stderr=b"")
    monkeypatch.setattr(upgrade_guest, "run", execute)
    upgrade_guest.verify_running_elf("candidate")
    assert "elf_sha256=" in capsys.readouterr().out


def test_independent_candidate_install_failure_does_not_block_worker(monkeypatch):
    import upgrade_guest
    calls = []
    errors = upgrade_guest.run_independent_flows(
        lambda: (_ for _ in ()).throw(RuntimeError("candidate install failed")),
        lambda: calls.append("worker"))
    assert errors == ["default"] and calls == ["worker"]


def test_leveldb_compares_nonwatermark_counter_bytes():
    import upgrade_guest
    before = {"counts": {"j:": 1, "h:": 1, "c:": 2},
              "digests": {"j:": "j", "h:": "h", "c:": "old"},
              "other_counters_digest": "old-other"}
    after = {"counts": dict(before["counts"]),
             "digests": {"j:": "j", "h:": "h", "c:": "new"},
             "other_counters_digest": "changed-other"}
    assert not upgrade_guest.same_rows(before, after, include_counter=False)


@pytest.mark.parametrize("unavailable", [None, {}, [{"name": "condor"}], [{"started": True}]])
def test_deprecated_types_negative_rejects_missing_status_evidence(unavailable):
    import upgrade_guest
    status = {"configured_adapters": [], "auto_discovery_types": [], "sources": unavailable}
    assert not upgrade_guest.maintenance_disabled(status)


def test_deprecated_types_negative_accepts_explicit_empty_sources():
    import upgrade_guest
    assert not upgrade_guest.maintenance_disabled({"configured_adapters": [], "auto_discovery_types": [], "sources": []})
    assert upgrade_guest.maintenance_disabled({"configured_adapters": [], "auto_discovery_types": [],
                                               "sources": {"state": "not_configured"}})
    # Disabled wiring does not publish a status provider at all.
    assert upgrade_guest.maintenance_disabled({"sources": {"state": "not_configured"}})


def test_historical_nevra_must_match_tag(monkeypatch):
    import upgrade_guest
    monkeypatch.setattr(upgrade_guest, "run", lambda *args, **kwargs:
                        subprocess.CompletedProcess(args, 0, stdout=b"joblens-0.3.8-1.el9.x86_64", stderr=b""))
    upgrade_guest.legacy_package_identity("package", "ver-0.3.8")
    with pytest.raises(ValueError, match="NEVRA"):
        upgrade_guest.legacy_package_identity("package", "ver-0.3.7")


def test_raw_default_requires_registered_writer_not_eager_file_creation(tmp_path, monkeypatch):
    import upgrade_guest
    config = tmp_path / "config"
    config.write_bytes(b"package")
    monkeypatch.setattr(upgrade_guest, "CONFIG", config)
    monkeypatch.setattr(upgrade_guest, "OUTPUT", tmp_path / "not-yet-created.log")
    monkeypatch.setattr(upgrade_guest, "rpm_content", lambda *args: b"package")
    monkeypatch.setattr(upgrade_guest, "ready_service", lambda: None)
    monkeypatch.setattr(upgrade_guest, "wait_current_ready", lambda: None)
    monkeypatch.setattr(upgrade_guest, "verify_trigger_ready", lambda: None)
    monkeypatch.setattr(upgrade_guest, "verify_running_elf", lambda *args: None)
    monkeypatch.setattr(upgrade_guest, "writer_status", lambda: {"writers": [{"name": "file_writer"}]}, raising=False)
    calls = []
    monkeypatch.setattr(upgrade_guest, "default_flow", lambda *args: calls.append("samples"))
    upgrade_guest.inspect_default_raw("candidate")
    assert calls == ["samples"]


def test_baseline_download_is_fixed_url_and_rejects_bad_download(tmp_path, monkeypatch):
    import io
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", tmp_path)
    calls = []
    def fetch(url, **kwargs):
        calls.append(url)
        return io.BytesIO(b"bad package")
    monkeypatch.setattr(run_preset.urllib.request, "urlopen", fetch)
    with pytest.raises(ValueError, match="SHA256"):
        run_preset.prepare_baseline(upgrade_config())
    assert calls == ["https://github.com/joblens-org/JobLens/releases/download/ver-0.3.7/" + BASELINE_NAME]
    assert not (tmp_path / "rpms/baseline" / BASELINE_NAME).exists()


def test_baseline_download_streams_verified_bytes_and_reuses_cache(tmp_path, monkeypatch):
    import hashlib
    import io
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", tmp_path)
    content = b"verified fixture"
    config = upgrade_config()
    config["baseline_sha256"] = hashlib.sha256(content).hexdigest()
    calls = []
    def fetch(url, **kwargs):
        calls.append(url)
        return io.BytesIO(content)
    monkeypatch.setattr(run_preset.urllib.request, "urlopen", fetch)
    result = run_preset.prepare_baseline(config)
    assert result.read_bytes() == content
    assert run_preset.prepare_baseline(config) == result
    assert len(calls) == 1


def test_candidate_kernel_and_nevra_remain_available_when_pytest_is_red(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    preset.write_text(yaml.safe_dump(data))
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / BASELINE_NAME)
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "refresh_upgrade_redaction", lambda environment: environment, raising=False)
    monkeypatch.setattr(run_preset, "guest_upgrade_identity", lambda name: (
        "joblens-0:1-1.x86_64", "5.14.0.el9.x86_64"))
    (preset.parent / "test_cases/test_sample.py").write_text(
        'def test_work():\n    assert False, "raw default install failed"\n')
    data["tests"]["required_cases"] = ["test_cases/test_sample.py::test_work"]
    preset.write_text(yaml.safe_dump(data))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    result = json.loads((reports / "fixture/verdict.json").read_text())
    assert result["result"] == "FAIL"
    assert result["installed_nevra"] == "joblens-0:1-1.x86_64"
    assert result["worker_kernel"] == "5.14.0.el9.x86_64"


def test_upgrade_guest_secrets_created_during_test_are_redacted(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(upgrade_config())
    data["tests"]["required_cases"] = ["test_cases/test_sample.py::test_work"]
    preset.write_text(yaml.safe_dump(data))
    token = "c2f84b90" * 6
    (preset.parent / "test_cases/test_sample.py").write_text(f'def test_work():\n    print("{token}")\n')
    monkeypatch.setattr(run_preset, "prepare_baseline", lambda config: preset.parent / BASELINE_NAME)
    monkeypatch.setattr(run_preset, "verify_upgrade_candidate", lambda rpm: None)
    monkeypatch.setattr(run_preset, "provision_upgrade_guests",
                        lambda state, rpm: state.update(redaction_env=dict(os.environ)))
    monkeypatch.setattr(run_preset, "guest_upgrade_identity", lambda name: (
        "joblens-0:1-1.x86_64", "5.14.0.el9.x86_64"))
    monkeypatch.setattr(run_preset, "refresh_upgrade_redaction", lambda environment:
                        dict(environment, JOBLENS_GUEST_SECRET_0=token), raising=False)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    text = (reports / "fixture/pytest.log").read_text()
    assert token not in text and "[REDACTED]" in text


def test_candidate_object_manifest_matches_real_cmake_naming(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    integration = root / "tests/integration"
    integration.mkdir(parents=True)
    ebpf = root / "src/ebpf"
    ebpf.mkdir(parents=True)
    for name in ("alpha.bpf.c", "beta.bpf.c"):
        (ebpf / name).touch()
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", integration)
    def execute(args, **kwargs):
        if args[0] == "rpm":
            return subprocess.CompletedProcess(args, 0, stdout="/usr/lib/joblens/bpf_obj/alpha.bpf.o\n"
                                             "/usr/lib/joblens/bpf_obj/beta.bpf.o\n", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
    monkeypatch.setattr(run_preset.subprocess, "run", execute)
    run_preset.verify_upgrade_candidate(root / "candidate.rpm")
    (ebpf / "third.bpf.c").touch()
    with pytest.raises(ValueError, match="BPF object set"):
        run_preset.verify_upgrade_candidate(root / "candidate.rpm")


def test_guest_package_extraction_consumes_real_rpm_without_closed_pipe(tmp_path, monkeypatch):
    import upgrade_guest
    archive = tmp_path / "archive"
    archive.write_bytes(b"archive bytes")
    monkeypatch.setattr(upgrade_guest, "subprocess", subprocess)
    real_popen = subprocess.Popen
    real_run = subprocess.run
    def popen(args, **kwargs):
        return real_popen(["cat", str(archive)], **kwargs)
    def execute(args, **kwargs):
        return real_run(["cat"], **kwargs)
    monkeypatch.setattr(upgrade_guest.subprocess, "Popen", popen)
    monkeypatch.setattr(upgrade_guest.subprocess, "run", execute)
    assert upgrade_guest.rpm_content("candidate", "/etc/JobLens/config.yaml") == b"archive bytes"
