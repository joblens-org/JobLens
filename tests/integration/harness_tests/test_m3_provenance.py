"""Offline checks of the strict gate's candidate artifact boundary."""

import hashlib
import json
import os
import subprocess
from pathlib import Path

import pytest
import yaml

import run_preset


CASE = "test_cases/test_candidate.py::test_candidate"


@pytest.fixture
def candidate_gate(tmp_path, monkeypatch):
    cases = tmp_path / "test_cases"
    cases.mkdir()
    (cases / "test_candidate.py").write_text("def test_candidate(): pass\n")
    rpms = tmp_path / "rpms"
    rpms.mkdir()
    rpm = rpms / "joblens-1.2-1.x86_64.rpm"
    rpm.write_bytes(b"candidate package")
    preset = tmp_path / "candidate.yaml"
    preset.write_text(yaml.safe_dump({
        "name": "candidate", "joblens": {"rpm_path": "rpms/joblens-[0-9]*.rpm"},
        "tests": {"required_cases": [CASE]},
    }))
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", tmp_path)
    monkeypatch.setattr(run_preset, "find_presets", lambda **kwargs: [preset])
    monkeypatch.setenv("JOBLENS_GATE_CANDIDATE_SHA", "a" * 40)
    monkeypatch.setenv("JOBLENS_GATE_RPM_SHA256", hashlib.sha256(rpm.read_bytes()).hexdigest())
    monkeypatch.delenv("DRY_RUN", raising=False)
    monkeypatch.delenv("KEEP_VMS", raising=False)
    entered = []
    monkeypatch.setattr(run_preset, "_run_preset_body", lambda *args: entered.append(True))
    return tmp_path, rpm, entered


@pytest.mark.parametrize("missing", ["JOBLENS_GATE_CANDIDATE_SHA", "JOBLENS_GATE_RPM_SHA256"])
def test_missing_candidate_identity_fails_before_vm(candidate_gate, monkeypatch, missing):
    root, _, entered = candidate_gate
    monkeypatch.delenv(missing)
    with pytest.raises(SystemExit):
        run_preset.run_preset("candidate", gate=True, report_dir=root / "reports")
    assert not entered
    assert json.loads((root / "reports/candidate/verdict.json").read_text())["result"] == "FAIL"


def test_wrong_package_digest_fails_before_vm(candidate_gate):
    root, rpm, entered = candidate_gate
    rpm.write_bytes(b"different package")
    with pytest.raises(SystemExit):
        run_preset.run_preset("candidate", gate=True, report_dir=root / "reports")
    assert not entered


def test_multiple_candidate_packages_fail_before_vm(candidate_gate):
    root, _, entered = candidate_gate
    (root / "rpms/joblens-2.0-1.x86_64.rpm").write_bytes(b"old package")
    with pytest.raises(SystemExit):
        run_preset.run_preset("candidate", gate=True, report_dir=root / "reports")
    assert not entered


def test_extra_candidate_symlink_cannot_bypass_unique_package_rule(candidate_gate):
    root, rpm, entered = candidate_gate
    preset = root / "candidate.yaml"
    preset.write_text(yaml.safe_dump({"joblens": {"rpm_path": "rpms/joblens-1.2-1.x86_64.rpm"},
                                      "tests": {"required_cases": [CASE]}}))
    (root / "rpms/joblens-9.0-1.x86_64.rpm").symlink_to(rpm)
    with pytest.raises(SystemExit):
        run_preset.run_preset("candidate", gate=True, report_dir=root / "reports")
    assert not entered


def test_guest_token_enters_child_environment_without_being_printed(monkeypatch, capsys):
    token = "e" * 48
    seen = []

    def ssh(args, **kwargs):
        seen.append(args)
        return subprocess.CompletedProcess(args, 0, stdout=token + "\n", stderr="")

    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    env = run_preset.pytest_child_environment()
    assert env["JOBLENS_TRIGGER_TOKEN"] == token
    assert all(token not in str(arg) for arg in seen[0])
    assert token not in capsys.readouterr().out + capsys.readouterr().err


@pytest.mark.parametrize("reply", ["", "malformed", "a" * 48 + "\n" + "b" * 48])
def test_guest_token_read_rejects_missing_or_ambiguous_values(monkeypatch, reply):
    monkeypatch.setattr(run_preset.subprocess, "run", lambda args, **kwargs:
                        subprocess.CompletedProcess(args, 0, stdout=reply, stderr=""))
    with pytest.raises(ValueError):
        run_preset.pytest_child_environment()


def test_workflow_build_exports_sha_and_exact_candidate_digest(tmp_path):
    workflow = yaml.safe_load((Path(__file__).resolve().parents[3] /
                               ".github/workflows/integration-test.yml").read_text())
    build = next(step for step in workflow["jobs"]["integration-test"]["steps"]
                 if step.get("name", "").startswith("构建统一 RPM"))
    rpms = tmp_path / "tests/integration/rpms"
    rpms.mkdir(parents=True)
    rpm = rpms / "joblens-1.0-1.x86_64.rpm"
    rpm.write_bytes(b"build fixture")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for name, script in {"docker": "exit 0", "rpm": "exit 0", "git": "printf '%s\\n' '" + "a" * 40 + "'"}.items():
        exe = bindir / name
        exe.write_text("#!/bin/sh\n" + script + "\n")
        exe.chmod(0o755)
    envfile = tmp_path / "github-env"
    envfile.touch()
    env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}", GITHUB_ENV=str(envfile))
    result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", build["run"]],
                            cwd=tmp_path, env=env, capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stdout + result.stderr
    values = dict(line.split("=", 1) for line in envfile.read_text().splitlines())
    assert values["JOBLENS_GATE_CANDIDATE_SHA"] == "a" * 40
    assert values["JOBLENS_GATE_RPM_SHA256"] == hashlib.sha256(b"build fixture").hexdigest()


def test_guest_deploy_refuses_install_when_synced_rpm_digest_changes(tmp_path):
    """Run the real deploy script up to the pre-install package boundary."""
    rpm = tmp_path / "joblens.rpm"
    rpm.write_bytes(b"candidate")
    config = tmp_path / "config"
    config.write_text("fixture")
    marker = tmp_path / "dnf-called"
    bindir = tmp_path / "bin"
    bindir.mkdir()
    dnf = bindir / "dnf"
    dnf.write_text(f"#!/bin/sh\ntouch {marker}\n")
    dnf.chmod(0o755)
    deploy = Path(__file__).resolve().parents[1] / "provisioning/joblens/deploy.sh"
    script = deploy.read_text().replace('if [ "$EUID" -ne 0 ]; then', 'if false; then')
    result = subprocess.run(["bash", "-c", script, "deploy", f"--rpm-path={rpm}",
                             f"--core-config={config}", f"--trigger-config={config}",
                             "--expected-sha256=" + "a" * 64],
                            env=dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}"),
                            capture_output=True, text=True, timeout=10)
    assert result.returncode != 0
    assert "SHA256" in result.stderr
    assert not marker.exists()


def test_guest_deploy_rejects_installed_nevra_different_from_candidate(tmp_path):
    rpm = tmp_path / "joblens.rpm"
    rpm.write_bytes(b"candidate")
    config = tmp_path / "config"
    config.write_text("fixture")
    marker = tmp_path / "dnf-called"
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for name, body in {
        "dnf": f"touch {marker}\n",
        "rpm": "case \"$*\" in\n *'%{NAME}-%{EPOCHNUM}'*joblens.rpm*) echo 'joblens-0:1-1.x86_64';;\n"
               " *'%{NAME}-%{EPOCHNUM}'*) echo 'joblens-0:2-1.x86_64';;\n *) echo joblens;;\nesac\n",
    }.items():
        path = bindir / name
        path.write_text("#!/bin/sh\n" + body)
        path.chmod(0o755)
    deploy = Path(__file__).resolve().parents[1] / "provisioning/joblens/deploy.sh"
    script = deploy.read_text().replace('if [ "$EUID" -ne 0 ]; then', 'if false; then')
    result = subprocess.run(["bash", "-c", script, "deploy", f"--rpm-path={rpm}",
                             f"--core-config={config}", f"--trigger-config={config}",
                             "--expected-sha256=" + hashlib.sha256(b"candidate").hexdigest()],
                            env=dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}"),
                            capture_output=True, text=True, timeout=10)
    assert marker.exists()
    assert result.returncode != 0
    assert "NEVRA" in result.stderr


def test_publish_gate_artifacts_with_guest_token_redacted(candidate_gate, monkeypatch):
    root, _, _ = candidate_gate
    token = "f" * 48
    monkeypatch.setattr(run_preset, "_write_ssh_config", lambda path: path / "ssh_config")
    monkeypatch.setattr(run_preset, "pytest_child_environment", lambda: {"JOBLENS_TRIGGER_TOKEN": token})
    def run(args, **kwargs):
        kwargs["stdout"].write("credential was " + token)
        Path(kwargs["env"]["JOBLENS_TEST_CLEANUP_STATUS"]).write_text("clean\n")
        junit = Path(next(x.split("=", 1)[1] for x in args if x.startswith("--junitxml=")))
        junit.write_text('<testsuite tests="1"><testcase classname="test_cases.test_candidate" '
                         'name="test_candidate"/></testsuite>')
        return 0
    monkeypatch.setattr(run_preset, "_run_bounded_group", run)
    destination = root / "logs"
    report = root / "report"
    report.mkdir()
    state = {"required_cases": [CASE], "log_destination": destination}
    run_preset._run_gate_pytest(state, report)
    assert state["evidence_verified"] is True
    assert token not in (report / "pytest.log").read_text()
    assert "[REDACTED]" in (report / "pytest.log").read_text()


def test_report_verification_refuses_a_different_candidate(candidate_gate, monkeypatch):
    root, rpm, _ = candidate_gate
    reports = root / "reports"
    report = reports / "candidate"
    report.mkdir(parents=True)
    (report / "pytest.log").write_text("passed")
    (report / "junit.xml").write_text(
        '<testsuite tests="1"><testcase classname="test_cases.test_candidate" name="test_candidate"/></testsuite>')
    (report / "verdict.json").write_text(json.dumps({"result": "PASS", "required_cases": [CASE],
                                                     "candidate_sha": "a" * 40,
                                                     "rpm_sha256": hashlib.sha256(rpm.read_bytes()).hexdigest(),
                                                     "installed_nevra": "joblens-0:1-1.x86_64",
                                                     "worker_kernel": "5.14.0.el9.x86_64"}))
    run_preset.verify_selected_reports("candidate", reports, True)
    monkeypatch.setenv("JOBLENS_GATE_CANDIDATE_SHA", "b" * 40)
    with pytest.raises(SystemExit):
        run_preset.verify_selected_reports("candidate", reports, True)
