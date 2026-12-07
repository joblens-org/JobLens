"""Run the real orchestration with VM boundaries replaced by offline doubles."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

import run_preset


REAL_RUN = subprocess.run
REAL_GROUP = run_preset._run_bounded_group
INTEGRATION = Path(__file__).resolve().parents[1]
CASE = "test_cases/test_sample.py::test_work[condor]"


@pytest.fixture
def gate_setup(tmp_path, monkeypatch):
    import shutil
    # Ordinary fixture children run locally even when pytest itself runs in CI.
    # Hosted-contract tests explicitly opt in with monkeypatch.setenv.
    for key in ("CI", "GITHUB_ACTIONS"):
        monkeypatch.delenv(key, raising=False)
    created_states = []
    original_mkdtemp = run_preset.tempfile.mkdtemp
    def make_temp(suffix=None, prefix=None, dir=None):
        path = original_mkdtemp(suffix=suffix, prefix=prefix, dir=dir or tmp_path)
        if prefix == "joblens-vagrant-":
            created_states.append(Path(path))
        return path
    monkeypatch.setattr(run_preset.tempfile, "mkdtemp", make_temp)
    runtime = tmp_path / ".runtime"
    runtime.mkdir()
    cases = tmp_path / "test_cases"
    cases.mkdir()
    (cases / "conftest.py").write_text(
        'import os, pathlib, pytest\n'
        'def pytest_addoption(parser):\n'
        '    parser.addoption("--skip-vagrant-up", action="store_true")\n'
        '    parser.addoption("--skip-vagrant-destroy", action="store_true")\n'
        '@pytest.fixture(scope="session", autouse=True)\n'
        'def cleanup_status():\n'
        '    yield\n'
        '    marker = os.environ.get("JOBLENS_TEST_CLEANUP_STATUS")\n'
        '    if marker: pathlib.Path(marker).write_text("clean\\n")\n'
    )
    (cases / "test_sample.py").write_text(
        'import pytest\n@pytest.mark.parametrize("scheduler", ["condor", "slurm"])\n'
        'def test_work(scheduler):\n    assert scheduler in ("condor", "slurm")\n'
    )
    for name in ("core.yaml", "trigger.yaml"):
        (tmp_path / name).write_text("fixture")
    (tmp_path / "rpms").mkdir()
    rpm = tmp_path / "rpms/joblens-1.0-1.x86_64.rpm"
    rpm.write_text("fixture")
    digest = hashlib.sha256(rpm.read_bytes()).hexdigest()
    monkeypatch.setenv("JOBLENS_GATE_CANDIDATE_SHA", "a" * 40)
    monkeypatch.setenv("JOBLENS_GATE_RPM_SHA256", digest)
    preset = tmp_path / "fixture.yaml"
    preset.write_text(yaml.safe_dump({"name": "fixture", "joblens": {"rpm_path": "rpms/joblens-[0-9]*.rpm"}, "tests": {"required_cases": [CASE],
                         "pytest_args": "--collect-only", "pytest_files": ["unused"]}}))
    env = {
        "NODES_JSON_COMMON": "[]", "NODES_JSON_SLURM": "[]",
        "CONTROLLER_IP": "127.0.0.1", "WORKER_IP": "127.0.0.1", "CONDOR_REPO_URL": "",
        "HTCONDOR_ENABLED": "false", "SLURM_ENABLED": "false", "JOBLENS_NODES": "controller,worker",
        "UNIFIED_RPM_PATTERN": "rpms/joblens-[0-9]*.rpm", "CORE_CONFIG_PATH": str(tmp_path / "core.yaml"),
        "TRIGGER_CONFIG_PATH": str(tmp_path / "trigger.yaml"), "PYTEST_FILES": "unused",
        "PYTEST_ARGS": "--collect-only", "PYTHONPATH": str(INTEGRATION),
        "CONTROLLER_BOX": "fake/box", "CONTROLLER_CPUS": "2", "CONTROLLER_MEMORY": "2048", "CONTROLLER_DISK": "20",
        "WORKER_BOX": "fake/box", "WORKER_CPUS": "2", "WORKER_MEMORY": "2048", "WORKER_DISK": "20",
        "BOX_VERSION": "9.1", "BOOT_TIMEOUT": "99",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    for key in ("DRY_RUN", "KEEP_VMS", "VAGRANT_DOTFILE_PATH"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", tmp_path)
    monkeypatch.setattr(run_preset, "RUNTIME_DIR", runtime)
    monkeypatch.setattr(run_preset, "find_presets", lambda **kwargs: [preset])
    monkeypatch.setattr(run_preset, "validate_preset", lambda path: True)
    monkeypatch.setattr(run_preset, "prepare_environment", lambda path: {})
    monkeypatch.setattr(run_preset, "generate_vagrantfile", lambda: None)
    monkeypatch.setattr(run_preset, "vagrant_ssh", lambda *a, **kw: None)
    monkeypatch.setattr(run_preset, "resolve_rpm_glob", lambda pattern: rpm)
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: True)
    monkeypatch.setattr(run_preset, "guest_installed_identity", lambda rpm: ("joblens-0:1-1.x86_64", "5.14.0.el9.x86_64"))
    monkeypatch.setattr(run_preset, "pytest_child_environment", lambda: dict(os.environ))
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", lambda *args: None)
    commands = []

    def fake_run(args, **kwargs):
        commands.append((args, kwargs, os.environ.get("VAGRANT_DOTFILE_PATH")))
        if isinstance(args, list) and "pytest" in args:
            if "-p" not in args and "CI" in os.environ and "PYTEST_ARGS" in os.environ:
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
            return REAL_RUN(args, **kwargs)
        if args[:2] == ["vagrant", "ssh-config"]:
            return subprocess.CompletedProcess(args, 0, stdout=f"Host {args[2]}\n  HostName 127.0.0.1\n", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setattr(run_preset.subprocess, "run", fake_run)
    def record_group(args, **kwargs):
        commands.append((args, kwargs, os.environ.get("VAGRANT_DOTFILE_PATH")))
        if args == ["vagrant", "destroy", "-f"] or args[:2] == ["vagrant", "up"]:
            return 0
        return REAL_GROUP(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", record_group)
    yield preset, tmp_path / "reports", commands
    for path in created_states:
        if path.exists():
            shutil.rmtree(path)


def verdict(reports):
    return json.loads((reports / "fixture/verdict.json").read_text())


@pytest.mark.parametrize("name", ["CI", "GITHUB_ACTIONS"])
def test_gate_setup_does_not_inherit_external_hosted_environment(gate_setup, name):
    """A local fixture must not select hosted-report behavior via its parent."""
    assert name not in os.environ


def test_real_pytest_gate_passes_parameter_case_with_no_preset_options(gate_setup):
    _, reports, commands = gate_setup
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    result = verdict(reports)
    assert result["result"] == "PASS"
    assert result["required_cases"] == [CASE]
    assert result["case_outcomes"][CASE] == "passed"
    assert result["candidate_sha"] == "a" * 40
    assert result["rpm_sha256"] == hashlib.sha256(b"fixture").hexdigest()
    assert (reports / "fixture/junit.xml").is_file()
    assert "1 passed" in (reports / "fixture/pytest.log").read_text()
    invocation = next(args for args, _, _ in commands if isinstance(args, list) and "pytest" in args)
    assert CASE in invocation and "xfail_strict=true" in invocation
    assert "--collect-only" not in invocation
    assert ["vagrant", "destroy", "-f"] in [entry[0] for entry in commands]


def test_real_nonpackage_ordinary_export_preserves_default_destination(tmp_path):
    import shutil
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
    result = subprocess.run([sys.executable, "-m", "pytest", "-q", "test_cases/test_probe.py::test_probe",
                             "--skip-vagrant-up", "--skip-vagrant-destroy"], cwd=root, env=environment,
                            capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stdout + result.stderr
    outputs = list((runtime / "joblens-output-logs").rglob("output.log"))
    assert len(outputs) == 1 and outputs[0].read_text() == "ordinary-output"


def test_gate_requires_capture_nodes_from_selected_core_config(gate_setup):
    preset, reports, commands = gate_setup
    data = yaml.safe_load(preset.read_text())
    capture_file = "test_cases/test_agent_profiler_captures.py"
    data["tests"]["capture_contracts"] = True
    data["joblens"]["core_config"] = "core.yaml"
    data["schedulers"] = {"htcondor": {"enabled": True}, "slurm": {"enabled": True}}
    preset.write_text(yaml.safe_dump(data))
    (preset.parent / "core.yaml").write_text(yaml.safe_dump({"point_capture": {
        "enabled": True, "presets": {
            "future": {"params": {}, "record": {"schema": "future/v1", "kind": "event"}},
            "paused": {"enabled": False},
        }}}))
    (preset.parent / capture_file).write_text(
        'import pytest\n@pytest.mark.parametrize("scheduler", ["condor-future", "slurm-future"])\n'
        'def test_agent_profiler_capture(scheduler): pass\n')
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    nodes = [CASE, *(f"{capture_file}::test_agent_profiler_capture[{s}-future]" for s in ("condor", "slurm"))]
    result = verdict(reports)
    assert result["required_cases"] == nodes
    assert result["case_outcomes"] == dict.fromkeys(nodes, "passed")
    invocation = next(args for args, _, _ in commands if isinstance(args, list) and "pytest" in args)
    assert invocation[-len(nodes):] == nodes

@pytest.mark.parametrize("preflight", [False, "exception"])
def test_preflight_failure_is_nonzero_and_leaves_verdict_after_cleanup(gate_setup, monkeypatch, preflight):
    _, reports, commands = gate_setup
    def fail():
        if preflight == "exception":
            raise RuntimeError("preflight failed")
        return False
    monkeypatch.setattr(run_preset, "run_demo_preflight", fail)
    with pytest.raises(SystemExit) as error:
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert error.value.code != 0
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "preflight"
    assert ["vagrant", "destroy", "-f"] in [entry[0] for entry in commands]
    assert not any(isinstance(args, list) and "pytest" in args for args, _, _ in commands)


def test_nonzero_pytest_is_not_overridden_by_matching_junit(gate_setup, monkeypatch):
    _, reports, commands = gate_setup
    previous = run_preset._run_bounded_group
    def failed_after_report(args, **kwargs):
        result = previous(args, **kwargs)
        return 5 if "pytest" in args else result
    monkeypatch.setattr(run_preset, "_run_bounded_group", failed_after_report)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "pytest"
    assert (reports / "fixture/junit.xml").exists()


def test_stale_junit_cannot_turn_missing_output_into_pass(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    target = reports / "fixture"
    target.mkdir(parents=True)
    (target / "junit.xml").write_text('<testsuite><testcase classname="test_cases.test_sample" name="test_work[condor]"/></testsuite>')
    monkeypatch.setattr(run_preset, "_run_bounded_group", lambda *args, **kwargs: 0)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "evidence"


def test_gate_rejects_malformed_raw_junit_even_when_sanitizer_removes_bad_node(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    def fake_pytest(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            return 0
        junit = Path(next(arg.split("=", 1)[1] for arg in args if arg.startswith("--junitxml=")))
        junit.write_text('<testsuite tests="1"><properties><testcase classname="evil" name="hidden"/>'
                         '</properties><testcase classname="test_cases.test_sample" name="test_work[condor]"/></testsuite>')
        return 0
    monkeypatch.setattr(run_preset, "_run_bounded_group", fake_pytest)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"


@pytest.mark.parametrize("gate", [False, True])
def test_unknown_junit_testcase_child_cannot_be_sanitized_into_pass(gate_setup, monkeypatch, gate):
    _, reports, _ = gate_setup
    monkeypatch.setenv("CI", "1")
    def fake_process(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            return 0
        if args[:2] == ["vagrant", "up"]:
            return 0
        junit = Path(next(arg.split("=", 1)[1] for arg in args if arg.startswith("--junitxml=")))
        junit.write_text('<testsuite tests="1"><testcase classname="test_cases.test_sample" '
                         'name="test_work[condor]"><not-run/></testcase></testsuite>')
        return 0
    monkeypatch.setattr(run_preset, "_run_bounded_group", fake_process)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=gate, report_dir=reports)
    if gate:
        assert verdict(reports)["result"] == "FAIL"


def test_timeout_and_cleanup_exception_still_fail_with_verdict(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    previous = run_preset._run_bounded_group
    def failing_run(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            raise OSError("cleanup failure")
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", failing_run)
    def timeout(args, **kwargs):
        assert kwargs["timeout"] > 0
        raise subprocess.TimeoutExpired(args, kwargs["timeout"])
    def fail_both(args, **kwargs):
        return failing_run(args, **kwargs) if args[0] == "vagrant" else timeout(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_both)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "pytest"


@pytest.mark.parametrize("stage", ["preflight", "pytest"])
def test_keyboard_interrupt_cannot_publish_pass(gate_setup, monkeypatch, stage):
    _, reports, commands = gate_setup
    if stage == "preflight":
        def interrupt():
            raise KeyboardInterrupt()
        monkeypatch.setattr(run_preset, "run_demo_preflight", interrupt)
    else:
        previous = run_preset._run_bounded_group
        def interrupt(args, **kwargs):
            if isinstance(args, list) and "pytest" in args:
                raise KeyboardInterrupt()
            return previous(args, **kwargs)
        monkeypatch.setattr(run_preset, "_run_bounded_group", interrupt)
    with pytest.raises((KeyboardInterrupt, SystemExit)):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    result = verdict(reports)
    assert result["result"] == "FAIL"
    assert result["failure_stage"] == stage
    assert ["vagrant", "destroy", "-f"] in [entry[0] for entry in commands]


def test_gate_records_supplied_candidate_and_rpm_digests(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    monkeypatch.setenv("JOBLENS_GATE_CANDIDATE_SHA", "a" * 40)
    monkeypatch.setenv("JOBLENS_GATE_RPM_SHA256", hashlib.sha256(b"fixture").hexdigest())
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["candidate_sha"] == "a" * 40
    assert verdict(reports)["rpm_sha256"] == hashlib.sha256(b"fixture").hexdigest()


@pytest.mark.parametrize("name,value", [
    ("JOBLENS_GATE_CANDIDATE_SHA", "not-a-sha"),
    ("JOBLENS_GATE_RPM_SHA256", "c" * 63),
])
def test_gate_rejects_invalid_provenance_instead_of_recording_it(gate_setup, monkeypatch, name, value):
    _, reports, commands = gate_setup
    monkeypatch.setenv(name, value)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    assert not any(args[:2] == ["vagrant", "up"] for args, _, _ in commands)


def test_retired_upgrade_mode_is_rejected_before_package_or_vm_work(gate_setup, monkeypatch):
    preset, reports, commands = gate_setup
    data = yaml.safe_load(preset.read_text())
    data["joblens"].update(mode="upgrade", baseline_tag="ver-0.3.8",
                           baseline_rpm="joblens-0.3.8-el9.x86_64.rpm", baseline_sha256="a" * 64)
    preset.write_text(yaml.safe_dump(data))
    package_checks = []

    def unexpected_package_check(*args):
        package_checks.append(args)
        raise AssertionError("retired preset reached candidate RPM verification")

    monkeypatch.setattr(run_preset, "gate_candidate_rpm", unexpected_package_check)
    with pytest.raises(SystemExit) as failure:
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert not package_checks
    assert not commands
    assert isinstance(failure.value.__cause__, ValueError)
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "preset"


def test_provision_failure_cleans_up_and_records_stage(gate_setup, monkeypatch):
    _, reports, commands = gate_setup
    def fail(*args, **kwargs):
        raise subprocess.CalledProcessError(12, "vagrant ssh")
    monkeypatch.setattr(run_preset, "vagrant_ssh", fail)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "provisioning"
    assert ["vagrant", "destroy", "-f"] in [entry[0] for entry in commands]


def test_gate_dry_run_is_never_pass(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    monkeypatch.setenv("DRY_RUN", "1")
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"


@pytest.mark.parametrize("required", [[], [CASE, CASE], ["../else.py::test_x"], ["test_cases/test_sample.py"]])
def test_invalid_required_cases_fail_before_vm_work(gate_setup, required):
    preset, reports, commands = gate_setup
    preset.write_text(yaml.safe_dump({"tests": {"required_cases": required}}))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    assert not any(args[:2] == ["vagrant", "up"] for args, _, _ in commands)


def test_match_keeps_separate_verdicts_and_disposable_vm_ssh_state(gate_setup, monkeypatch, tmp_path):
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    previous = run_preset._run_bounded_group
    ssh_configs = []
    def inspect_run(args, **kwargs):
        if isinstance(args, list) and "pytest" in args:
            path = Path(kwargs["env"]["JOBLENS_TEST_SSH_CONFIG"])
            ssh_configs.append((path, path.read_text()))
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", inspect_run)
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--gate", "--report-dir", str(reports)])
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(sys.path))
    run_preset.main()
    assert json.loads((reports / "alpha/verdict.json").read_text())["result"] == "PASS"
    assert json.loads((reports / "beta/verdict.json").read_text())["result"] == "PASS"
    runs = [dotfile for args, _, dotfile in commands if args[:2] == ["vagrant", "up"]]
    assert len(runs) == 2 and len(set(runs)) == 2
    assert len(ssh_configs) == 2 and ssh_configs[0][0] != ssh_configs[1][0]
    assert all("Host controller" in content and "Host worker" in content for _, content in ssh_configs)
    assert not (tmp_path / "home/.ssh/config").exists()


def test_match_reports_any_failed_preset_and_runs_next_after_cleanup(gate_setup, monkeypatch, tmp_path):
    preset, reports, _ = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    outcomes = iter([False, True])
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: next(outcomes))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--gate", "--report-dir", str(reports)])
    with pytest.raises(SystemExit) as error:
        run_preset.main()
    assert error.value.code != 0
    assert json.loads((reports / "alpha/verdict.json").read_text())["result"] == "FAIL"
    assert json.loads((reports / "beta/verdict.json").read_text())["result"] == "PASS"


def test_gate_ssh_config_is_consumed_by_fabric_without_touching_home(tmp_path, monkeypatch):
    import importlib.util
    import shutil
    integration = tmp_path / "integration"
    cases = integration / "test_cases"
    cases.mkdir(parents=True)
    runtime = integration / ".runtime"
    runtime.mkdir()
    (runtime / "preset_env.json").write_text(json.dumps({
        "preset_name": "fixture", "controller": {"host": "controller", "ip": "127.0.0.1"},
        "worker": {"host": "worker", "ip": "127.0.0.1"}, "trigger_url": "http://127.0.0.1:7592",
        "schedulers": {},
    }))
    shutil.copyfile(INTEGRATION / "test_cases/utils.py", cases / "utils.py")
    config = tmp_path / "isolated-ssh"
    config.write_text("Host worker\n  HostName 127.0.0.23\n  Port 2345\n  User isolated\n")
    home = tmp_path / "home"
    (home / ".ssh").mkdir(parents=True)
    home_config = home / ".ssh/config"
    home_config.write_text("Host worker\n  HostName 127.0.0.99\n")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(sys.path))
    monkeypatch.setenv("JOBLENS_TEST_SSH_CONFIG", str(config))
    spec = importlib.util.spec_from_file_location("isolated_gate_utils", cases / "utils.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    client = module.RemoteClient("worker")
    assert (client._conn.host, client._conn.port, client._conn.user) == ("127.0.0.23", 2345, "isolated")
    assert home_config.read_text() == "Host worker\n  HostName 127.0.0.99\n"


def test_gate_failure_evidence_does_not_persist_supplied_credential(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    token = "test-token-secret-429135"
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", token)
    test_file = preset.parent / "test_cases/test_sample.py"
    test_file.write_text(
        'import os\ndef test_work():\n    print(os.environ["JOBLENS_TRIGGER_TOKEN"])\n'
        '    assert False, os.environ["JOBLENS_TRIGGER_TOKEN"]\n'
    )
    preset.write_text(yaml.safe_dump({"joblens": {"rpm_path": "rpms/joblens-[0-9]*.rpm"}, "tests": {"required_cases": ["test_cases/test_sample.py::test_work"]}}))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    for path in (reports / "fixture").iterdir():
        if path.is_file():
            assert token not in path.read_text()


def test_failure_records_per_preset_diagnostics_before_destroy(gate_setup, monkeypatch):
    _, reports, commands = gate_setup
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: False)
    def diagnose(condor, slurm):
        assert not any(args == ["vagrant", "destroy", "-f"] for args, _, _ in commands)
        print("fixture diagnostics")
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", diagnose)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert "fixture diagnostics" in (reports / "fixture/diagnostics.log").read_text()


def test_only_this_run_remote_logs_are_copied_to_preset_report(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    source = preset.parent / ".runtime/joblens-output-logs"
    (source / "old").mkdir(parents=True)
    (source / "old/output.log").write_text("unrelated old output")
    previous = run_preset._run_bounded_group
    def create_test_output(args, **kwargs):
        if isinstance(args, list) and "pytest" in args:
            (source / "new").mkdir()
            (source / "new/output.log").write_text("fresh run")
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", create_test_output)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    log_roots = list((reports / "fixture/joblens-output-logs").iterdir())
    assert len(log_roots) == 1
    assert (log_roots[0] / "new/output.log").read_text() == "fresh run"
    assert not (log_roots[0] / "old/output.log").exists()
    assert (source / "old/output.log").read_text() == "unrelated old output"


@pytest.mark.parametrize("token", ["synthetic-token-427", "syn:/thetic?427"])
def test_uploaded_log_paths_hide_real_pytest_parameter_ids(gate_setup, monkeypatch, token):
    import ast
    import re
    preset, reports, _ = gate_setup
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", token)
    monkeypatch.setenv("CI", "1")
    monkeypatch.setenv("PYTEST_FILES", "test_cases/test_sample.py")
    monkeypatch.setenv("PYTEST_ARGS", "")
    source = preset.parent / ".runtime/joblens-output-logs"
    (preset.parent / "test_cases/test_sample.py").write_text(
        'import os, pytest\n'
        '@pytest.mark.parametrize("token", [os.environ["JOBLENS_TRIGGER_TOKEN"]])\n'
        'def test_work(token): assert token\n'
    )
    # Compile the actual integration conftest's naming helper without importing
    # its VM fixtures or reading the real runtime/SSH configuration.
    conftest = ast.parse((INTEGRATION / "test_cases/conftest.py").read_text())
    helper = next(node for node in conftest.body
                  if isinstance(node, ast.FunctionDef) and node.name == "_safe_test_log_name")
    helper_source = ast.unparse(helper)
    with (preset.parent / "test_cases/conftest.py").open("a") as config:
        config.write(
            '\nimport re, pytest\n'
            + helper_source + '\n'
            '@pytest.fixture(autouse=True)\ndef export_fixture(request):\n'
            '    yield\n'
            '    name = _safe_test_log_name(request.node.nodeid)\n'
            f'    from pathlib import Path\n    target = Path({str(source)!r}) / name\n'
            '    target.mkdir(parents=True, exist_ok=True)\n'
            '    (target / "output.log").write_text(request.node.callspec.params["token"])\n'
        )
    run_preset.run_preset("fixture", report_dir=reports)
    normalized = re.sub(r"[^A-Za-z0-9_.-]+", "_", token).strip("_")
    files = [p for p in reports.rglob("*") if p.is_file()]
    exported = [p for p in files if "joblens-output-logs" in p.parts]
    assert exported
    assert all(token not in str(p.relative_to(reports)) and normalized not in str(p.relative_to(reports))
               for p in files)
    assert all(token not in p.read_text() for p in files)


def test_sensitive_log_path_mapping_is_stable_and_distinct(tmp_path):
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    for name, content in (("test_secret_A/output.log", "first"),
                          ("test_secret_B/output.log", "second"),
                          ("regular/output.log", "third")):
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    env = {"JOBLENS_TRIGGER_TOKEN": "secret"}
    run_preset._copy_changed_logs(source, destination, {}, env)
    before = {str(p.relative_to(destination)): p.read_text() for p in destination.rglob("*") if p.is_file()}
    assert sorted(before.values()) == ["first", "second", "third"]
    assert "regular/output.log" in before
    assert all("secret" not in path for path in before)
    second = tmp_path / "second"
    run_preset._copy_changed_logs(source, second, {}, env)
    assert before == {str(p.relative_to(second)): p.read_text() for p in second.rglob("*") if p.is_file()}


def test_exported_diagnostics_use_github_compatible_paths(tmp_path):
    source = tmp_path / "runtime"
    destination = tmp_path / "fixture" / "joblens-output-logs" / "run-test"
    for name, content in (("health/temp_output.log.tmp.*.ls", "star listing"),
                          ("health/temp_output.log.tmp.?.ls", "question mark listing"),
                          ("health:parameter/output.log", "colon directory"),
                          ("health/output.log", "regular log")):
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    run_preset._copy_changed_logs(source, destination, {}, {})

    files = [path for path in destination.rglob("*") if path.is_file()]
    assert sorted(path.read_text() for path in files) == [
        "colon directory", "question mark listing", "regular log", "star listing",
    ]
    assert (destination / "health/output.log").read_text() == "regular log"
    for path in files:
        relative = path.relative_to(destination).as_posix()
        assert not any(char in relative for char in '\":<>|*?\r\n'), relative


@pytest.mark.parametrize("secret", ["fixture", "joblens-output-logs", "junit.xml", "pytest.log", "verdict.json"])
def test_fixed_artifact_path_collision_fails_before_creating_protocol(gate_setup, monkeypatch, capsys, secret):
    _, reports, commands = gate_setup
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", secret)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    captured = capsys.readouterr()
    assert secret not in captured.out + captured.err
    assert not any(path.is_file() for path in reports.rglob("*"))
    assert not any(args[:2] == ["vagrant", "up"] for args, _, _ in commands)


@pytest.mark.parametrize("with_report", [False, True])
@pytest.mark.parametrize("secret_position", [0, 1])
def test_match_rejects_nonfinal_sensitive_slug_before_output_or_run(
        gate_setup, monkeypatch, tmp_path, capsys, with_report, secret_position):
    preset, reports, _ = gate_setup
    secret = "alm9-default"
    paths = [tmp_path / "alm9-first.yaml", tmp_path / "alm9-middle.yaml", tmp_path / "alm9-last.yaml"]
    paths[secret_position] = tmp_path / f"{secret}.yaml"
    for path in paths:
        path.write_text(preset.read_text())
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", secret)
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        paths if pattern else [next(path for path in paths if path.stem == name)])
    entered = []
    monkeypatch.setattr(run_preset, "_run_preset_body", lambda name, *args: entered.append(name))
    argv = ["run_preset.py", "--match", "alm9-*"]
    if with_report:
        argv += ["--report-dir", str(reports)]
    monkeypatch.setattr(sys, "argv", argv)

    with pytest.raises(SystemExit) as error:
        run_preset.main()
    captured = capsys.readouterr()
    assert error.value.code != 0
    assert secret not in captured.out + captured.err
    assert not entered
    assert not reports.exists()


@pytest.mark.parametrize("unsafe", ["preset_symlink", "logs_symlink", "invalid_slug"])
def test_match_checks_every_path_before_invalidating_or_running_any(
        gate_setup, monkeypatch, tmp_path, capsys, unsafe):
    preset, reports, _ = gate_setup
    alpha = tmp_path / "alpha.yaml"
    beta = tmp_path / ("Bad-name.yaml" if unsafe == "invalid_slug" else "beta.yaml")
    gamma = tmp_path / "gamma.yaml"
    for path in (alpha, beta, gamma):
        path.write_text(preset.read_text())
    for name in ("alpha", "gamma"):
        directory = reports / name
        directory.mkdir(parents=True)
        (directory / "verdict.json").write_text('{"result":"PASS"}')
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep")
    if unsafe == "preset_symlink":
        (reports / "beta").symlink_to(outside, target_is_directory=True)
    elif unsafe == "logs_symlink":
        (reports / "beta").mkdir()
        (reports / "beta/joblens-output-logs").symlink_to(outside, target_is_directory=True)
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta, gamma] if pattern else
                        [next(path for path in (alpha, beta, gamma) if path.stem == name)])
    entered = []
    monkeypatch.setattr(run_preset, "_run_preset_body", lambda name, *args: entered.append(name))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])

    with pytest.raises(SystemExit) as error:
        run_preset.main()
    captured = capsys.readouterr()
    assert error.value.code != 0
    assert "# 运行匹配预设:" not in captured.out
    assert all(path.stem not in captured.out + captured.err for path in (alpha, beta, gamma))
    assert not entered
    assert (reports / "alpha/verdict.json").read_text() == '{"result":"PASS"}'
    assert (reports / "gamma/verdict.json").read_text() == '{"result":"PASS"}'
    assert (outside / "keep.txt").read_text() == "keep"


def test_artifact_collision_never_publishes_stale_sensitive_paths(tmp_path, monkeypatch):
    import yaml
    workflow = yaml.safe_load((INTEGRATION.parents[1] / ".github/workflows/integration-test.yml").read_text())
    steps = workflow["jobs"]["integration-test"]["steps"]
    runner = next(item for item in steps if item.get("id") == "run_preset")
    old = tmp_path / "reports/fixture/joblens-output-logs/stale.log"
    old.parent.mkdir(parents=True)
    old.write_text("keep old data")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for name in ("vagrant", "pip"):
        program = bindir / name
        program.write_text("#!/bin/sh\nexit 0\n")
        program.chmod(0o755)
    # The workflow's real runner entry point must gate publication itself.
    (tmp_path / "run_preset.py").symlink_to(INTEGRATION / "run_preset.py")
    output = tmp_path / "github-output"
    output.touch()
    env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}",
               PYTHONPATH=os.pathsep.join(sys.path), PYTHONDONTWRITEBYTECODE="1",
               RUNNER_TEMP=str(tmp_path), GITHUB_OUTPUT=str(output), STRICT_GATE="1",
               JOBLENS_TRIGGER_TOKEN="joblens-output-logs", PRESET_SELECTOR="alm9-default")
    result = REAL_RUN(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", runner["run"]],
                      cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode != 0
    assert "joblens-output-logs" not in result.stdout + result.stderr
    assert old.read_text() == "keep old data"
    output_lines = output.read_text().splitlines()
    assert len(output_lines) == 1 and output_lines[0].startswith("report_root=")
    fresh = Path(output_lines[0].split("=", 1)[1])
    assert fresh != old.parents[2] and fresh.is_dir()
    assert not any(item.is_file() for item in fresh.rglob("*"))
    uploads = [item for item in steps if item.get("uses", "").startswith("actions/upload-artifact")
               and "测试结果" in item.get("name", "") or item.get("id") == "upload_strict_evidence"]
    assert all(item["with"]["path"] == "${{ steps.run_preset.outputs.report_root }}" for item in uploads)


def test_generated_artifact_directory_collision_does_not_publish_path(gate_setup, monkeypatch):
    _, reports, commands = gate_setup
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", "run-")
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert not any("run-" in str(path.relative_to(reports)) for path in reports.rglob("*"))
    assert not any(args[:2] == ["vagrant", "up"] for args, _, _ in commands)


def test_partial_export_write_does_not_mask_collision_failure(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", "secret")
    source = preset.parent / ".runtime/joblens-output-logs"
    previous = run_preset._run_bounded_group
    def collision(args, **kwargs):
        if "pytest" in args:
            (source / "regular").mkdir(parents=True)
            (source / "regular/output.log").write_text("safe")
            (source / "secret_case").mkdir()
            (source / "secret_case/output.log").write_text("safe")
            # Force hash collision instead of depending on cryptographic chance.
            monkeypatch.setattr(run_preset.hashlib, "sha256", lambda data: type("Hash", (), {"hexdigest": lambda self: "secret"})())
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", collision)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"


@pytest.mark.parametrize("gate", [False, True])
@pytest.mark.parametrize("where", ["diagnostics", "destroy"])
def test_match_failure_then_sigterm_during_recovery_never_runs_next(gate_setup, monkeypatch, tmp_path, where, gate):
    import signal
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: False)
    previous = run_preset._run_bounded_group
    seen = []
    if where == "diagnostics":
        def interrupt_diagnostics(path, environment=None):
            seen.append("diagnostics")
            os.kill(os.getpid(), signal.SIGTERM)
        monkeypatch.setattr(run_preset, "_record_failure_diagnostics", interrupt_diagnostics)
    else:
        def interrupt_destroy(args, **kwargs):
            if args == ["vagrant", "destroy", "-f"]:
                seen.append("destroy")
                os.kill(os.getpid(), signal.SIGTERM)
            return previous(args, **kwargs)
        monkeypatch.setattr(run_preset, "_run_bounded_group", interrupt_destroy)
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    argv = ["run_preset.py", "--match", "*", "--report-dir", str(reports)]
    if gate:
        argv.append("--gate")
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(SystemExit) as error:
        run_preset.main()
    assert error.value.code != 0
    assert seen == [where]
    assert not between
    assert len([entry for entry in commands if entry[0][:2] == ["vagrant", "up"]]) == 1
    if gate:
        result = json.loads((reports / "alpha/verdict.json").read_text())
        assert result["result"] == "FAIL" and result["failure_stage"] == "preflight"


def test_unverified_live_startup_group_defers_destroy_and_next_preset(gate_setup, monkeypatch, tmp_path):
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    state_paths = []
    class FakeStartup:
        def __init__(self, args, **kwargs):
            assert args[:2] == ["vagrant", "up"]
            assert kwargs["start_new_session"] is True
            self.pid = 987654321
            self.calls = 0
            state_paths.append(Path(kwargs["env"]["VAGRANT_DOTFILE_PATH"]))
        def wait(self, timeout):
            self.calls += 1
            if self.calls == 1:
                raise subprocess.TimeoutExpired("vagrant up", timeout)
            return -9
    monkeypatch.setattr(run_preset.subprocess, "Popen", FakeStartup)
    monkeypatch.setattr(run_preset, "_terminate_process_group", lambda pid: None)
    monkeypatch.setattr(run_preset, "_startup_group_quiescent", lambda pid: False, raising=False)
    monkeypatch.setattr(run_preset, "_wait_for_startup_group", lambda pid: False, raising=False)
    # Exercise the actual bounded-group startup, not the gate_setup VM double.
    previous = run_preset._run_bounded_group
    def process(args, **kwargs):
        if args[:2] == ["vagrant", "up"]:
            commands.append((args, kwargs, os.environ.get("VAGRANT_DOTFILE_PATH")))
            return REAL_GROUP(args, **kwargs)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", process)
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--gate", "--report-dir", str(reports)])
    with pytest.raises(SystemExit) as error:
        run_preset.main()
    assert error.value.code != 0
    result = json.loads((reports / "alpha/verdict.json").read_text())
    assert result["result"] == "FAIL" and result["cleanup_failed"] is True
    assert "uncertain" in result["reason"].lower()
    assert not any(args == ["vagrant", "destroy", "-f"] for args, _, _ in commands)
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 1
    assert state_paths and (state_paths[0] / "cleanup-topology.json").is_file()
    assert not handoff.exists() or not handoff.read_text().strip()


@pytest.mark.parametrize("gate,first_wait,interrupt_at,kind", [
    (False, "timeout", "terminate", "sigterm"),
    (True, "timeout", "terminate", "sigterm"),
    (True, "timeout", "reap", "sigterm"),
    (True, "timeout", "confirm", "sigterm"),
    (True, "success", "terminate", "sigterm"),
    (True, "success", "confirm", "sigterm"),
    (True, "timeout", "terminate", "keyboard"),
    (True, "timeout", "reap", "keyboard"),
    (True, "timeout", "confirm", "keyboard"),
    (False, "timeout", "confirm", "keyboard"),
    (True, "success", "terminate", "keyboard"),
    (True, "success", "confirm", "keyboard"),
])
def test_interrupted_startup_cleanup_defers_all_destroy_and_preserves_cancel(
        gate_setup, monkeypatch, tmp_path, gate, first_wait, interrupt_at, kind):
    import signal
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    ordinary_state = tmp_path / "ordinary-state"
    ordinary_state.mkdir()
    monkeypatch.setenv("VAGRANT_DOTFILE_PATH", str(ordinary_state))
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    state_paths = []
    events = []
    between = []
    if kind == "keyboard" and not gate:
        monkeypatch.setenv("KEEP_VMS", "1")
        monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    real_popen = subprocess.Popen

    def interrupt(stage):
        if stage == interrupt_at:
            events.append(stage)
            if kind == "sigterm":
                os.kill(os.getpid(), signal.SIGTERM)
            raise KeyboardInterrupt()

    class FakeStartup:
        def __init__(self, args, **kwargs):
            assert args[:2] == ["vagrant", "up"]
            assert kwargs["start_new_session"] is True
            self.pid = 987654321
            self.calls = 0
            state = Path(kwargs["env"]["VAGRANT_DOTFILE_PATH"])
            (state / "machine-id").write_text("current VM")
            state_paths.append(state)

        def wait(self, timeout):
            self.calls += 1
            if self.calls == 1:
                if first_wait == "timeout":
                    raise subprocess.TimeoutExpired("vagrant up", timeout)
                return 0
            assert timeout == 5
            interrupt("reap")
            return -9

    def terminate(pid):
        assert pid == 987654321
        interrupt("terminate")

    def confirm(pid):
        assert pid == 987654321
        interrupt("confirm")
        return True

    monkeypatch.setattr(run_preset.subprocess, "Popen", FakeStartup)
    monkeypatch.setattr(run_preset, "_terminate_process_group", terminate)
    monkeypatch.setattr(run_preset, "_wait_for_startup_group", confirm)
    previous = run_preset._run_bounded_group
    def process(args, **kwargs):
        if args[:2] == ["vagrant", "up"]:
            commands.append((args, kwargs, os.environ.get("VAGRANT_DOTFILE_PATH")))
            return REAL_GROUP(args, **kwargs)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", process)
    argv = ["run_preset.py", "--match", "*", "--report-dir", str(reports)]
    if gate:
        argv.append("--gate")
    monkeypatch.setattr(sys, "argv", argv)

    with pytest.raises((KeyboardInterrupt, SystemExit)) as error:
        run_preset.main()
    assert events == [interrupt_at]
    assert not between
    assert not any(args == ["vagrant", "destroy", "-f"] for args, _, _ in commands)
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 1
    assert (state_paths[0] / "machine-id").read_text() == "current VM"
    assert not handoff.exists() or not handoff.read_text().strip()
    assert Path(str(handoff) + ".defer").is_file()
    assert not Path(str(handoff) + ".armed").exists()
    assert not (reports / "beta/verdict.json").exists()
    if gate:
        result = json.loads((reports / "alpha/verdict.json").read_text())
        assert result["result"] == "FAIL"
        assert result["failure_stage"] == "vm_start"
        assert result["cleanup_failed"] is True
        assert "uncertain" in result["reason"].lower()
    if kind == "sigterm":
        assert isinstance(error.value, run_preset.PresetCancelled)
        assert error.value.code == 128 + signal.SIGTERM
    else:
        assert isinstance(error.value, KeyboardInterrupt)

    # Execute the actual workflow cleanup with only its Vagrant command replaced.
    monkeypatch.setattr(run_preset.subprocess, "Popen", real_popen)
    workflow = yaml.safe_load((INTEGRATION.parents[1] / ".github/workflows/integration-test.yml").read_text())
    cleanup = next(step for step in workflow["jobs"]["integration-test"]["steps"]
                   if step.get("id") == "cleanup_vms")
    (tmp_path / ".vagrant").mkdir()
    bindir = tmp_path / "bin"
    bindir.mkdir()
    marker = tmp_path / "vagrant-called"
    fake = bindir / "vagrant"
    fake.write_text(f'#!/bin/sh\necho "$*" >> "{marker}"\n')
    fake.chmod(0o755)
    env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}",
               JOBLENS_GATE_CLEANUP_HANDOFF=str(handoff), KEEP_VMS="0",
               STRICT_GATE="1" if gate else "0")
    result = REAL_RUN(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", cleanup["run"]],
                      cwd=tmp_path, env=env, capture_output=True, text=True, timeout=10)
    assert result.returncode != 0
    assert not marker.exists()
    assert (tmp_path / ".vagrant").is_dir()


@pytest.mark.parametrize("state,expected", [("Z", True), ("D", False), ("S", False)])
def test_startup_proc_group_liveness_distinguishes_zombies(tmp_path, monkeypatch, state, expected):
    from pathlib import Path as RealPath
    proc = tmp_path / "proc"
    (proc / "self").mkdir(parents=True)
    (proc / "self/stat").write_text("probe")
    (proc / "mounts").write_text("proc /proc proc rw,relatime 0 0\n")
    (proc / "123").mkdir()
    (proc / "123/stat").write_text(f"123 (test process) {state} 1 77 77 0 0\n")
    monkeypatch.setattr(run_preset, "Path", lambda value: proc if value == "/proc" else RealPath(value))
    monkeypatch.setattr(run_preset.os, "killpg", lambda pid, sig: None)
    assert run_preset._startup_group_quiescent(77) is expected


def test_startup_proc_group_unreadable_cannot_be_assumed_stopped(tmp_path, monkeypatch):
    from pathlib import Path as RealPath
    proc = tmp_path / "proc"
    (proc / "self").mkdir(parents=True)
    (proc / "self/stat").write_text("probe")
    (proc / "mounts").write_text("proc /proc proc rw,relatime 0 0\n")
    (proc / "123").mkdir()  # stat is absent but the process directory is still present
    monkeypatch.setattr(run_preset, "Path", lambda value: proc if value == "/proc" else RealPath(value))
    monkeypatch.setattr(run_preset.os, "killpg", lambda pid, sig: None)
    assert run_preset._startup_group_quiescent(77) is False


def test_startup_proc_group_hidden_processes_are_uncertain(tmp_path, monkeypatch):
    from pathlib import Path as RealPath
    proc = tmp_path / "proc"
    (proc / "self").mkdir(parents=True)
    (proc / "self/stat").write_text("probe")
    (proc / "mounts").write_text("proc /proc proc rw,hidepid=2 0 0\n")
    monkeypatch.setattr(run_preset, "Path", lambda value: proc if value == "/proc" else RealPath(value))
    monkeypatch.setattr(run_preset.os, "killpg", lambda pid, sig: None)
    assert run_preset._startup_group_quiescent(77) is False


def test_startup_group_liveness_wait_is_bounded(monkeypatch):
    import time
    monkeypatch.setattr(run_preset, "_startup_group_quiescent", lambda pid: False)
    start = time.monotonic()
    assert run_preset._wait_for_startup_group(77, timeout=0.1) is False
    assert time.monotonic() - start < 1


def test_startup_group_transient_unverified_state_can_clear(monkeypatch):
    results = iter([False, False, True])
    monkeypatch.setattr(run_preset, "_startup_group_quiescent", lambda pid: next(results))
    assert run_preset._wait_for_startup_group(77, timeout=1) is True


def test_ordinary_workflow_cleanup_defers_when_startup_group_is_uncertain(gate_setup, monkeypatch, tmp_path):
    """The actual workflow cleanup must not touch .vagrant after uncertain startup."""
    import yaml
    _, reports, commands = gate_setup
    handoff = tmp_path / "this-run-handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    real_popen = subprocess.Popen
    class FakeStartup:
        def __init__(self, args, **kwargs):
            assert args[:2] == ["vagrant", "up"]
            self.pid = 987654321
            self.calls = 0
        def wait(self, timeout):
            self.calls += 1
            if self.calls == 1:
                raise subprocess.TimeoutExpired("vagrant up", timeout)
            return -9
    monkeypatch.setattr(run_preset.subprocess, "Popen", FakeStartup)
    monkeypatch.setattr(run_preset, "_terminate_process_group", lambda pid: None)
    monkeypatch.setattr(run_preset, "_wait_for_startup_group", lambda pid: False)
    previous = run_preset._run_bounded_group
    def start(args, **kwargs):
        if args[:2] == ["vagrant", "up"]:
            return REAL_GROUP(args, **kwargs)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", start)
    with pytest.raises(SystemExit) as error:
        run_preset.run_preset("fixture", report_dir=reports)
    assert error.value.code != 0
    assert not any(args == ["vagrant", "destroy", "-f"] for args, _, _ in commands)
    monkeypatch.setattr(run_preset.subprocess, "Popen", real_popen)
    workflow = yaml.safe_load((INTEGRATION.parents[1] / ".github/workflows/integration-test.yml").read_text())
    cleanup = next(step for step in workflow["jobs"]["integration-test"]["steps"] if step.get("id") == "cleanup_vms")
    (tmp_path / ".vagrant").mkdir()
    bindir = tmp_path / "bin"
    bindir.mkdir()
    marker = tmp_path / "vagrant-called"
    fake = bindir / "vagrant"
    fake.write_text(f'#!/bin/sh\necho "$*" >> "{marker}"\n')
    fake.chmod(0o755)
    env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}",
               JOBLENS_GATE_CLEANUP_HANDOFF=str(handoff), KEEP_VMS="0", STRICT_GATE="0")
    result = REAL_RUN(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", cleanup["run"]],
                      cwd=tmp_path, env=env, capture_output=True, text=True, timeout=10)
    assert result.returncode != 0
    assert not marker.exists()
    assert (tmp_path / ".vagrant").is_dir()


def test_retry_same_preset_does_not_leave_stale_optional_diagnostics(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: False)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert (reports / "fixture/diagnostics.log").exists()
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: True)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert not (reports / "fixture/diagnostics.log").exists()


def test_failed_destroy_preserves_vagrant_state_for_recovery(gate_setup, monkeypatch):
    import shutil
    _, reports, _ = gate_setup
    previous = run_preset._run_bounded_group
    state_paths = []
    def fail_destroy(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            state = Path(os.environ["VAGRANT_DOTFILE_PATH"])
            state_paths.append(state)
            (state / "machine-id").write_text("fixture")
            raise subprocess.CalledProcessError(9, args)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_destroy)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["failure_stage"] == "cleanup"
    assert (state_paths[0] / "machine-id").read_text() == "fixture"
    shutil.rmtree(state_paths[0])


def test_match_stops_after_destroy_failure_instead_of_starting_next_vm(gate_setup, monkeypatch, tmp_path):
    import shutil
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    previous = run_preset._run_bounded_group
    state_paths = []
    def fail_destroy(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            state_paths.append(Path(os.environ["VAGRANT_DOTFILE_PATH"]))
            raise subprocess.CalledProcessError(9, args)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_destroy)
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--gate", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert not (reports / "beta/verdict.json").exists()
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 1
    shutil.rmtree(state_paths[0])


def test_match_abort_invalidates_all_selected_old_pass_evidence(gate_setup, monkeypatch, tmp_path):
    preset, reports, _ = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    for name in ("alpha", "beta"):
        directory = reports / name
        directory.mkdir(parents=True)
        (directory / "verdict.json").write_text('{"result":"PASS"}')
        (directory / "junit.xml").write_text("stale")
        (directory / "keep.txt").write_text("keep")
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    previous = run_preset._run_bounded_group
    def fail_destroy(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            raise subprocess.CalledProcessError(9, args)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_destroy)
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--gate", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert json.loads((reports / "alpha/verdict.json").read_text())["result"] == "FAIL"
    assert not (reports / "beta/verdict.json").exists()
    assert not (reports / "beta/junit.xml").exists()
    assert (reports / "beta/keep.txt").read_text() == "keep"


def test_match_three_presets_abort_invalidates_each_old_protocol(gate_setup, monkeypatch, tmp_path):
    preset, reports, commands = gate_setup
    presets = [tmp_path / f"{name}.yaml" for name in ("alpha", "beta", "gamma")]
    protocol = ("junit.xml", "pytest.log", "verdict.json", "diagnostics.log")
    for path in presets:
        path.write_text(preset.read_text())
        directory = reports / path.stem
        directory.mkdir(parents=True)
        for filename in protocol:
            (directory / filename).write_text('{"result":"PASS"}' if filename == "verdict.json" else "stale")
        (directory / "keep.txt").write_text("keep")
        (directory / "joblens-output-logs").mkdir()
        (directory / "joblens-output-logs/old.log").write_text("keep logs")
    other = reports / "unselected"
    other.mkdir()
    (other / "verdict.json").write_text('{"result":"PASS"}')
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        presets if pattern else [next(path for path in presets if path.stem == name)])
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: False)
    previous = run_preset._run_bounded_group
    def fail_destroy(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            raise subprocess.CalledProcessError(9, args)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_destroy)
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--gate", "--report-dir", str(reports)])

    with pytest.raises(SystemExit) as error:
        run_preset.main()
    assert error.value.code != 0
    assert json.loads((reports / "alpha/verdict.json").read_text())["result"] == "FAIL"
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 1
    for name in ("beta", "gamma"):
        assert all(not (reports / name / filename).exists() for filename in protocol)
    for name in ("alpha", "beta", "gamma"):
        assert (reports / name / "keep.txt").read_text() == "keep"
        assert (reports / name / "joblens-output-logs/old.log").read_text() == "keep logs"
    assert (other / "verdict.json").read_text() == '{"result":"PASS"}'


def test_ssh_config_failure_reason_contains_node_and_status_without_output(gate_setup, monkeypatch, capsys):
    _, reports, _ = gate_setup
    previous = run_preset.subprocess.run
    def failed(args, **kwargs):
        if args[:2] == ["vagrant", "ssh-config"] and args[2] == "worker":
            return subprocess.CompletedProcess(args, 17, stdout="", stderr="untrusted-sensitive-output")
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", failed)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    result = verdict(reports)
    assert result["failure_stage"] == "pytest"
    assert "worker" in result["reason"] and "17" in result["reason"]
    assert "untrusted-sensitive-output" not in (capsys.readouterr().out + json.dumps(result))


def test_invalid_preset_selector_has_fail_verdict_when_report_path_is_safe(gate_setup):
    _, reports, _ = gate_setup
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports, skip_vagrant_up=True)
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "preset"


def test_cli_gate_skip_options_still_leave_failure_verdict(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "fixture", "--gate", "--skip-vagrant-up",
                                     "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert verdict(reports)["result"] == "FAIL"


def test_real_strict_marker_override_xpass_makes_verdict_fail(gate_setup):
    preset, reports, _ = gate_setup
    (preset.parent / "test_cases/test_sample.py").write_text(
        'import pytest\n@pytest.mark.xfail(strict=False, reason="known")\n'
        'def test_work():\n    assert True\n'
    )
    preset.write_text(yaml.safe_dump({"joblens": {"rpm_path": "rpms/joblens-[0-9]*.rpm"}, "tests": {"required_cases": ["test_cases/test_sample.py::test_work"]}}))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    result = verdict(reports)
    assert result["result"] == "FAIL"
    assert result["case_outcomes"]["test_cases/test_sample.py::test_work"] == "failure"


def test_legacy_selector_workflow_uses_current_preset_ssh_config(gate_setup, monkeypatch):
    preset, reports, commands = gate_setup
    home = preset.parent / "home"
    (home / ".ssh").mkdir(parents=True)
    home_config = home / ".ssh/config"
    home_config.write_text("Host worker\n  HostName 127.0.0.99\n")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("CI", "1")
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(sys.path))
    monkeypatch.setenv("PYTEST_FILES", "test_cases/test_sample.py")
    monkeypatch.setenv("PYTEST_ARGS", "")
    previous = run_preset._run_bounded_group
    observed = []
    def inspect_run(args, **kwargs):
        if isinstance(args, list) and "pytest" in args:
            path = Path(kwargs["env"]["JOBLENS_TEST_SSH_CONFIG"])
            observed.append(path.read_text())
            return previous(args, **kwargs)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", inspect_run)
    run_preset.run_preset("fixture", report_dir=reports)
    assert "Host worker" in observed[0]
    assert home_config.read_text() == "Host worker\n  HostName 127.0.0.99\n"


def test_rerun_does_not_reuse_old_exported_logs(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    source = preset.parent / ".runtime/joblens-output-logs"
    previous = run_preset._run_bounded_group
    def write_first_log(args, **kwargs):
        if isinstance(args, list) and "pytest" in args:
            (source / "first").mkdir(parents=True)
            (source / "first/output.log").write_text("first")
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", write_first_log)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    log_root = reports / "fixture/joblens-output-logs"
    before = set(log_root.iterdir())
    assert len(before) == 1 and (next(iter(before)) / "first/output.log").exists()
    monkeypatch.setattr(run_preset, "_run_bounded_group", previous)
    run_preset.run_preset("fixture", gate=True, report_dir=reports)
    latest = set(log_root.iterdir()) - before
    assert len(latest) == 1 and not (next(iter(latest)) / "first/output.log").exists()


def test_isolated_report_runs_reject_preexisting_report_symlink(gate_setup, tmp_path):
    _, reports, commands = gate_setup
    reports.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("preserve")
    (reports / "fixture").symlink_to(outside, target_is_directory=True)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert list(outside.iterdir()) == [outside / "keep.txt"]
    assert not any(args[:2] == ["vagrant", "up"] for args, _, _ in commands)


def test_sigterm_during_pytest_writes_failure_and_cleans_up(gate_setup, monkeypatch):
    import signal
    _, reports, commands = gate_setup
    previous = run_preset._run_bounded_group
    def terminate(args, **kwargs):
        if isinstance(args, list) and "pytest" in args:
            os.kill(os.getpid(), signal.SIGTERM)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", terminate)
    with pytest.raises(SystemExit) as error:
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert error.value.code != 0
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "pytest"
    assert ["vagrant", "destroy", "-f"] in [entry[0] for entry in commands]


@pytest.mark.parametrize("gate", [False, True])
def test_match_sigterm_stops_after_current_preset_cleanup(gate_setup, monkeypatch, tmp_path, gate):
    import signal
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    def interrupt():
        os.kill(os.getpid(), signal.SIGTERM)
        return True
    monkeypatch.setattr(run_preset, "run_demo_preflight", interrupt)
    monkeypatch.setenv("KEEP_VMS", "1" if not gate else "0")
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    argv = ["run_preset.py", "--match", "*", "--report-dir", str(reports)]
    if gate:
        argv.append("--gate")
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(SystemExit) as error:
        run_preset.main()
    assert error.value.code != 0
    assert len([entry for entry in commands if entry[0][:2] == ["vagrant", "up"]]) == 1
    assert not between
    if gate:
        assert json.loads((reports / "alpha/verdict.json").read_text())["result"] == "FAIL"
        assert ["vagrant", "destroy", "-f"] in [entry[0] for entry in commands]
    assert not (reports / "beta/verdict.json").exists()


@pytest.mark.parametrize("mode", ["collect", "all_skip", "mixed", "passing"])
def test_ordinary_ci_requires_actual_passed_pytest_case(gate_setup, monkeypatch, mode):
    preset, reports, _ = gate_setup
    test_file = preset.parent / "test_cases/test_sample.py"
    test_file.write_text(
        'import pytest\n'
        + ('@pytest.mark.skip(reason="optional")\ndef test_skip(): pass\n' if mode in {"all_skip", "mixed"} else '')
        + ('def test_pass(): assert True\n' if mode != "all_skip" else '')
    )
    monkeypatch.setenv("CI", "1")
    monkeypatch.setenv("PYTEST_FILES", "test_cases/test_sample.py")
    monkeypatch.setenv("PYTEST_ARGS", "--collect-only" if mode == "collect" else "")
    if mode in {"collect", "all_skip"}:
        with pytest.raises(SystemExit):
            run_preset.run_preset("fixture", report_dir=reports)
    else:
        run_preset.run_preset("fixture", report_dir=reports)


def test_ordinary_ci_rejects_stale_or_missing_junit(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    monkeypatch.setenv("CI", "1")
    existing = reports / "fixture"
    existing.mkdir(parents=True)
    (existing / "junit.xml").write_text('<testsuite tests="1"><testcase name="test_old" classname="old"/></testsuite>')
    monkeypatch.setattr(run_preset, "_run_bounded_group", lambda *args, **kwargs: 0)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", report_dir=reports)
    assert not (existing / "junit.xml").exists()


def test_report_verifier_uses_runner_matching_and_checks_each_preset(gate_setup, monkeypatch, tmp_path):
    _, reports, _ = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.touch()
    beta.touch()
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None: [alpha, beta])
    for name in ("alpha", "beta"):
        path = reports / name
        path.mkdir(parents=True)
        (path / "pytest.log").write_text("passed")
        (path / "junit.xml").write_text('<testsuite tests="1"><testcase classname="test_x" name="test_ok"/></testsuite>')
    run_preset.verify_selected_reports("*", reports, False)
    (reports / "beta/junit.xml").write_text('<testsuite tests="1"><testcase classname="test_x" name="test_ok"><skipped/></testcase></testsuite>')
    with pytest.raises(SystemExit):
        run_preset.verify_selected_reports("*", reports, False)


@pytest.mark.parametrize("hosted", [True, False])
def test_dry_run_hosted_fails_but_local_diagnostic_survives(gate_setup, monkeypatch, hosted):
    _, reports, _ = gate_setup
    monkeypatch.setenv("DRY_RUN", "1")
    if hosted:
        monkeypatch.setenv("CI", "1")
        with pytest.raises(SystemExit):
            run_preset.run_preset("fixture", report_dir=reports)
    else:
        monkeypatch.delenv("CI", raising=False)
        monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
        run_preset.run_preset("fixture", report_dir=reports)


def test_ordinary_ci_redacts_real_pytest_failure_in_console_and_evidence(gate_setup, monkeypatch, capsys):
    preset, reports, _ = gate_setup
    token = "fixture-secret-r1-987654"
    monkeypatch.setenv("CI", "1")
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", token)
    monkeypatch.setenv("PYTEST_FILES", "test_cases/test_sample.py")
    monkeypatch.setenv("PYTEST_ARGS", "")
    (preset.parent / "test_cases/test_sample.py").write_text(
        'import os\ndef test_failure():\n    print(os.environ["JOBLENS_TRIGGER_TOKEN"])\n'
        '    assert False, os.environ["JOBLENS_TRIGGER_TOKEN"]\n'
    )
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", report_dir=reports)
    output = capsys.readouterr()
    assert token not in output.out + output.err
    assert token not in (reports / "fixture/pytest.log").read_text()
    assert token not in (reports / "fixture/junit.xml").read_text()


def test_pytest_timeout_reaps_blocking_descendant_before_verdict(gate_setup, monkeypatch):
    import time
    preset, reports, _ = gate_setup
    pidfile = preset.parent / "child.pid"
    (preset.parent / "test_cases/test_sample.py").write_text(
        'import os, subprocess, time\n'
        'def test_work():\n'
        '    p = subprocess.Popen(["sleep", "30"])\n'
        f'    open({str(pidfile)!r}, "w").write(str(p.pid))\n'
        '    time.sleep(30)\n'
    )
    preset.write_text(yaml.safe_dump({"joblens": {"rpm_path": "rpms/joblens-[0-9]*.rpm"}, "tests": {"required_cases": ["test_cases/test_sample.py::test_work"]}}))
    monkeypatch.setattr(run_preset, "PYTEST_TIMEOUT", 1.0, raising=False)
    started = time.monotonic()
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert time.monotonic() - started < 8
    assert verdict(reports)["result"] == "FAIL"
    pid = int(pidfile.read_text())
    # A zombie is already stopped and cannot perform I/O; allow its external init to reap it.
    proc = Path(f"/proc/{pid}/stat")
    if proc.exists():
        state = proc.read_text().split()[2]
        if state != "Z":
            os.kill(pid, 9)  # Only the sleep created by this test.
        assert state == "Z"


def test_pytest_interruption_stops_descendant_before_cleanup(gate_setup, monkeypatch):
    import signal
    import threading
    import time
    preset, reports, _ = gate_setup
    pidfile = preset.parent / "interrupt-child.pid"
    (preset.parent / "test_cases/test_sample.py").write_text(
        'import subprocess, time\n'
        'def test_work():\n'
        '    p = subprocess.Popen(["sleep", "30"])\n'
        f'    open({str(pidfile)!r}, "w").write(str(p.pid))\n'
        '    time.sleep(30)\n'
    )
    preset.write_text(yaml.safe_dump({"joblens": {"rpm_path": "rpms/joblens-[0-9]*.rpm"}, "tests": {"required_cases": ["test_cases/test_sample.py::test_work"]}}))
    finished = threading.Event()
    def interrupt_when_ready():
        if not finished.wait(0.05):
            deadline = time.monotonic() + 5
            while not pidfile.exists() and time.monotonic() < deadline:
                if finished.wait(0.02):
                    return
            if pidfile.exists() and not finished.is_set():
                os.kill(os.getpid(), signal.SIGTERM)
    sender = threading.Thread(target=interrupt_when_ready)
    sender.start()
    try:
        with pytest.raises(SystemExit):
            run_preset.run_preset("fixture", gate=True, report_dir=reports)
    finally:
        finished.set()
        sender.join(timeout=6)
    assert verdict(reports)["result"] == "FAIL"
    pid = int(pidfile.read_text())
    proc = Path(f"/proc/{pid}/stat")
    if proc.exists():
        state = proc.read_text().split()[2]
        if state != "Z":
            os.kill(pid, 9)
        assert state == "Z"


def test_destroy_has_bounded_timeout_and_retains_failure(gate_setup, monkeypatch):
    _, reports, _ = gate_setup
    previous = run_preset.subprocess.run
    observed = []
    def blocked(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            observed.append(kwargs.get("timeout"))
            raise subprocess.TimeoutExpired(args, kwargs.get("timeout", 0))
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", blocked)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    result = verdict(reports)
    assert result["result"] == "FAIL" and result["cleanup_failed"]
    assert observed and observed[0] is not None and 0 < observed[0] <= 120


def test_destroy_timeout_stops_real_substitute_process_group(gate_setup, monkeypatch, tmp_path):
    import time
    _, reports, _ = gate_setup
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    pidfile = tmp_path / "destroy-child.pid"
    program = fake_bin / "vagrant"
    program.write_text(f'#!/bin/sh\nsleep 30 &\necho $! > "{pidfile}"\nwait\n')
    program.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}:{os.environ['PATH']}")
    monkeypatch.setattr(run_preset, "DESTROY_TIMEOUT", 1.0)
    previous = run_preset._run_bounded_group
    def use_substitute(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            return REAL_GROUP(args, **kwargs)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", use_substitute)
    started = time.monotonic()
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert time.monotonic() - started < 8
    assert verdict(reports)["cleanup_failed"] is True
    pid = int(pidfile.read_text())
    proc = Path(f"/proc/{pid}/stat")
    if proc.exists():
        state = proc.read_text().split()[2]
        if state != "Z":
            os.kill(pid, 9)
        assert state == "Z"


def test_startup_timeout_kills_descendants_before_destroy(gate_setup, monkeypatch, tmp_path):
    preset, reports, _ = gate_setup
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    pidfile = tmp_path / "startup-child.pid"
    program = fake_bin / "vagrant"
    program.write_text(f'#!/bin/sh\nsleep 30 &\necho $! > "{pidfile}"\nwait\n')
    program.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}:{os.environ['PATH']}")
    previous_run = run_preset.subprocess.run
    def short_start(args, **kwargs):
        if args[:2] == ["vagrant", "up"]:
            kwargs["timeout"] = 1
            return REAL_RUN(args, **kwargs)
        return previous_run(args, **kwargs)
    monkeypatch.setattr(run_preset.subprocess, "run", short_start)
    previous_group = run_preset._run_bounded_group
    observed = []
    def inspect_destroy(args, **kwargs):
        if args[:2] == ["vagrant", "up"]:
            return REAL_GROUP(args, **kwargs)
        if args == ["vagrant", "destroy", "-f"]:
            proc = Path(f"/proc/{int(pidfile.read_text())}/stat")
            state = proc.read_text().split()[2] if proc.exists() else "gone"
            observed.append(state)
            if state not in {"Z", "gone"}:
                os.kill(int(pidfile.read_text()), 9)
            return 0
        return previous_group(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", inspect_destroy)
    monkeypatch.setattr(run_preset, "VAGRANT_UP_TIMEOUT", 1, raising=False)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    assert verdict(reports)["failure_stage"] == "vm_start"
    assert observed and observed[0] in {"Z", "gone"}


def test_startup_sigterm_stops_group_before_destroy(gate_setup, monkeypatch, tmp_path):
    import signal
    import threading
    import time
    _, reports, _ = gate_setup
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    pidfile = tmp_path / "startup-interrupt-child.pid"
    program = fake_bin / "vagrant"
    program.write_text(f'#!/bin/sh\nsleep 30 &\necho $! > "{pidfile}"\nwait\n')
    program.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}:{os.environ['PATH']}")
    previous = run_preset._run_bounded_group
    observed = []
    def stubbed_group(args, **kwargs):
        if args[:2] == ["vagrant", "up"]:
            return REAL_GROUP(args, **kwargs)
        if args == ["vagrant", "destroy", "-f"]:
            proc = Path(f"/proc/{int(pidfile.read_text())}/stat")
            state = proc.read_text().split()[2] if proc.exists() else "gone"
            observed.append(state)
            if state not in {"Z", "gone"}:
                os.kill(int(pidfile.read_text()), 9)
            return 0
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", stubbed_group)
    finished = threading.Event()
    def interrupt():
        deadline = time.monotonic() + 5
        while not pidfile.exists() and time.monotonic() < deadline:
            if finished.wait(0.02):
                return
        if pidfile.exists() and not finished.is_set():
            os.kill(os.getpid(), signal.SIGTERM)
    sender = threading.Thread(target=interrupt)
    sender.start()
    try:
        with pytest.raises(SystemExit):
            run_preset.run_preset("fixture", gate=True, report_dir=reports)
    finally:
        finished.set()
        sender.join(timeout=6)
    assert verdict(reports)["failure_stage"] == "vm_start"
    assert observed and observed[0] in {"Z", "gone"}


def test_workflow_retries_only_recorded_private_destroy_state(gate_setup, monkeypatch, tmp_path):
    import yaml
    _, reports, _ = gate_setup
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    previous = run_preset._run_bounded_group
    states = []
    def fail_once(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            states.append(Path(kwargs["env"]["VAGRANT_DOTFILE_PATH"]))
            raise subprocess.CalledProcessError(9, args)
        return previous(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_once)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    assert handoff.read_text().strip() == str(states[0])
    saved = json.loads((states[0] / "cleanup-topology.json").read_text())
    assert saved["BOX_VERSION"] == "9.1" and saved["BOOT_TIMEOUT"] == "99"
    assert "JOBLENS_TRIGGER_TOKEN" not in saved
    workflow = yaml.safe_load((INTEGRATION.parents[1] / ".github/workflows/integration-test.yml").read_text())
    steps = workflow["jobs"]["integration-test"]["steps"]
    cleanup = next(item for item in steps if item.get("id") == "cleanup_vms")
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    log = tmp_path / "retry.log"
    fake = fake_bin / "vagrant"
    fake.write_text('#!/bin/sh\n'
                    ': "${JOBLENS_NODES:?}" "${CONTROLLER_BOX:?}" "${CONTROLLER_CPUS:?}" '
                    '"${CONTROLLER_MEMORY:?}" "${CONTROLLER_DISK:?}" "${CONTROLLER_IP:?}" '
                    '"${WORKER_BOX:?}" "${WORKER_CPUS:?}" "${WORKER_MEMORY:?}" '
                    '"${WORKER_DISK:?}" "${WORKER_IP:?}" "${BOX_VERSION:?}" "${BOOT_TIMEOUT:?}"\n'
                    'printf "%s\\n%s\\n" "$VAGRANT_DOTFILE_PATH" "$*" > "$RETRY_LOG"\n')
    fake.chmod(0o755)
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("CONTROLLER_", "WORKER_", "JOBLENS_NODES", "BOX_VERSION", "BOOT_TIMEOUT"))}
    env.update(PATH=f"{fake_bin}:{os.environ['PATH']}", RETRY_LOG=str(log),
               JOBLENS_GATE_CLEANUP_HANDOFF=str(handoff), KEEP_VMS="0", STRICT_GATE="1",
               PYTHONPATH=os.pathsep.join(sys.path))
    (tmp_path / "run_preset.py").symlink_to(INTEGRATION / "run_preset.py")
    result = REAL_RUN(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", cleanup["run"]],
                      cwd=tmp_path, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    # The symlinked test entry resolves its code directory, but only this handoff state is passed.
    assert log.read_text().splitlines() == [str(states[0]), "destroy -f"]
    assert verdict(reports)["result"] == "FAIL"


def test_private_cleanup_rejects_non_topology_environment_before_running_command(tmp_path, monkeypatch):
    state = tmp_path / "state"
    state.mkdir()
    data = {"JOBLENS_NODES": "controller", "CONTROLLER_BOX": "x", "CONTROLLER_CPUS": "1",
            "CONTROLLER_MEMORY": "1024", "CONTROLLER_DISK": "10", "CONTROLLER_IP": "192.0.2.1",
            "PATH": "/attacker"}
    (state / "cleanup-topology.json").write_text(json.dumps(data))
    called = []
    monkeypatch.setattr(run_preset, "_run_bounded_group", lambda *args, **kwargs: called.append(args))
    with pytest.raises(SystemExit):
        run_preset.retry_private_cleanup(state)
    assert not called


def test_provisioning_child_output_is_sanitized_before_publication(gate_setup, monkeypatch, capsys):
    _, reports, _ = gate_setup
    token = "r1-provision-secret-1234"
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", token)
    def fail(node, command, check=True):
        print(f"setup output {token}")
        raise subprocess.CalledProcessError(23, "stub")
    monkeypatch.setattr(run_preset, "vagrant_ssh", fail)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    captured = capsys.readouterr()
    assert token not in captured.out + captured.err
    assert token not in (reports / "fixture/diagnostics.log").read_text()


def test_strict_evidence_with_redaction_collision_fails_closed(gate_setup, monkeypatch):
    preset, reports, _ = gate_setup
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", "condor")
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert verdict(reports)["result"] == "FAIL"
    for path in (reports / "fixture").iterdir():
        if path.is_file():
            assert "condor" not in path.read_text()
