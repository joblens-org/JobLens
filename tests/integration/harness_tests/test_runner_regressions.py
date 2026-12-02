"""Exercise run_preset itself while replacing all external VM operations."""

import subprocess
import sys
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

import run_preset
from test_gate_runner import gate_setup, REAL_RUN  # noqa: F401
from test_m3_collection_helpers import utils  # noqa: F401


INTEGRATION = Path(__file__).resolve().parents[1]
REAL_PREPARE_ENVIRONMENT = run_preset.prepare_environment


@pytest.fixture
def filewriter_schema(utils, monkeypatch):
    monkeypatch.setitem(sys.modules, "test_cases.utils", utils)
    spec = importlib.util.spec_from_file_location("ordinary_filewriter_schema",
                                                 INTEGRATION / "test_cases/test_04_filewriter_schema.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_filewriter_existing_output_is_read_privileged_at_fixed_path(filewriter_schema, monkeypatch):
    output = '{"process_data":[]}\n{"process_data":[]}\n'
    commands = []

    class Worker:
        def run(self, command, **kwargs):
            raise AssertionError("ordinary SSH user cannot read protected output")

        def read_text(self, path):
            raise AssertionError("ordinary SSH cat cannot read protected output")

        def sudo(self, command, **kwargs):
            commands.append(command)
            assert command in ("test -f /var/log/joblens/output.log", "cat /var/log/joblens/output.log")
            return SimpleNamespace(ok=True, stdout=output if command.startswith("cat ") else "")

    monkeypatch.setattr(filewriter_schema, "submit_condor_job", lambda *args, **kwargs:
                        pytest.fail("existing samples must not submit a job"), raising=False)
    monkeypatch.setattr(filewriter_schema, "submit_slurm_job", lambda *args, **kwargs:
                        pytest.fail("existing samples must not submit a job"), raising=False)
    assert filewriter_schema._ensure_text_output(Worker(), object(), object()) == output
    assert commands == ["test -f /var/log/joblens/output.log", "cat /var/log/joblens/output.log"]
    filewriter_schema.test_text_file_exists_and_nonempty(Worker(), object(), object())


@pytest.mark.parametrize("legacy_readable", [False, True])
def test_filewriter_empty_output_submits_condor_then_waits_for_condor_samples(
        filewriter_schema, utils, monkeypatch, legacy_readable):
    record = {"process_data": [{"pid": 123, "name": "sleep", "cpuPercent": 1.0,
                                "memoryPercent": 0.1, "numThreads": 1}],
              "_writer_name": "file_writer", "_writer_config_name": "default",
              "_collector_name": "cpumem_collector", "_job_id": 7, "_timestamp": 1}
    output = json.dumps(record) + "\n" + json.dumps(record) + "\n"
    events = []
    attempts = 0
    job_queries = 0

    def sample_text():
        nonlocal attempts
        attempts += 1
        return "" if attempts == 1 else json.dumps(record) + "\n" if attempts == 2 else output

    class Worker:
        def run(self, command, **kwargs):
            assert legacy_readable, "must not read output as the unprivileged user"
            assert command == "test -f /var/log/joblens/output.log"
            return SimpleNamespace(ok=True, stdout="")

        def read_text(self, path):
            assert legacy_readable, "must not read output as the unprivileged user"
            assert path == "/var/log/joblens/output.log"
            return sample_text()

        def sudo(self, command, **kwargs):
            assert command in ("test -f /var/log/joblens/output.log", "cat /var/log/joblens/output.log")
            if command.startswith("cat "):
                return SimpleNamespace(ok=True, stdout=sample_text())
            return SimpleNamespace(ok=True, stdout="")

    class API:
        def jobs(self):
            nonlocal job_queries
            job_queries += 1
            events.append("jobs")
            jobs = [{"subtype": "Slurm"}]
            if job_queries > 1:
                jobs.append({"subtype": "Condor"})
            return SimpleNamespace(status_code=200, json=lambda: {"jobs": jobs})

    class Controller:
        def sudo(self, command, **kwargs):
            assert command in ("cat > /tmp/test_job.sub", "chmod 644 /tmp/test_job.sub")
            if "in_stream" in kwargs:
                assert "arguments = 180\n" in kwargs["in_stream"].read()
            return SimpleNamespace(ok=True, stdout="")

        def run(self, command, **kwargs):
            assert "condor_submit /tmp/test_job.sub" in command
            events.append("condor-submit")
            return SimpleNamespace(ok=True, stdout="1 job(s) submitted to cluster 42.\n")

    monkeypatch.setattr(filewriter_schema, "submit_slurm_job", lambda *args, **kwargs:
                        pytest.fail("batch-only Slurm must not be used"), raising=False)
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    assert filewriter_schema._ensure_text_output(Worker(), Controller(), API()) == output
    assert events == ["condor-submit", "jobs", "jobs"]
    assert attempts == 3 and utils.OWNED_CONDOR_JOBS == {"42"}
    assert len(filewriter_schema._json_records(output)) == 2
    for name in (
        "test_output_lines_are_json_dump_strings",
        "test_cpumem_dump_contains_process_data",
        "test_cpumem_dump_contains_process_items",
        "test_cpumem_dump_contains_pid_field",
        "test_cpumem_dump_contains_cpu_field",
        "test_cpumem_dump_contains_memory_field",
        "test_cpumem_dump_contains_thread_field",
        "test_cpumem_output_contains_v2_context_fields",
        "test_cpumem_v2_context_field_types",
        "test_v2_context_does_not_break_v1_data_structure",
        "test_v2_context_fields_not_in_non_cpumem_records",
    ):
        getattr(filewriter_schema, name)(Worker(), Controller(), API())


def test_filewriter_nonempty_slurm_only_never_satisfies_condor_wait(filewriter_schema, monkeypatch):
    reads = []
    class Worker:
        def sudo(self, command, **kwargs):
            reads.append(command)
            return SimpleNamespace(ok=True, stdout="")
    class API:
        def jobs(self):
            return SimpleNamespace(status_code=200, json=lambda: {"jobs": [{"subtype": "Slurm"}]})
    monkeypatch.setattr(filewriter_schema, "submit_condor_job", lambda *args, **kwargs: "42")
    # Run the real predicate once with no synthetic time budget or network wait.
    def once(check, **kwargs):
        return check()
    monkeypatch.setattr(filewriter_schema, "retry_with_backoff", once)
    with pytest.raises(RuntimeError, match="Condor"):
        filewriter_schema._ensure_text_output(Worker(), object(), API())
    assert reads == ["test -f /var/log/joblens/output.log", "cat /var/log/joblens/output.log"]


@pytest.mark.parametrize("failure", ["missing", "cat-error", "too-few-lines"])
def test_filewriter_read_errors_or_insufficient_records_never_pass(filewriter_schema, monkeypatch, failure):
    calls = []

    class Worker:
        def sudo(self, command, **kwargs):
            calls.append(command)
            if command.startswith("test -f"):
                return SimpleNamespace(ok=failure != "missing", stdout="")
            output = '{"process_data":[]}\n'
            if failure == "cat-error":
                output *= 2  # Failed cat with plausible content must still be rejected.
            return SimpleNamespace(ok=failure != "cat-error", stdout=output)

    monkeypatch.setattr(filewriter_schema, "submit_condor_job", lambda *a, **k: "unknown", raising=False)
    monkeypatch.setattr(filewriter_schema, "submit_slurm_job", lambda *a, **k: "unknown", raising=False)
    with pytest.raises(Exception):
        filewriter_schema._ensure_text_output(Worker(), object(), object())
    assert calls[0] == "test -f /var/log/joblens/output.log"
    assert len(calls) == (1 if failure == "missing" else 2)


def _workflow_cleanup(tmp_path, handoff, *, keep="0", expected_box="fake/box"):
    import yaml
    workflow = yaml.safe_load((INTEGRATION.parents[1] / ".github/workflows/integration-test.yml").read_text())
    cleanup = next(item for item in workflow["jobs"]["integration-test"]["steps"]
                   if item.get("id") == "cleanup_vms")
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir(exist_ok=True)
    log = tmp_path / "vagrant.log"
    fake = fake_bin / "vagrant"
    fake.write_text('#!/bin/bash\n'
                    'printf "%s|%s|%s|%s|%s\\n" "$*" "${VAGRANT_DOTFILE_PATH:-shared}" '
                    '"${CONTROLLER_BOX:-missing}" "${WORKER_BOX:-missing}" "${JOBLENS_TRIGGER_TOKEN:-none}" >> "$RETRY_LOG"\n'
                    '[[ "$*" == "destroy -f" && "${CONTROLLER_BOX:-}" == "$EXPECTED_BOX" ]]\n')
    fake.chmod(0o755)
    entry = tmp_path / "run_preset.py"
    if not entry.exists():
        entry.symlink_to(INTEGRATION / "run_preset.py")
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("CONTROLLER_", "WORKER_", "JOBLENS_NODES", "BOX_VERSION", "BOOT_TIMEOUT"))
           and key != "JOBLENS_TRIGGER_TOKEN"}
    env.update(PATH=f"{fake_bin}:{os.environ['PATH']}", RETRY_LOG=str(log), EXPECTED_BOX=expected_box,
               JOBLENS_GATE_CLEANUP_HANDOFF=str(handoff), KEEP_VMS=keep, STRICT_GATE="0",
               PYTHONPATH=os.pathsep.join(sys.path))
    result = REAL_RUN(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", cleanup["run"]],
                      cwd=tmp_path, env=env, capture_output=True, text=True, timeout=15)
    return result, log


@pytest.fixture
def ordinary_child_success(gate_setup, monkeypatch):
    """Preserve orchestration but replace the unrelated guest pytest child."""
    prior = run_preset._run_bounded_group
    def group(args, **kwargs):
        if isinstance(args, list) and "pytest" in args:
            Path(kwargs["env"]["JOBLENS_TEST_CLEANUP_STATUS"]).write_text("clean\n")
            return 0
        return prior(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", group)
    return gate_setup


def test_ordinary_hosted_success_cleanup_never_touches_shared_state(ordinary_child_success, monkeypatch, tmp_path):
    _, reports, commands = ordinary_child_success
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    shared = tmp_path / ".vagrant"
    shared.mkdir()
    (shared / "unrelated").write_text("keep")
    states = []
    original = run_preset._run_bounded_group
    def track(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            states.append(kwargs["env"].get("VAGRANT_DOTFILE_PATH"))
        return original(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", track)
    run_preset.run_preset("fixture", report_dir=reports)
    assert len(states) == 1 and states[0] and states[0] != str(shared)
    assert not Path(states[0]).exists()
    result, log = _workflow_cleanup(tmp_path, handoff)
    assert result.returncode == 0, result.stdout + result.stderr
    assert not log.exists()
    assert (shared / "unrelated").read_text() == "keep"


def test_ordinary_workflow_cleanup_empty_handoff_never_falls_back_to_shared_state(tmp_path):
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    shared = tmp_path / ".vagrant"
    shared.mkdir()
    (shared / "unrelated").write_text("keep")
    result, log = _workflow_cleanup(tmp_path, handoff)
    assert result.returncode == 0, result.stdout + result.stderr
    assert not log.exists()
    assert (shared / "unrelated").read_text() == "keep"


def test_ordinary_hosted_failed_destroy_hands_off_and_workflow_retries_exact_state(gate_setup, monkeypatch, tmp_path):
    _, reports, _ = gate_setup
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", "cleanup-topology-must-not-save-this")
    shared = tmp_path / ".vagrant"
    shared.mkdir()
    (shared / "unrelated").write_text("keep")
    original = run_preset._run_bounded_group
    failed_states = []
    def fail_destroy(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            failed_states.append(kwargs["env"].get("VAGRANT_DOTFILE_PATH"))
            return 9
        return original(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_destroy)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", report_dir=reports)
    assert len(failed_states) == 1 and failed_states[0]
    assert handoff.read_text().splitlines() == failed_states
    topology = json.loads((Path(failed_states[0]) / "cleanup-topology.json").read_text())
    assert topology["CONTROLLER_BOX"] == topology["WORKER_BOX"] == "fake/box"
    assert topology["BOX_VERSION"] == "9.1" and topology["BOOT_TIMEOUT"] == "99"
    assert "JOBLENS_TRIGGER_TOKEN" not in topology
    result, log = _workflow_cleanup(tmp_path, handoff)
    assert result.returncode == 0, result.stdout + result.stderr
    assert log.read_text().splitlines() == [f"destroy -f|{failed_states[0]}|fake/box|fake/box|none"]
    assert (shared / "unrelated").read_text() == "keep"


def test_ordinary_hosted_failed_destroy_retries_with_topology_parsed_from_preset(gate_setup, monkeypatch, tmp_path):
    preset, reports, _ = gate_setup
    real_data = yaml.safe_load((INTEGRATION / "presets/alm9-default.yaml").read_text())
    preset.write_text(yaml.safe_dump(real_data))
    monkeypatch.setattr(run_preset, "prepare_environment", REAL_PREPARE_ENVIRONMENT)
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: False)
    monkeypatch.setattr(run_preset, "_provision_slurm_pair", lambda *args: None)
    original = run_preset._run_bounded_group
    def fail_destroy(args, **kwargs):
        return 9 if args == ["vagrant", "destroy", "-f"] else original(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_destroy)
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", report_dir=reports)
    state = Path(handoff.read_text().strip())
    topology = json.loads((state / "cleanup-topology.json").read_text())
    assert topology["CONTROLLER_BOX"] == topology["WORKER_BOX"] == "almalinux/9"
    assert topology["CONTROLLER_IP"] == "192.168.56.10"
    assert topology["WORKER_IP"] == "192.168.56.20"
    result, log = _workflow_cleanup(tmp_path, handoff, expected_box="almalinux/9")
    assert result.returncode == 0, result.stdout + result.stderr
    assert log.read_text().splitlines() == [f"destroy -f|{state}|almalinux/9|almalinux/9|none"]


def test_ordinary_hosted_match_assigns_distinct_state_to_each_disposable_preset(
        ordinary_child_success, monkeypatch, tmp_path):
    preset, reports, commands = ordinary_child_success
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    starts = []
    original = run_preset._run_bounded_group
    def capture(args, **kwargs):
        if args[:2] == ["vagrant", "up"]:
            state = Path(kwargs["env"]["VAGRANT_DOTFILE_PATH"])
            starts.append((state, json.loads((state / "cleanup-topology.json").read_text())))
        return original(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", capture)
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    run_preset.main()
    assert len(starts) == 2 and starts[0][0] != starts[1][0]
    assert all(data["CONTROLLER_BOX"] == "fake/box" for _, data in starts)
    assert all(not path.exists() for path, _ in starts)
    assert not handoff.exists()
    assert len([args for args, _, _ in commands if args == ["vagrant", "destroy", "-f"]]) == 2


@pytest.mark.parametrize("mode", ["keep-env", "skip-up", "skip-destroy"])
def test_ordinary_debug_modes_retain_existing_state_without_workflow_destroy(ordinary_child_success, monkeypatch, tmp_path, mode):
    _, reports, commands = ordinary_child_success
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    shared = tmp_path / ".vagrant"
    shared.mkdir()
    (shared / "unrelated").write_text("keep")
    monkeypatch.setenv("VAGRANT_DOTFILE_PATH", str(shared))
    if mode == "keep-env":
        monkeypatch.setenv("KEEP_VMS", "1")
    run_preset.run_preset("fixture", report_dir=reports,
                          skip_vagrant_up=mode == "skip-up", skip_vagrant_destroy=mode == "skip-destroy")
    assert not handoff.exists()
    if mode != "skip-up":
        assert not any(args == ["vagrant", "destroy", "-f"] for args, _, _ in commands)
    assert os.environ["VAGRANT_DOTFILE_PATH"] == str(shared)
    assert all(kwargs["env"]["VAGRANT_DOTFILE_PATH"] == str(shared)
               for args, kwargs, _ in commands
               if args[:2] == ["vagrant", "up"] or args == ["vagrant", "destroy", "-f"])
    result, log = _workflow_cleanup(tmp_path, handoff, keep="1" if mode == "keep-env" else "0")
    assert result.returncode == 0, result.stdout + result.stderr
    assert not log.exists()
    assert (shared / "unrelated").read_text() == "keep"


@pytest.mark.parametrize("with_report", [False, True])
def test_ordinary_hosted_match_stops_after_failed_destroy_even_if_test_also_failed(
        gate_setup, monkeypatch, tmp_path, with_report):
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    handoff = tmp_path / "handoff"
    Path(str(handoff) + ".armed").mkdir()
    monkeypatch.setenv("JOBLENS_GATE_CLEANUP_HANDOFF", str(handoff))
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: False)
    original = run_preset._run_bounded_group
    def fail_destroy(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            return 9
        return original(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_destroy)
    argv = ["run_preset.py", "--match", "*"]
    if with_report:
        argv += ["--report-dir", str(reports)]
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(SystemExit):
        run_preset.main()
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 1
    assert len(handoff.read_text().splitlines()) == 1


def test_ordinary_local_without_handoff_keeps_existing_state(ordinary_child_success, monkeypatch, tmp_path):
    _, reports, commands = ordinary_child_success
    monkeypatch.delenv("JOBLENS_GATE_CLEANUP_HANDOFF", raising=False)
    shared = tmp_path / ".vagrant"
    shared.mkdir()
    monkeypatch.setenv("VAGRANT_DOTFILE_PATH", str(shared))
    run_preset.run_preset("fixture", report_dir=reports)
    vm_commands = [(args, kwargs) for args, kwargs, _ in commands
                   if args[:2] == ["vagrant", "up"] or args == ["vagrant", "destroy", "-f"]]
    assert len(vm_commands) == 2
    assert all(kwargs["env"]["VAGRANT_DOTFILE_PATH"] == str(shared) for _, kwargs in vm_commands)
    assert shared.is_dir() and os.environ["VAGRANT_DOTFILE_PATH"] == str(shared)


def test_ordinary_local_match_keeps_existing_continuation_after_destroy_failure(gate_setup, monkeypatch, tmp_path):
    preset, reports, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    monkeypatch.delenv("JOBLENS_GATE_CLEANUP_HANDOFF", raising=False)
    monkeypatch.setattr(run_preset, "run_demo_preflight", lambda: False)
    original = run_preset._run_bounded_group
    def fail_destroy(args, **kwargs):
        return 9 if args == ["vagrant", "destroy", "-f"] else original(args, **kwargs)
    monkeypatch.setattr(run_preset, "_run_bounded_group", fail_destroy)
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*", "--report-dir", str(reports)])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 2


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
