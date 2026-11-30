"""Offline regressions for the three whole-review wiring findings."""

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import run_preset
import yaml
from fabric import Connection
from invoke import Result

from test_gate_runner import gate_setup  # noqa: F401
from test_m3_collection_helpers import utils  # noqa: F401
from test_m3_r2 import _conftest


ROOT = Path(__file__).resolve().parents[3]
REAL_PREFLIGHT = run_preset.run_demo_preflight


@pytest.fixture
def fabric_scheduler(utils, monkeypatch):
    """Use real Fabric/Invoke and RemoteClient; replace only the SSH channel."""
    import threading

    from fabric.runners import Result as FabricResult

    commands = []
    results = []
    state = {"scheduler": "condor", "entry": "ordinary", "submit_code": 0,
             "query_code": 0, "query_output": ""}

    class Channel:
        def __init__(self):
            self.ready = threading.Event()
            self.closed = threading.Event()
            self.output = b""
            self.code = 0

        def exec_command(self, command):
            commands.append(command)
            if "condor_submit" in command or "sbatch " in command:
                if state["scheduler"] == "condor":
                    output = ("42.0 - 42.0\n" if state["entry"] == "gate" else
                              "1 job(s) submitted to cluster 42.\n")
                else:
                    output = "42;cluster\n" if state["entry"] == "gate" else "Submitted batch job 42\n"
                self.output = output.encode()
                self.code = state["submit_code"]
            elif "condor_q " in command or "squeue " in command:
                self.output = state["query_output"].encode()
                self.code = state["query_code"]
            self.ready.set()

        def recv(self, count):
            if self.output:
                output, self.output = self.output, b""
                return output
            return b""

        def recv_stderr(self, count):
            return b""

        def exit_status_ready(self):
            return self.ready.is_set()

        def recv_exit_status(self):
            return self.code

        def sendall(self, data):
            return None

        def shutdown_write(self):
            return None

        def close(self):
            self.closed.set()

    class RecordingConnection(Connection):
        def run(self, *args, **kwargs):
            result = super().run(*args, **kwargs)
            results.append(result)
            return result

        def sudo(self, *args, **kwargs):
            result = super().sudo(*args, **kwargs)
            results.append(result)
            return result

    connection = RecordingConnection("controller.invalid")
    connection.config.runners.remote = utils._PhaseRemote
    connection.config.run.warn = True
    connection.config.run.in_stream = False
    monkeypatch.setattr(connection, "open", lambda: None)
    monkeypatch.setattr(connection, "create_session", Channel)
    client = object.__new__(utils.RemoteClient)
    client._conn = connection

    def check_results():
        assert results and all(isinstance(result, (Result, FabricResult)) for result in results)

    return SimpleNamespace(client=client, state=state, commands=commands, results=results,
                           check_results=check_results)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
@pytest.mark.parametrize("entry", ["ordinary", "gate"])
def test_nonzero_submit_with_valid_id_remains_unconfirmed(
    utils, monkeypatch, tmp_path, fabric_scheduler, scheduler, entry):
    config = _conftest(utils, monkeypatch)
    assert fabric_scheduler.client._conn.config.run.warn is True
    marker = tmp_path / "clean"
    monkeypatch.setenv("JOBLENS_TEST_CLEANUP_STATUS", str(marker))
    fabric_scheduler.state.update(scheduler=scheduler, entry=entry, submit_code=1)

    class Worker:
        def sudo(self, command, **kwargs):
            return Result(stdout="", exited=0)

    client = fabric_scheduler.client
    if entry == "gate":
        # Stop exactly before PID pairing; old code wrongly reaches this point.
        monkeypatch.setattr(utils, "wait_phase", lambda *args: True)
        try:
            utils.start_gate_workload(client, Worker(), scheduler)
        except (AssertionError, RuntimeError):
            pass
    else:
        submit = utils.submit_condor_job if scheduler == "condor" else utils.submit_slurm_job
        assert submit(client) == "unknown"
    fabric_scheduler.check_results()
    assert fabric_scheduler.results[-1].exited == 1
    assert len(utils.PENDING_SUBMISSIONS) == 1
    assert not utils.OWNED_CONDOR_JOBS and not utils.OWNED_SLURM_JOBS
    session = SimpleNamespace(exitstatus=0)
    config.pytest_sessionfinish(session, 0)
    assert not marker.exists() and session.exitstatus != 0
    assert not any("condor_rm" in command or "scancel" in command for command in fabric_scheduler.commands)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
@pytest.mark.parametrize("query_code,output,clean", [(1, "", False), (0, "42\n", False), (0, "", True)])
def test_queue_absence_requires_successful_empty_result(
    utils, monkeypatch, tmp_path, fabric_scheduler, scheduler, query_code, output, clean):
    config = _conftest(utils, monkeypatch)
    assert fabric_scheduler.client._conn.config.run.warn is True
    marker = tmp_path / "clean"
    monkeypatch.setenv("JOBLENS_TEST_CLEANUP_STATUS", str(marker))
    fabric_scheduler.state.update(scheduler=scheduler, query_code=query_code, query_output=output)
    owned = utils.OWNED_CONDOR_JOBS if scheduler == "condor" else utils.OWNED_SLURM_JOBS
    owned.add("42")
    monkeypatch.setattr(config, "RemoteClient", lambda host: fabric_scheduler.client)

    def bounded_once(phase, check, timeout):
        if not check():
            raise utils.PhaseTimeout(f"{phase}: unconfirmed")

    monkeypatch.setattr(utils, "wait_phase", bounded_once)
    session = SimpleNamespace(exitstatus=0)
    config.pytest_sessionfinish(session, 0)
    fabric_scheduler.check_results()
    assert fabric_scheduler.results[-1].exited == query_code
    assert marker.exists() is clean
    assert (session.exitstatus == 0) is clean
    assert (not owned) is clean
    assert any(("condor_rm 42" if scheduler == "condor" else "scancel 42") in cmd
               for cmd in fabric_scheduler.commands)
    assert not any("condor_rm -all" in cmd or "scancel -u" in cmd for cmd in fabric_scheduler.commands)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
@pytest.mark.parametrize("entry", ["ordinary", "gate"])
@pytest.mark.parametrize("reply", ["lost", "malformed"])
def test_unconfirmed_scheduler_submission_never_writes_clean(
        utils, monkeypatch, tmp_path, scheduler, entry, reply):
    config = _conftest(utils, monkeypatch)
    marker = tmp_path / "clean"
    monkeypatch.setenv("JOBLENS_TEST_CLEANUP_STATUS", str(marker))
    accepted = []
    commands = []

    class Controller:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=True)

        def run(self, command, **kwargs):
            commands.append(command)
            if "condor_submit" in command or "sbatch " in command:
                accepted.append(scheduler)  # Scheduler accepted, but SSH loses/corrupts its reply.
                if reply == "lost":
                    raise TimeoutError("submit reply lost")
                return SimpleNamespace(stdout="accepted without id\n", ok=True)
            return SimpleNamespace(stdout="", ok=True)

    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=True)

    controller = Controller()
    try:
        if entry == "gate":
            utils.start_gate_workload(controller, Worker(), scheduler)
        elif scheduler == "condor":
            utils.submit_condor_job(controller)
        else:
            utils.submit_slurm_job(controller)
    except (TimeoutError, AssertionError, IndexError):
        pass
    assert accepted == [scheduler]
    assert not utils.OWNED_CONDOR_JOBS and not utils.OWNED_SLURM_JOBS
    session = SimpleNamespace(exitstatus=0)
    config.pytest_sessionfinish(session, 0)
    assert not marker.exists()
    assert session.exitstatus != 0
    assert not any("condor_rm -all" in command or "scancel -u" in command for command in commands)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_later_known_submission_cannot_erase_earlier_unknown(utils, monkeypatch, tmp_path, scheduler):
    config = _conftest(utils, monkeypatch)
    marker = tmp_path / "clean"
    monkeypatch.setenv("JOBLENS_TEST_CLEANUP_STATUS", str(marker))
    commands = []
    count = 0

    class Controller:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=True)

        def run(self, command, **kwargs):
            nonlocal count
            commands.append(command)
            if "condor_submit" in command or "sbatch " in command:
                count += 1
                if count == 1:
                    raise TimeoutError("accepted but reply lost")
                output = "1 job(s) submitted to cluster 42.\n" if scheduler == "condor" else "Submitted batch job 42\n"
                return SimpleNamespace(stdout=output, ok=True)
            return SimpleNamespace(stdout="", ok=True)

        def close(self):
            pass

    controller = Controller()
    submit = utils.submit_condor_job if scheduler == "condor" else utils.submit_slurm_job
    with pytest.raises(TimeoutError):
        submit(controller)
    assert submit(controller) == "42"
    monkeypatch.setattr(config, "RemoteClient", lambda host: controller)
    session = SimpleNamespace(exitstatus=0)
    config.pytest_sessionfinish(session, 0)
    assert any(("condor_rm 42" if scheduler == "condor" else "scancel 42") in cmd for cmd in commands)
    assert not marker.exists()
    assert session.exitstatus != 0


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
@pytest.mark.parametrize("entry", ["ordinary", "gate"])
def test_exact_submit_id_is_registered_then_confirmed_clean(utils, monkeypatch, tmp_path, scheduler, entry):
    config = _conftest(utils, monkeypatch)
    marker = tmp_path / "clean"
    monkeypatch.setenv("JOBLENS_TEST_CLEANUP_STATUS", str(marker))
    commands = []

    class Controller:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=True)

        def run(self, command, **kwargs):
            commands.append(command)
            if "condor_submit" in command:
                value = "42.0 - 42.0\n" if entry == "gate" else "1 job(s) submitted to cluster 42.\n"
                return SimpleNamespace(stdout=value, ok=True)
            if "sbatch " in command:
                value = "42;cluster\n" if entry == "gate" else "Submitted batch job 42\n"
                return SimpleNamespace(stdout=value, ok=True)
            return SimpleNamespace(stdout="", ok=True)

        def close(self):
            pass

    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=True)

    controller = Controller()
    if entry == "gate":
        monkeypatch.setattr(utils, "wait_phase", lambda phase, check, timeout: True)
        utils.start_gate_workload(controller, Worker(), scheduler)
    elif scheduler == "condor":
        assert utils.submit_condor_job(controller) == "42"
    else:
        assert utils.submit_slurm_job(controller) == "42"
    monkeypatch.setattr(config, "RemoteClient", lambda host: controller)
    session = SimpleNamespace(exitstatus=0)
    config.pytest_sessionfinish(session, 0)
    assert marker.read_text() == "clean\n"
    assert session.exitstatus == 0
    assert any(("condor_rm 42" if scheduler == "condor" else "scancel 42") in cmd for cmd in commands)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_invalid_id_is_not_registered_or_cancelled(utils, monkeypatch, tmp_path, scheduler):
    config = _conftest(utils, monkeypatch)
    marker = tmp_path / "clean"
    monkeypatch.setenv("JOBLENS_TEST_CLEANUP_STATUS", str(marker))

    class Controller:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=True)

        def run(self, command, **kwargs):
            value = "1 job(s) submitted to cluster 42x.\n" if scheduler == "condor" else "Submitted batch job 42x\n"
            return SimpleNamespace(stdout=value, ok=True)

    submit = utils.submit_condor_job if scheduler == "condor" else utils.submit_slurm_job
    assert submit(Controller()) == "unknown"
    assert not utils.OWNED_CONDOR_JOBS and not utils.OWNED_SLURM_JOBS
    session = SimpleNamespace(exitstatus=0)
    config.pytest_sessionfinish(session, 0)
    assert not marker.exists() and session.exitstatus != 0


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
@pytest.mark.parametrize("reply", ["lost", "malformed", "nonzero"])
def test_preflight_unconfirmed_submission_is_cleanup_uncertain(monkeypatch, scheduler, reply):
    monkeypatch.setenv("HTCONDOR_ENABLED", "true" if scheduler == "condor" else "false")
    monkeypatch.setenv("SLURM_ENABLED", "true" if scheduler == "slurm" else "false")
    monkeypatch.setattr(run_preset, "_vagrant_capture", lambda *a, **kw: ("", ""))
    accepted = []
    commands = []

    def ssh(args, **kwargs):
        command = args[-1]
        commands.append(command)
        if command.startswith(("condor_submit", "sbatch ")):
            accepted.append(scheduler)
            if reply == "lost":
                raise subprocess.TimeoutExpired(args, 10)
            if reply == "nonzero":
                raise subprocess.CalledProcessError(255, args, output="", stderr="SSH lost")
            return subprocess.CompletedProcess(args, 0, stdout="accepted without id\n", stderr="")
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    with pytest.raises(run_preset.PreflightCleanupUncertain):
        REAL_PREFLIGHT()
    assert accepted == [scheduler]
    assert not any("condor_rm -all" in cmd or "scancel -u" in cmd for cmd in commands)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_lost_preflight_reply_stops_ordinary_match_without_report(gate_setup, monkeypatch, tmp_path, scheduler):
    preset, _, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    monkeypatch.setenv("HTCONDOR_ENABLED", "true" if scheduler == "condor" else "false")
    monkeypatch.setenv("SLURM_ENABLED", "true" if scheduler == "slurm" else "false")
    monkeypatch.setenv("KEEP_VMS", "1")
    monkeypatch.setattr(run_preset, "run_demo_preflight", REAL_PREFLIGHT)
    monkeypatch.setattr(run_preset, "_vagrant_capture", lambda *a, **kw: ("", ""))
    monkeypatch.setattr(run_preset, "_provision_slurm_pair", lambda *args: None)
    old_run = run_preset.subprocess.run
    accepted = []

    def ssh(args, **kwargs):
        if args[-1].startswith(("condor_submit", "sbatch ")):
            accepted.append(scheduler)
            raise subprocess.TimeoutExpired(args, 10)
        return old_run(args, **kwargs)

    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*"])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert accepted == [scheduler]
    assert not between
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 1


def test_pytest_unconfirmed_cleanup_stops_ordinary_match_without_report(gate_setup, monkeypatch, tmp_path):
    """Exercise the parent/child marker boundary; the child is only a failure fixture."""
    preset, _, commands = gate_setup
    alpha, beta = tmp_path / "alpha.yaml", tmp_path / "beta.yaml"
    alpha.write_text(preset.read_text())
    beta.write_text(preset.read_text())
    monkeypatch.setattr(run_preset, "find_presets", lambda name=None, pattern=None:
                        [alpha, beta] if pattern else [alpha if name == "alpha" else beta])
    monkeypatch.setenv("KEEP_VMS", "1")
    monkeypatch.setenv("PYTEST_FILES", "test_cases/test_sample.py")
    monkeypatch.setenv("PYTEST_ARGS", "")
    test = tmp_path / "test_cases/test_sample.py"
    test.write_text("def test_failed():\n    assert False, 'simulated submission failure'\n")
    fixture = tmp_path / "test_cases/conftest.py"
    fixture.write_text(fixture.read_text().split('@pytest.fixture(scope="session", autouse=True)')[0])
    between = []
    monkeypatch.setattr(run_preset, "cleanup_runtime_state", lambda reason: between.append(reason))
    monkeypatch.setattr(sys, "argv", ["run_preset.py", "--match", "*"])
    with pytest.raises(SystemExit):
        run_preset.main()
    assert not between
    assert len([args for args, _, _ in commands if args[:2] == ["vagrant", "up"]]) == 1


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
@pytest.mark.parametrize("source", ["preflight", "pytest"])
def test_strict_unknown_submit_diagnoses_before_one_destroy(gate_setup, monkeypatch, scheduler, source):
    """The pytest variant substitutes an unconfirmed marker, not a real guest submit."""
    _, reports, commands = gate_setup
    monkeypatch.setenv("HTCONDOR_ENABLED", "true" if scheduler == "condor" else "false")
    monkeypatch.setenv("SLURM_ENABLED", "true" if scheduler == "slurm" else "false")
    monkeypatch.setattr(run_preset, "_provision_slurm_pair", lambda *args: None)
    if source == "preflight":
        monkeypatch.setattr(run_preset, "run_demo_preflight", REAL_PREFLIGHT)
    else:
        monkeypatch.setattr(run_preset, "_owned_jobs_cleanup_confirmed",
                            lambda marker: order.append("unconfirmed") or False)
    monkeypatch.setattr(run_preset, "_vagrant_capture", lambda *a, **kw: ("", ""))
    order = []
    prior_run = run_preset.subprocess.run
    prior_group = run_preset._run_bounded_group

    def ssh(args, **kwargs):
        if args[-1].startswith(("condor_submit", "sbatch ")):
            order.append("accepted")
            raise subprocess.TimeoutExpired(args, 10)
        return prior_run(args, **kwargs)

    def group(args, **kwargs):
        if args == ["vagrant", "destroy", "-f"]:
            order.append("destroy")
        return prior_group(args, **kwargs)

    monkeypatch.setattr(run_preset.subprocess, "run", ssh)
    monkeypatch.setattr(run_preset, "_run_bounded_group", group)
    monkeypatch.setattr(run_preset, "_diagnose_scheduler", lambda *args: order.append("diagnose"))
    with pytest.raises(SystemExit):
        run_preset.run_preset("fixture", gate=True, report_dir=reports)
    assert order == (["accepted", "diagnose", "destroy"] if source == "preflight"
                     else ["unconfirmed", "diagnose", "destroy"])
    verdict = json.loads((reports / "fixture/verdict.json").read_text())
    assert verdict["result"] == "FAIL" and verdict["cleanup_failed"]
    assert len([args for args, _, _ in commands if args == ["vagrant", "destroy", "-f"]]) == 1


@pytest.mark.parametrize("ok,stdout,ready", [(True, "42: hash name pid2job\n", True),
                                              (False, "pid2job\n", False), (True, "", False)])
def test_ebpf_ready_requires_privileged_exact_pin_and_evidence(utils, monkeypatch, ok, stdout, ready):
    config = _conftest(utils, monkeypatch)
    calls = []

    class Worker:
        def run(self, command, **kwargs):
            raise AssertionError("non-root probe cannot prove BPF readiness")

        def sudo(self, command, **kwargs):
            calls.append(command)
            return SimpleNamespace(ok=ok, stdout=stdout)

    monkeypatch.setattr(config, "time", SimpleNamespace(monotonic=lambda: 0 if not calls else 2,
                                                       sleep=lambda _: None))
    if ready:
        config._wait_ebpf_ready(Worker(), timeout=1)
    else:
        with pytest.raises(RuntimeError, match="eBPF"):
            config._wait_ebpf_ready(Worker(), timeout=1)
    assert calls == ["bpftool map show pinned /sys/fs/bpf/joblens/pid2job"]


def test_ebpf_probe_stalled_handshake_is_bounded(utils, monkeypatch):
    import time

    config = _conftest(utils, monkeypatch)

    class Worker:
        def sudo(self, command, **kwargs):
            time.sleep(1)

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="eBPF"):
        config._wait_ebpf_ready(Worker(), timeout=0.08)
    assert time.monotonic() - started < 0.5


def test_registered_runner_consumes_long_ninja_output_without_sigpipe(tmp_path):
    catalog = yaml.safe_load((ROOT / "tests/gate/catalog.yaml").read_text())
    runner = "tests/integration/run_writer_retry_test.sh"
    assert any(row.get("kind") == "core_runner" and row.get("target") == runner for row in catalog["checks"])
    bindir, build = tmp_path / "bin", tmp_path / "build"
    bindir.mkdir()
    build.mkdir()
    calls = tmp_path / "calls"
    programs = {
        "ninja": ('#!/usr/bin/env python3\nimport signal, sys\n'
                  'signal.signal(signal.SIGPIPE, signal.SIG_DFL)\n'
                  'print("c++ -DFIRST=1 -o CMakeFiles/JobLens.dir/src/main.cpp.o")\n'
                  'for i in range(40000): print("c++ -DOTHER=1 -o object%06d.o" % i)\n'
                  'print("c++ -DWRONG=1 -o CMakeFiles/JobLens.dir/src/main.cpp.o")\n'
                  'print("fixture-link CMakeFiles/JobLens.dir/src/main.cpp.o -o JobLens -Wl,--as-needed")\n'),
        "c++": ('#!/bin/bash\nprintf "compile %s\\n" "$*" >> "$CALLS"\n'
                'while (($#)); do if [[ "$1" == -o ]]; then shift; : > "$1"; exit 0; fi; shift; done\nexit 1\n'),
        "fixture-link": ('#!/bin/bash\nprintf "link %s\\n" "$*" >> "$CALLS"\n'
                         'while (($#)); do if [[ "$1" == -o ]]; then shift; '
                         'printf "#!/bin/bash\\nprintf \\\"fixture test\\\\n\\\" >> \\\"\\$CALLS\\\"\\n" > "$1"; '
                         'chmod +x "$1"; exit 0; fi; shift; done\nexit 1\n'),
    }
    for name, text in programs.items():
        path = bindir / name
        path.write_text(text)
        path.chmod(0o755)
    env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}", CALLS=str(calls),
               CXX="c++", SKIP_BUILD="1", JOBLENS_GATE_FAST="1")
    result = subprocess.run(["bash", str(ROOT / runner), str(build)], env=env,
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, f"exit={result.returncode}; {result.stdout} {result.stderr}"
    observed = calls.read_text().splitlines()
    assert sum(line.startswith("compile ") for line in observed) == 2
    assert all("-DFIRST=1" in line and "-DWRONG=1" not in line
               for line in observed if line.startswith("compile "))
    assert observed.count("fixture test") == 2
