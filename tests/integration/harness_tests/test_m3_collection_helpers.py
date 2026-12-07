"""Local tests for scheduler-independent collection evidence."""

import importlib.util
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest
import requests


INTEGRATION = Path(__file__).resolve().parents[1]


@pytest.fixture
def utils(tmp_path, monkeypatch):
    import shutil
    root = tmp_path / "integration"
    cases = root / "test_cases"
    cases.mkdir(parents=True)
    runtime = root / ".runtime"
    runtime.mkdir()
    (runtime / "preset_env.json").write_text(json.dumps({
        "preset_name": "fixture", "controller": {"host": "controller", "ip": "127.0.0.1"},
        "worker": {"host": "worker", "ip": "127.0.0.1"},
        "trigger_url": "http://127.0.0.1:7592", "schedulers": {},
    }))
    shutil.copyfile(INTEGRATION / "test_cases/utils.py", cases / "utils.py")
    spec = importlib.util.spec_from_file_location("m3_test_utils", cases / "utils.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_workload_publishes_independent_live_parent_and_busy_child(tmp_path):
    evidence = tmp_path / "identity.json"
    workload = subprocess.Popen([sys.executable, str(INTEGRATION / "test_jobs/collection_gate_workload.py"),
                                 str(evidence), "15"])
    try:
        deadline = time.monotonic() + 5
        while not evidence.is_file() and time.monotonic() < deadline:
            time.sleep(0.02)
        data = json.loads(evidence.read_text())
        assert data["parent"]["pid"] == workload.pid
        child = data["worker"]
        assert child["pid"] != workload.pid
        assert int(Path(f"/proc/{child['pid']}/stat").read_text().split(") ", 1)[1].split()[19]) == child["start_ticks"]
        before = Path(f"/proc/{child['pid']}/stat").read_text().split(") ", 1)[1].split()
        time.sleep(0.25)
        after = Path(f"/proc/{child['pid']}/stat").read_text().split(") ", 1)[1].split()
        assert int(after[11]) + int(after[12]) > int(before[11]) + int(before[12])
        assert workload.poll() is None
    finally:
        workload.terminate()
        workload.wait(timeout=5)


def test_sample_progress_requires_same_job_pid_generation_and_increasing_windows(utils):
    def record(job, pid, start, ticks, timestamp):
        return {"_job_id": job, "_timestamp": timestamp, "process_data": [
            {"pid": pid, "starttime": start, "utime": ticks, "stime": 0}]}
    records = [record(8, 100, 50, 1, 1), record(9, 100, 50, 2, 2),
               record(8, 101, 50, 3, 3), record(8, 100, 51, 4, 4),
               record(8, 100, 50, 5, 5), record(8, 100, 50, 8, 6)]
    assert utils.sample_progress(records, 8, 100, 50) == [(1, 1), (5, 5), (6, 8)]
    with pytest.raises(AssertionError, match="sample"):
        utils.sample_progress(records[:4], 8, 100, 50)


def test_http_client_preserves_override_and_sets_bounded_default(utils, monkeypatch):
    captured = []
    client = utils.JobLensAPI("http://fixture")
    monkeypatch.setattr(client._session, "get", lambda *args, **kwargs: captured.append(kwargs))
    client.get("/one")
    client.get("/two", timeout=2)
    assert 0 < captured[0]["timeout"] <= 10
    assert captured[1]["timeout"] == 2


def test_exact_native_identity_never_selects_another_job_or_step(utils):
    identity = {"scheduler_type": "slurm", "clusterName": "farm", "JobNativeID": "42", "step_id": "3"}
    rows = [dict(identity, step_id="4"), dict(identity, clusterName="other"),
            dict(identity, JobNativeID="43"), dict(identity, JobID="700")]
    assert utils.exact_job_record(rows, identity)["JobID"] == "700"
    assert utils.exact_job_record(rows[:3], identity) is None
    with pytest.raises(AssertionError, match="ambiguous"):
        utils.exact_job_record([rows[3], rows[3]], identity)


def test_slurm_step_cgroup_accepts_members_in_distinct_leaves(utils):
    paths = {100: "0::/system.slice/slurmstepd.scope/job_42/step_3/slurm\n",
             101: "0::/system.slice/slurmstepd.scope/job_42/step_3/user/task_0\n"}
    assert utils.require_slurm_step_cgroup("42", "3", paths) == (
        "/system.slice/slurmstepd.scope/job_42/step_3"
    )


@pytest.mark.parametrize("path", [
    "0::/system.slice/slurmd.service\n",
    "0::/system.slice/slurmstepd.scope/job_42/step_30/user\n",
    "0::/system.slice/slurmstepd.scope/job_420/step_3/user\n",
    "5:cpuset:/system.slice/slurmstepd.scope/job_42/step_3/user\n",
    "0::/other.scope/job_42/step_3/user\n",
])
def test_slurm_step_cgroup_rejects_unscoped_or_mismatched_members(utils, path):
    with pytest.raises(AssertionError, match="Slurm test environment.*cgroup v2"):
        utils.require_slurm_step_cgroup("42", "3", {
            100: "0::/system.slice/slurmstepd.scope/job_42/step_3/slurm\n", 101: path,
        })


def test_incremental_file_read_fails_on_read_error_and_rejects_rotation(utils):
    class Worker:
        def __init__(self, value):
            self.value = value
        def sudo(self, command, **kwargs):
            if isinstance(self.value, Exception):
                raise self.value
            return type("Result", (), {"stdout": self.value})()
    with pytest.raises(OSError):
        utils.read_sample_increment(Worker(OSError("unreadable")), 5)
    with pytest.raises(AssertionError, match="truncated"):
        utils.read_sample_increment(Worker('{"size": 3, "data": ""}'), 5)
    offset, records = utils.read_sample_increment(
        Worker(json.dumps({"size": 19, "data": '{"_job_id":7}\n'})), 5)
    assert offset == 19 and records == [{"_job_id": 7}]


def test_sample_offset_reads_worker_file_through_sudo(utils):
    class Worker:
        def sudo(self, command, **kwargs):
            assert command.startswith("stat ")
            return type("Result", (), {"stdout": "42\n"})()
    assert utils.sample_offset(Worker()) == 42


def test_unauthorized_trigger_does_not_register_job(utils, monkeypatch):
    from types import SimpleNamespace
    calls = []
    class API:
        def post_json(self, path, payload, **kwargs):
            calls.append((path, kwargs.get("headers")))
            return SimpleNamespace(status_code=401)
        def get(self, path, **kwargs):
            return SimpleNamespace(status_code=200, json=lambda: {"records": [], "next_cursor": None})
    workload = SimpleNamespace(scheduler="slurm", native_id="42",
                               identity={"scheduler_type": "slurm", "clusterName": "farm",
                                         "JobNativeID": "42", "step_id": "3"})
    utils.assert_unauthorized_trigger_absent(API(), workload)
    assert calls == [("/joblens/slurm_job", {"Authorization": None})]


def test_manual_status_uses_actual_status_rpc_store_shape(utils):
    from types import SimpleNamespace
    class API:
        def get(self, path):
            return SimpleNamespace(status_code=200, json=lambda: {
                "configured_adapters": ["condor", "slurm"], "auto_discovery_types": [],
                "sources": [], "store": {"running": True, "migration_complete": True}})
    utils.assert_manual_profile(API())


def test_stage_timeout_interrupts_stuck_operation(utils):
    started = time.monotonic()
    with pytest.raises(utils.PhaseTimeout, match="pairing"):
        utils.wait_phase("pairing", lambda: time.sleep(3), 0.1)
    assert time.monotonic() - started < 1


def test_nested_timeout_retains_last_readiness_evidence(utils):
    def pairing():
        raise utils.PhaseNotReady("scheduler job 42 idle: no starter yet")
    with pytest.raises(utils.PhaseTimeout, match="scheduler job 42 idle: no starter yet"):
        with utils.phase_deadline("submit/pair", 0.15):
            utils.wait_phase("pair", pairing, 1)


@pytest.mark.parametrize("error", [AssertionError, RuntimeError, requests.HTTPError])
def test_failed_observation_is_not_retried(utils, monkeypatch, error):
    attempts = []

    def observe():
        attempts.append(None)
        if len(attempts) == 1:
            raise error("bad observation from job 42")
        return True

    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    with pytest.raises(error, match="bad observation from job 42"):
        utils.wait_phase("pair", observe, 1)
    assert len(attempts) == 1


def test_condor_pairing_uses_privileged_identity_read_and_reports_scheduler_hold(utils, monkeypatch):
    from types import SimpleNamespace
    import io
    class Controller:
        def run(self, command, **kwargs):
            if command.startswith("cat >"):
                return SimpleNamespace(stdout="", ok=True)
            if "condor_submit" in command:
                return SimpleNamespace(stdout="42.0 - 42.0\n", ok=True)
            if "condor_q 42.0 -json" in command:
                return SimpleNamespace(stdout=json.dumps([{"ClusterId": 42, "ProcId": 0,
                    "JobStatus": 5, "HoldReason": "payload executable unavailable"}]), ok=True)
            raise AssertionError(command)
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", stderr="", ok=False)
        def run(self, command, **kwargs):
            raise AssertionError("identity evidence must not use the SSH user's permissions")
    def once(phase, check, timeout):
        return check()
    monkeypatch.setattr(utils, "wait_phase", once)
    with pytest.raises(AssertionError, match="42.0.*payload executable unavailable"):
        utils.start_gate_workload(Controller(), Worker(), "condor")


def test_runner_managed_pytest_never_suspends_or_destroys_vm(tmp_path):
    import shutil
    root = tmp_path / "integration"
    cases = root / "test_cases"
    cases.mkdir(parents=True)
    (root / ".runtime").mkdir()
    (root / ".runtime/preset_env.json").write_text(json.dumps({
        "preset_name": "fixture", "controller": {"host": "controller", "ip": "127.0.0.1"},
        "worker": {"host": "worker", "ip": "127.0.0.1"},
        "trigger_url": "http://127.0.0.1:7592", "schedulers": {},
    }))
    for name in ("utils.py", "conftest.py"):
        shutil.copyfile(INTEGRATION / "test_cases" / name, cases / name)
    code = ("import test_cases.conftest as c\n"
            "class Config:\n def getoption(self, name): return name in ('--skip-vagrant-up', '--skip-vagrant-destroy')\n"
            "class Request: config = Config()\n"
            "calls=[]\nc.subprocess.run=lambda *a, **kw: calls.append(a[0])\n"
            "g=c.vagrant_environment.__wrapped__(Request()); next(g)\n"
            "try: next(g)\nexcept StopIteration: pass\n"
            "assert not calls, calls\n")
    env = dict(os.environ, PYTHONPATH=str(root), JOBLENS_TEST_RUNNER_MANAGED="1")
    result = subprocess.run([sys.executable, "-c", code], cwd=root, env=env,
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr


def test_fixtures_and_test_modules_share_owned_jobs_registry(tmp_path):
    import shutil
    root = tmp_path / "integration"
    cases = root / "test_cases"
    cases.mkdir(parents=True)
    runtime = root / ".runtime"
    runtime.mkdir()
    (runtime / "preset_env.json").write_text(json.dumps({
        "preset_name": "fixture", "controller": {"host": "controller", "ip": "127.0.0.1"},
        "worker": {"host": "worker", "ip": "127.0.0.1"},
        "trigger_url": "http://127.0.0.1:7592", "schedulers": {},
    }))
    for name in ("utils.py", "conftest.py"):
        shutil.copyfile(INTEGRATION / "test_cases" / name, cases / name)
    result = subprocess.run([sys.executable, "-c", "import test_cases.conftest as c; import utils; "
                             "import test_cases.utils as legacy; "
                             "assert c.utils is utils is legacy; "
                             "legacy.OWNED_CONDOR_JOBS.add('123'); "
                             "assert '123' in c.utils.OWNED_CONDOR_JOBS"],
                            env=dict(os.environ, PYTHONPATH=os.pathsep.join([str(root), str(cases)])),
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr


def test_natural_exit_accepts_archived_record_but_checks_new_samples(utils, monkeypatch):
    from types import SimpleNamespace
    class API:
        def get(self, path):
            assert path == "/joblens/v2/jobs/7"
            return SimpleNamespace(status_code=404)
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    monkeypatch.setattr(utils, "sample_offset", lambda worker: 100)
    monkeypatch.setattr(utils, "wait_writer_idle", lambda worker: True)
    monkeypatch.setattr(utils, "read_sample_increment", lambda worker, offset:
                        (100, [{"_job_id": 7}]))
    with pytest.raises(AssertionError, match="after"):
        utils.wait_natural_quiet(API(), object(), 7)
    monkeypatch.setattr(utils, "read_sample_increment", lambda worker, offset: (100, []))
    utils.wait_natural_quiet(API(), object(), 7)


@pytest.mark.parametrize("scheduler,history", [
    ("condor", {"ClusterId": 42, "ProcId": 0, "JobStatus": 3, "ExitCode": 0, "ExitBySignal": False}),
    ("condor", {"ClusterId": 42, "ProcId": 0, "JobStatus": 4, "ExitCode": 1, "ExitBySignal": False}),
    ("condor", {"ClusterId": 42, "ProcId": 0, "JobStatus": 4, "ExitCode": 0, "ExitBySignal": True}),
    ("slurm", "JobId=42 JobState=CANCELLED ExitCode=0:0"),
    ("slurm", "JobId=42 JobState=COMPLETED ExitCode=1:0"),
    ("slurm", "JobId=42 JobState=TIMEOUT ExitCode=0:0"),
])
def test_scheduler_failure_never_counts_as_natural_success(utils, monkeypatch, scheduler, history):
    from types import SimpleNamespace
    workload = SimpleNamespace(scheduler=scheduler, native_id="42.0" if scheduler == "condor" else "42",
                               evidence_path="/tmp/joblens-gate-deadbeef.json")
    class Controller:
        def run(self, command, **kwargs):
            data = json.dumps([history]) if isinstance(history, dict) else history
            return SimpleNamespace(stdout=data, ok=True)
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout='{"result":"success", "reason":"released"}', ok=True)
    with pytest.raises(AssertionError, match="success|completed|exit"):
        utils.verify_natural_completion(Controller(), Worker(), workload)


def test_workload_clean_finish_marker_only_after_explicit_release(tmp_path):
    evidence = tmp_path / "identity.json"
    proc = subprocess.Popen([sys.executable, str(INTEGRATION / "test_jobs/collection_gate_workload.py"),
                             str(evidence), "15"])
    try:
        deadline = time.monotonic() + 4
        while not evidence.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert evidence.exists()
        assert not evidence.with_suffix(".json.done").exists()
        evidence.with_suffix(".json.finish").write_text("finish")
        assert proc.wait(timeout=5) == 0
        assert json.loads(evidence.with_suffix(".json.done").read_text())["result"] == "success"
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)


def test_workload_sigterm_is_not_natural_success(tmp_path):
    evidence = tmp_path / "identity.json"
    proc = subprocess.Popen([sys.executable, str(INTEGRATION / "test_jobs/collection_gate_workload.py"),
                             str(evidence), "15"])
    deadline = time.monotonic() + 4
    while not evidence.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert evidence.exists()
    proc.terminate()
    assert proc.wait(timeout=5) != 0
    assert not Path(str(evidence) + ".done").exists()


def test_writer_drain_waits_for_actual_inflight_queue_before_baseline(utils, monkeypatch):
    from types import SimpleNamespace
    events = []
    busy = {"status": "ok", "writers": [{"name": "file_writer", "pending_records": 1, "pending_bytes": 10}]}
    idle = {"status": "ok", "writers": [{"name": "file_writer", "pending_records": 0, "pending_bytes": 0}]}
    status = iter([busy, idle, idle])
    class API:
        def get(self, path):
            if path.endswith("/collection"):
                return SimpleNamespace(status_code=200, json=lambda: {"desired_collectors": [], "applied_collectors": [], "draining": False})
            return SimpleNamespace(status_code=200, json=lambda: {"state": "active"})
    def writer(worker):
        events.append("writer")
        return next(status)
    monkeypatch.setattr(utils, "writer_output_status", writer, raising=False)
    monkeypatch.setattr(utils, "sample_offset", lambda worker: events.append("offset") or 0)
    monkeypatch.setattr(utils, "read_sample_increment", lambda worker, offset: (offset, []))
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    utils.wait_gate_quiet(API(), object(), 7)
    assert events[:3] == ["writer", "writer", "offset"]


@pytest.mark.parametrize("scheduler,history", [
    ("condor", {"ClusterId": 42, "ProcId": 0, "JobStatus": 4, "ExitCode": 0, "ExitBySignal": False}),
    ("slurm", "JobId=42 JobState=COMPLETED ExitCode=0:0"),
])
def test_natural_completion_accepts_only_matching_history_and_marker(utils, scheduler, history):
    from types import SimpleNamespace
    workload = SimpleNamespace(scheduler=scheduler, native_id="42.0" if scheduler == "condor" else "42",
                               evidence_path="/tmp/joblens-gate-deadbeef.json")
    class Controller:
        def run(self, command, **kwargs):
            return SimpleNamespace(stdout=json.dumps([history]) if isinstance(history, dict) else history, ok=True)
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout='{"result":"success", "reason":"released"}', ok=True)
    assert utils.verify_natural_completion(Controller(), Worker(), workload) is True


def test_samples_arriving_during_observation_are_not_hidden_by_writer_drain(utils, monkeypatch):
    from types import SimpleNamespace
    class API:
        def get(self, path):
            if path.endswith("/collection"):
                return SimpleNamespace(status_code=200, json=lambda: {"desired_collectors": [], "applied_collectors": [], "draining": False})
            return SimpleNamespace(status_code=200, json=lambda: {"state": "active"})
    monkeypatch.setattr(utils, "writer_output_status", lambda worker: {"status": "ok", "writers": [
        {"name": "file_writer", "pending_records": 0, "pending_bytes": 0}]})
    monkeypatch.setattr(utils, "sample_offset", lambda worker: 100)
    monkeypatch.setattr(utils, "read_sample_increment", lambda worker, offset: (105, [{"_job_id": 7}]))
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    with pytest.raises(AssertionError, match="after drain"):
        utils.wait_gate_quiet(API(), object(), 7)


def test_completion_marker_without_successful_release_is_rejected(utils):
    from types import SimpleNamespace
    workload = SimpleNamespace(scheduler="condor", native_id="42.0", evidence_path="/tmp/x",
                               parent={"pid": 10, "start_ticks": 20}, worker={"pid": 11, "start_ticks": 21})
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(ok=True, stdout=json.dumps({"result": "success",
                "parent": workload.parent, "worker": workload.worker}))
    class Controller:
        def run(self, command, **kwargs):
            return SimpleNamespace(stdout=json.dumps([{"ClusterId": 42, "ProcId": 0, "JobStatus": 4,
                                                        "ExitCode": 0, "ExitBySignal": False}]))
    with pytest.raises(AssertionError, match="release"):
        utils.verify_natural_completion(Controller(), Worker(), workload)


def test_workload_keeps_busy_child_alive_without_release_then_fails_safe_timeout(tmp_path):
    evidence = tmp_path / "identity.json"
    proc = subprocess.Popen([sys.executable, str(INTEGRATION / "test_jobs/collection_gate_workload.py"),
                             str(evidence), "2"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    deadline = time.monotonic() + 1
    while not evidence.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    data = json.loads(evidence.read_text())
    assert Path(f"/proc/{data['worker']['pid']}").exists()
    assert proc.wait(timeout=5) != 0
    assert not Path(str(evidence) + ".done").exists()


def test_writer_status_uses_real_core_socket_protocol(utils, tmp_path):
    import socket
    import threading
    path = tmp_path / "rpc.sock"
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(str(path))
    server.listen()
    received = []
    def serve():
        conn, _ = server.accept()
        with conn:
            chunks = []
            while chunk := conn.recv(65536):
                chunks.append(chunk)
            received.append(json.loads(b"".join(chunks)))
            conn.sendall(json.dumps({"status": "ok", "writers": []}).encode())
        server.close()
    thread = threading.Thread(target=serve)
    thread.start()
    class Worker:
        def sudo(self, command, **kwargs):
            command = command.replace("/var/JobLens/rpc.sock", str(path))
            result = subprocess.run(command, shell=True, text=True, capture_output=True, timeout=5, check=True)
            return result
    assert utils.writer_output_status(Worker())["status"] == "ok"
    thread.join(timeout=5)
    assert received == [{"method": "WriterManager/output_status", "params": {}}]


@pytest.mark.parametrize('queue_output', ['', ' \n', '[]'])
def test_condor_missing_identity_reports_history_after_job_left_queue(utils, monkeypatch, queue_output):
    from types import SimpleNamespace
    class Controller:
        def run(self, command, **kwargs):
            if command.startswith("cat >"):
                return SimpleNamespace(stdout="", ok=True)
            if "condor_submit" in command:
                return SimpleNamespace(stdout="42.0 - 42.0\n", ok=True)
            if "condor_q 42.0 -json" in command:
                return SimpleNamespace(stdout=queue_output, ok=True)
            if "condor_history 42.0" in command:
                return SimpleNamespace(stdout=json.dumps([{"ClusterId": 42, "ProcId": 0, "JobStatus": 4,
                                                            "ExitCode": 17, "ExitBySignal": False}]), ok=True)
            raise AssertionError(command)
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=False)
    monkeypatch.setattr(utils, "wait_phase", lambda phase, check, timeout: check())
    with pytest.raises(AssertionError, match="42.0.*17"):
        utils.start_gate_workload(Controller(), Worker(), "condor")


@pytest.mark.parametrize('startup_note', [None, '{"type": "PermissionError", "errno": 13}'])
def test_flamegraph_startup_failure_reports_only_owned_scheduler_tails(utils, monkeypatch, startup_note):
    from types import SimpleNamespace

    class Controller:
        def run(self, command, **kwargs):
            if command.startswith('cat >'):
                return SimpleNamespace(stdout='', ok=True)
            if 'condor_submit' in command:
                return SimpleNamespace(stdout='42.0 - 42.0\n', ok=True)
            if command == 'condor_q 42.0 -json':
                assert startup_note is None
                return SimpleNamespace(stdout='', ok=True)
            if command == 'condor_history 42.0 -match 1 -json':
                return SimpleNamespace(stdout='[{"ClusterId":42,"ProcId":0,"JobStatus":4,"ExitCode":17}]', ok=True)
            raise AssertionError(command)

    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout='', ok=False)

    worker, controller = Worker(), Controller()
    captured = []

    def tail(remote, path):
        if remote is worker:
            assert path.removesuffix('.startup-error') in utils.OWNED_FLAMEGRAPH_PATHS
            return startup_note
        assert remote is controller and path in utils.OWNED_SUBMISSION_PATHS
        captured.append(Path(path).suffix)
        return 'owned scheduler stderr' if path.endswith('.err') else None

    monkeypatch.setattr(utils, '_diagnostic_tail', tail)
    with pytest.raises(utils.GateWorkloadStartupError) as failure:
        utils.start_gate_workload(controller, worker, 'condor',
                                  workload_script='/vagrant/test_jobs/job_flamegraph_gate_workload.py')
    assert captured == ['.err', '.out'] and 'owned scheduler stderr' in str(failure.value)
    assert (startup_note or "'ExitCode': 17") in str(failure.value)


def test_condor_submit_uses_file_transfer_and_private_non_tmp_evidence(utils, monkeypatch):
    from types import SimpleNamespace
    submitted = []
    commands = []
    class Controller:
        def run(self, command, **kwargs):
            if "in_stream" in kwargs:
                submitted.append(kwargs["in_stream"].read())
                return SimpleNamespace(stdout="", ok=True)
            if "condor_submit" in command:
                return SimpleNamespace(stdout="42.0 - 42.0\n", ok=True)
            raise AssertionError(command)
    class Worker:
        def sudo(self, command, **kwargs):
            commands.append(command)
            return SimpleNamespace(stdout="", ok=True)
    monkeypatch.setattr(utils, "wait_phase", lambda phase, check, timeout: True)
    utils.start_gate_workload(Controller(), Worker(), "condor")
    assert "should_transfer_files = YES" in submitted[0]
    assert "transfer_executable = False" in submitted[0]
    assert "/var/lib/joblens-gate/" in submitted[0]
    assert any("/var/lib/joblens-gate/" in command for command in commands)


def test_starter_matching_requires_exact_comm_and_a_argument(utils):
    rows = "\n".join([
        "2267 1719 condor_starter condor_starter -f -a slot1_11 192.168.56.10",
        "2268 1719 condor_starter condor_starter -f -a slot1_1 192.168.56.10",
        "2269 1719 bash bash -c condor_starter -a slot1_1",
        "2270 1719 condor_starter condor_starter -f -a slot1 192.168.56.10 slot1_1",
    ])
    assert utils.condor_starter_for_slot(rows, "slot1_1") == 2268
    with pytest.raises(AssertionError, match="exactly one"):
        utils.condor_starter_for_slot(rows + "\n2271 1719 condor_starter condor_starter -a slot1_1", "slot1_1")


def test_job_cleanup_waits_until_the_owned_condor_job_leaves_queue(utils, monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setitem(sys.modules, "test_cases.utils", utils)
    spec = importlib.util.spec_from_file_location("m3_r1_conftest", INTEGRATION / "test_cases/conftest.py")
    config = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(config)
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    utils.OWNED_CONDOR_JOBS.add("42.0")
    commands = []
    class Controller:
        def run(self, command, **kwargs):
            commands.append(command)
            if command.startswith("condor_q"):
                previous_queries = sum(cmd.startswith("condor_q") for cmd in commands)
                return SimpleNamespace(ok=True, stdout="42\n" if previous_queries == 1 else "")
            return SimpleNamespace(ok=True, stdout="")
    config._cleanup_condor(Controller())
    assert sum(command.startswith("condor_q 42.0") for command in commands) == 2
    assert not utils.OWNED_CONDOR_JOBS


def test_shared_workload_directory_does_not_change_existing_root_permissions(utils, monkeypatch):
    from types import SimpleNamespace
    commands = []
    class Controller:
        def run(self, command, **kwargs):
            if "in_stream" in kwargs:
                return SimpleNamespace(stdout="", ok=True)
            return SimpleNamespace(stdout="42.0 - 42.0", ok=True)
    class Worker:
        def sudo(self, command, **kwargs):
            commands.append(command)
            return SimpleNamespace(stdout="", ok=True)
    monkeypatch.setattr(utils, "wait_phase", lambda phase, check, timeout: True)
    utils.start_gate_workload(Controller(), Worker(), "condor")
    assert not any("install -d -m 1777 /var/lib/joblens-gate " in command for command in commands)
    assert any("/var/lib/joblens-gate/" in command for command in commands)


def test_natural_success_retains_actual_scheduler_exit_evidence(utils, capsys):
    from types import SimpleNamespace
    workload = SimpleNamespace(scheduler="slurm", native_id="42", evidence_path="/var/lib/joblens-gate/id/identity.json")
    class Controller:
        def run(self, command, **kwargs):
            return SimpleNamespace(stdout="JobId=42 JobState=COMPLETED ExitCode=0:0")
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(ok=True, stdout='{"result":"success","reason":"released"}')
    assert utils.verify_natural_completion(Controller(), Worker(), workload)
    output = capsys.readouterr().out
    assert "COMPLETED" in output and "0:0" in output


@pytest.mark.parametrize("script", ["/vagrant/test_jobs/collection_gate_workload.py", "/vagrant/test_jobs/kernel_io_gate_workload.py"])
def test_start_workload_supports_only_approved_gate_scripts(utils, monkeypatch, script):
    from types import SimpleNamespace
    submissions = []
    class Controller:
        def run(self, command, **kwargs):
            if "in_stream" in kwargs:
                submissions.append(kwargs["in_stream"].read())
                return SimpleNamespace(stdout="", ok=True)
            return SimpleNamespace(stdout="42.0 - 42.0", ok=True)
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=True)
    monkeypatch.setattr(utils, "wait_phase", lambda phase, check, timeout: True)
    utils.start_gate_workload(Controller(), Worker(), "condor", 600, workload_script=script)
    assert script in submissions[0]
    assert "/var/lib/joblens-gate/" in submissions[0]


def test_start_workload_rejects_arbitrary_script_before_remote_side_effects(utils):
    class Remote:
        def run(self, *args, **kwargs):
            pytest.fail("unexpected remote execution")
        def sudo(self, *args, **kwargs):
            pytest.fail("unexpected remote execution")
    with pytest.raises(ValueError, match="workload"):
        utils.start_gate_workload(Remote(), Remote(), "condor", 600, workload_script="../../unsafe.py")


def test_slurm_oversubscription_is_explicit_opt_in(utils, monkeypatch):
    from types import SimpleNamespace
    calls = []
    class Controller:
        def run(self, command, **kwargs):
            calls.append(command)
            if "in_stream" in kwargs:
                return SimpleNamespace(stdout="", ok=True)
            return SimpleNamespace(stdout="42", ok=True)
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="", ok=True)
    monkeypatch.setattr(utils, "wait_phase", lambda phase, check, timeout: True)
    utils.start_gate_workload(Controller(), Worker(), "slurm", 600, slurm_oversubscribe=True)
    assert any(command.startswith("sbatch --oversubscribe ") for command in calls)
    calls.clear()
    utils.start_gate_workload(Controller(), Worker(), "slurm", 600)
    assert all("--oversubscribe" not in command for command in calls)


def test_clean_finish_checks_actual_child_status_before_writing_marker(tmp_path):
    evidence = tmp_path / "identity.json"
    proc = subprocess.Popen([sys.executable, str(INTEGRATION / "test_jobs/collection_gate_workload.py"),
                             str(evidence), "15"])
    try:
        deadline = time.monotonic() + 4
        while not evidence.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        data = json.loads(evidence.read_text())
        os.kill(data["worker"]["pid"], 9)
        Path(str(evidence) + ".finish").touch()
        assert proc.wait(timeout=5) != 0
        assert not Path(str(evidence) + ".done").exists()
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
