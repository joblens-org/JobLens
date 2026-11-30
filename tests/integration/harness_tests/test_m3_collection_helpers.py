"""Local tests for scheduler-independent collection evidence."""

import importlib.util
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest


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
    with pytest.raises(TimeoutError, match="pairing"):
        utils.wait_phase("pairing", lambda: time.sleep(3), 0.1)
    assert time.monotonic() - started < 1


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
                             "assert c.utils.OWNED_CONDOR_JOBS is utils.OWNED_CONDOR_JOBS"],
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
    monkeypatch.setattr(utils, "read_sample_increment", lambda worker, offset:
                        (100, [{"_job_id": 7}]))
    with pytest.raises(AssertionError, match="after"):
        utils.wait_natural_quiet(API(), object(), 7)
    monkeypatch.setattr(utils, "read_sample_increment", lambda worker, offset: (100, []))
    utils.wait_natural_quiet(API(), object(), 7)
