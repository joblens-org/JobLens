"""Offline counterexamples for the real NewIO sample assertion."""

import importlib.util
import json
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest


PATH = Path(__file__).resolve().parents[1] / "test_cases/test_kernel_collection_flow.py"


def module():
    spec = importlib.util.spec_from_file_location("m4_kernel_flow", PATH)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def test_newio_requires_same_process_and_job_with_increasing_real_counters(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    lines = [
        "NewIOUsageCollector process job_id=7 pid=101 rchar=4096 wchar=4096 syscr=1 syscw=1",
        "NewIOUsageCollector process job_id=7 pid=101 rchar=8192 wchar=8192 syscr=2 syscw=2",
    ]
    assert flow.newio_progress(lines, 7, 101) == [(4096, 4096, 1, 1), (8192, 8192, 2, 2)]
    with pytest.raises(AssertionError):
        flow.newio_progress(lines, 8, 101)
    with pytest.raises(AssertionError):
        flow.newio_progress(lines[:1] * 2, 7, 101)
    with pytest.raises(AssertionError):
        flow.assert_no_cross_attribution(lines + [lines[0].replace("job_id=7", "job_id=8")], 8, 101)


def test_newio_file_progress_requires_exact_workload_path_and_pid(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    lines = [
        "NewIOUsageCollector file_process job_id=7 path=/tmp/target.io pid=101 rchar=4096 wchar=4096 syscr=1 syscw=1",
        "NewIOUsageCollector file_process job_id=7 path=/tmp/target.io pid=101 rchar=8192 wchar=8192 syscr=2 syscw=2",
    ]
    assert len(flow.newio_file_progress(lines, 7, 101, "/tmp/target.io")) == 2
    with pytest.raises(AssertionError):
        flow.newio_file_progress(lines, 7, 101, "/tmp/other.io")
    with pytest.raises(AssertionError):
        flow.newio_file_progress(lines, 7, 102, "/tmp/target.io")
    flow.assert_no_file_cross_attribution(lines, 8, 101, "/tmp/target.io")
    with pytest.raises(AssertionError):
        flow.assert_no_file_cross_attribution(lines + [lines[0].replace("job_id=7", "job_id=8")],
                                             8, 101, "/tmp/target.io")


def test_zero_io_control_sample_is_still_a_real_job_snapshot(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    lines = ["NewIOUsageCollector job_id=8 collect_period=1 rchar=0 wchar=0 syscr=0 syscw=0"]
    assert flow.has_job_snapshot(lines, 8)
    assert not flow.has_job_snapshot(lines, 7)
    assert not flow.has_job_snapshot(["NewIOUsageCollector process job_id=8 pid=1"], 8)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_io_workload_reuses_shared_submit_and_pairing(monkeypatch, scheduler):
    calls = []
    evidence = "/var/lib/joblens-test/run-unique/identity.json"
    def start(kind, duration, workload_script, *, slurm_oversubscribe):
        assert kind == scheduler and duration == 600
        calls.append((workload_script, slurm_oversubscribe))
        return SimpleNamespace(evidence_path=evidence)
    monkeypatch.setitem(sys.modules, "utils", SimpleNamespace())
    flow = module()
    workload = flow._start_io_workload(start, scheduler)
    assert workload.evidence_path == evidence
    assert calls == [("/vagrant/test_jobs/kernel_io_gate_workload.py", scheduler == "slurm")]


def test_io_workload_fails_closed_if_shared_submit_payload_changes(monkeypatch):
    def start(controller, worker, kind, duration):
        raise AssertionError("legacy helper must never run")
    monkeypatch.setitem(sys.modules, "utils", SimpleNamespace(start_gate_workload=start))
    flow = module()
    with pytest.raises(RuntimeError, match="M3 R1"):
        flow._require_m3_r1()


def test_missing_m3_r1_fails_before_submitting_the_control_job(monkeypatch):
    fake = SimpleNamespace(start_gate_workload=lambda controller, worker, kind, duration: None)
    monkeypatch.setitem(sys.modules, "utils", fake)
    flow = module()
    def forbidden(*args, **kwargs):
        raise AssertionError("must not submit")
    with pytest.raises(RuntimeError, match="M3 R1"):
        flow.test_production_probe_attributes_io_to_own_job("condor", forbidden, object(), object(), object())


@pytest.mark.parametrize("path", ["/tmp/joblens-gate-x.json", "/var/tmp/job.json", "relative.json"])
def test_io_workload_rejects_private_tmp_evidence(monkeypatch, path):
    def start(kind, duration, workload_script, *, slurm_oversubscribe):
        return SimpleNamespace(evidence_path=path)
    monkeypatch.setitem(sys.modules, "utils", SimpleNamespace(start_gate_workload=start))
    flow = module()
    with pytest.raises(AssertionError, match="worker-visible"):
        flow._start_io_workload(start, "condor")


def test_io_window_rejects_truncation_and_excludes_partial_tail(monkeypatch):
    fake = SimpleNamespace(JOBLENS_OUTPUT_LOG="/tmp/output")
    monkeypatch.setitem(sys.modules, "utils", fake)
    flow = module()
    worker = SimpleNamespace(sudo=lambda *args, **kwargs: SimpleNamespace(
        stdout=json.dumps({"size": 25, "data": "complete\npartial"})))
    assert flow._read_newio_window(worker, 10) == ["complete"]
    with pytest.raises(AssertionError, match="truncated"):
        flow._read_newio_window(worker, 30)


def test_real_child_performs_continuous_pread_and_pwrite(tmp_path):
    script = PATH.parent.parent / "test_jobs/kernel_io_gate_workload.py"
    evidence = tmp_path / "worker.json"
    process = subprocess.Popen([sys.executable, str(script), str(evidence), "20"])
    try:
        deadline = time.monotonic() + 5
        while not evidence.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        data = json.loads(evidence.read_text())
        pid = data["worker"]["pid"]
        assert data["parent"]["pid"] == process.pid and pid != process.pid
        assert int(Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]) == data["worker"]["start_ticks"]
        def counters():
            values = dict(line.split(":", 1) for line in Path(f"/proc/{pid}/io").read_text().splitlines())
            return tuple(int(values[name]) for name in ("rchar", "wchar", "syscr", "syscw"))
        first = counters()
        time.sleep(0.3)
        second = counters()
        assert all(after > before for before, after in zip(first, second)), (first, second)
        assert evidence.with_suffix(".io").read_bytes() == b"J" * 4096
        assert process.poll() is None
    finally:
        process.terminate()
        process.wait(timeout=5)


def test_io_workload_releases_child_and_reports_independent_success(tmp_path):
    script = PATH.parent.parent / "test_jobs/kernel_io_gate_workload.py"
    evidence = tmp_path / "worker.json"
    process = subprocess.Popen([sys.executable, str(script), str(evidence), "10"])
    try:
        deadline = time.monotonic() + 5
        while not evidence.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        identities = json.loads(evidence.read_text())
        Path(str(evidence) + ".finish").touch()
        assert process.wait(timeout=3) == 0
        done = json.loads(Path(str(evidence) + ".done").read_text())
        assert done == {"result": "success", "reason": "released",
                        "parent": identities["parent"], "worker": identities["worker"]}
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)
