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


def test_control_summary_cannot_contain_targets_distinct_io(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    baseline = ["NewIOUsageCollector job_id=8 collect_period=1 rchar=100 wchar=200 syscr=1 syscw=2",
                "NewIOUsageCollector job_id=8 collect_period=1 rchar=100 wchar=200 syscr=1 syscw=2"]
    clean = baseline + ["NewIOUsageCollector job_id=8 collect_period=1 rchar=4096 wchar=4096 syscr=5 syscw=6"]
    target = [(0, 0, 0, 0), (4194304, 4194304, 1024, 1024)]
    flow.assert_control_summary_isolated(baseline, clean, 8, target)
    polluted = baseline + ["NewIOUsageCollector job_id=8 collect_period=1 rchar=4194404 wchar=4194504 syscr=1025 syscw=1026"]
    with pytest.raises(AssertionError, match="summary"):
        flow.assert_control_summary_isolated(baseline, polluted, 8, target)
    with pytest.raises(AssertionError, match="baseline"):
        flow.assert_control_summary_isolated(baseline[:1], clean, 8, target)


def test_control_summary_rejects_one_way_megabyte_contamination(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    baseline = ["NewIOUsageCollector job_id=8 collect_period=1 rchar=271360 wchar=22528 syscr=70 syscw=12"] * 2
    polluted = baseline + ["NewIOUsageCollector job_id=8 collect_period=1 rchar=1319936 wchar=22528 syscr=326 syscw=12"]
    with pytest.raises(AssertionError, match="summary"):
        flow.assert_control_summary_isolated(baseline, polluted, 8, [(0, 0, 0, 0), (4194304, 4194304, 1024, 1024)])
    with pytest.raises(AssertionError, match="collect_period"):
        flow.assert_control_summary_isolated(baseline, baseline + [baseline[0].replace("collect_period=1", "collect_period=0")],
                                             8, [(0, 0, 0, 0), (4194304, 4194304, 1024, 1024)])


def test_stable_baseline_requires_new_samples_spanning_window(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    a = "NewIOUsageCollector job_id=8 collect_period=1.5 rchar=271360 wchar=22528 syscr=70 syscw=12"
    tracker = flow.ControlBaseline(8, 3.0)
    assert tracker.observe([a, a]) is None
    assert tracker.observe([a, a]) is None
    assert tracker.observe([a, a, a]) is not None
    with pytest.raises(AssertionError, match="changed"):
        tracker.observe([a.replace("rchar=271360", "rchar=0"), a, a])


def test_wrong_third_job_pid_and_file_are_both_rejected(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    path = "/var/lib/joblens-gate/run/identity.io"
    with pytest.raises(AssertionError, match="job"):
        flow.assert_no_foreign_target(["NewIOUsageCollector process job_id=4 pid=23390 rchar=8192"], 7, 23390, path)
    with pytest.raises(AssertionError, match="job"):
        flow.assert_no_foreign_target([f"NewIOUsageCollector file job_id=4 path={path} rchar=8192"], 7, 23390, path)


def test_baseline_uses_actual_collect_period_not_delayed_delivery(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    def row(period):
        return f"NewIOUsageCollector job_id=8 collect_period={period} rchar=1 wchar=2 syscr=1 syscw=2"
    tracker = flow.ControlBaseline(8, 3.0)
    assert tracker.observe([row(0), row(.1)]) is None
    assert tracker.observe([row(0), row(.1), row(.1)]) is None
    assert tracker.observe([row(0), row(.1), row(.1), row(3.0)]) is not None


def test_zero_summary_is_not_a_control_probe_positive(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    with pytest.raises(AssertionError, match="control"):
        flow.assert_control_probe([], 8, 50, "/tmp/control.io")


def test_control_positive_needs_real_membership_and_both_probe_views(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    workload = SimpleNamespace(parent={"pid": 49, "start_ticks": 10},
                               worker={"pid": 50, "start_ticks": 11})
    with pytest.raises(AssertionError, match="identities"):
        flow._assert_membership({"pid_identities": [{"pid": 49, "start_ticks": 10}]}, workload)
    assert flow._assert_membership({"pid_identities": [{"pid": 49, "start_ticks": 10},
                                                       {"pid": 50, "start_ticks": 11}]}, workload)
    process = [f"NewIOUsageCollector process job_id=8 pid=50 rchar={n} wchar={n} syscr={i} syscw={i}"
               for i, n in enumerate((4096, 8192), 1)]
    with pytest.raises(AssertionError, match="control"):
        flow.assert_control_probe(process, 8, 50, "/tmp/control.io")
    detail = [f"NewIOUsageCollector file_process job_id=8 path=/tmp/control.io pid=50 rchar={n} wchar={n} syscr={i} syscw={i}"
              for i, n in enumerate((4096, 8192), 1)]
    with pytest.raises(AssertionError, match="control"):
        flow.assert_control_probe(process + detail, 8, 50, "/tmp/control.io")
    summaries = [f"NewIOUsageCollector job_id=8 collect_period=1 rchar={n} wchar={n} syscr={i} syscw={i}"
                 for i, n in enumerate((4096, 8192), 1)]
    assert flow.assert_control_probe([summaries[0], process[0], detail[0], summaries[1], process[1], detail[1]],
                                     8, 50, "/tmp/control.io")


def test_control_probe_cannot_borrow_summary_growth_from_earlier_blocks(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    def summary(n):
        return f"NewIOUsageCollector job_id=8 collect_period=1 rchar={n} wchar={n} syscr={n} syscw={n}"
    def detail(n):
        return [f"NewIOUsageCollector process job_id=8 pid=50 rchar={n} wchar={n} syscr={n} syscw={n}",
                f"NewIOUsageCollector file_process job_id=8 path=/tmp/control.io pid=50 rchar={n} wchar={n} syscr={n} syscw={n}"]
    lines = [summary(100), summary(200), summary(200), *detail(4096),
             summary(200), *detail(8192)]
    with pytest.raises(AssertionError, match="control"):
        flow.assert_control_probe(lines, 8, 50, "/tmp/control.io")
    good = [summary(4096), *detail(4096), summary(8192), *detail(8192)]
    assert flow.assert_control_probe(good, 8, 50, "/tmp/control.io")


def test_control_probe_rejects_one_byte_summary_for_four_kib_probe(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    def block(summary, detail, calls):
        return [f"NewIOUsageCollector job_id=8 collect_period=1 rchar={summary} wchar={summary} syscr={calls} syscw={calls}",
                f"NewIOUsageCollector process job_id=8 pid=50 rchar={detail} wchar={detail} syscr={calls} syscw={calls}",
                f"NewIOUsageCollector file_process job_id=8 path=/tmp/control.io pid=50 rchar={detail} wchar={detail} syscr={calls} syscw={calls}"]
    with pytest.raises(AssertionError, match="control"):
        flow.assert_control_probe(block(1_000_000, 4096, 1) + block(1_000_001, 8192, 2), 8, 50, "/tmp/control.io")
    assert flow.assert_control_probe(block(1_000_000, 4096, 1) + block(1_002_048, 8192, 2), 8, 50, "/tmp/control.io")


def test_post_edge_offset_precedes_cursor_when_two_samples_arrive_between(monkeypatch):
    events = []
    log = []
    output = []
    writer = {"name": "file_writer", "rejected_full": 0, "rejected_too_large": 0,
              "rejected_closed": 0, "rejected_invalid": 0, "rejected_failed": 0, "flush_errors": 0}
    class Worker:
        def sudo(self, command, **kwargs):
            if "--show-cursor" in command:
                events.append("cursor")
                return SimpleNamespace(stdout=f"-- cursor: {len(log)}\n")
            if "--after-cursor" in command:
                cursor = int(command.split("--after-cursor=", 1)[1].split()[0])
                return SimpleNamespace(stdout="\n".join(log[cursor:]))
            raise AssertionError(command)
    def append_samples():
        for _ in range(2):
            log.append(json.dumps({"MESSAGE": "NewIOUsageCollector: detail aggregation job_id=8 details=true"}))
            output.append("NewIOUsageCollector job_id=8 collect_period=1 rchar=0 wchar=0 syscr=0 syscw=0")
    def offset(worker):
        events.append("offset")
        append_samples()  # Exact old race: output generated before next SSH call.
        return 0
    def wait(phase, callback, timeout):
        assert not callback(), "samples before the cursor must not pass the edge"
        append_samples()
        assert callback(), "fresh post-cursor samples must satisfy the edge"
    fake = SimpleNamespace(wait_phase=wait, wait_writer_idle=lambda worker: None,
                           sample_offset=offset,
                           writer_output_status=lambda worker: {"process_run_id": "run", "writers": [writer]})
    monkeypatch.setitem(sys.modules, "utils", fake)
    flow = module()
    monkeypatch.setattr(flow, "_read_newio_window", lambda worker, pos: output[pos:])
    assert flow._wait_control_post_edge(Worker(), 8) == 0
    assert events == ["offset", "cursor"]


def test_post_edge_requires_real_same_job_sample_not_late_old_line(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    other = json.dumps({"__REALTIME_TIMESTAMP": "3000001",
                        "MESSAGE": "NewIOUsageCollector: detail aggregation job_id=9 include_process_details=true"})
    fresh = json.dumps({"__REALTIME_TIMESTAMP": "3000001",
                        "MESSAGE": "NewIOUsageCollector: detail aggregation job_id=8 include_process_details=true"})
    later = json.dumps({"__REALTIME_TIMESTAMP": "4000001",
                        "MESSAGE": "NewIOUsageCollector: detail aggregation job_id=8 include_process_details=true"})
    assert not flow._post_edge_b_sample(other, 8)
    assert not flow._post_edge_b_sample(other + "\n" + fresh, 8)
    assert flow._post_edge_b_sample(other + "\n" + fresh + "\n" + later, 8)


def test_post_edge_barrier_checks_writer_and_never_accepts_old_output(monkeypatch):
    events = []
    class Worker:
        def sudo(self, command, **kwargs):
            events.append(command)
            if "--show-cursor" in command:
                return SimpleNamespace(stdout="-- cursor: safe-edge-cursor\n")
            if "--after-cursor" in command:
                assert "-u joblens" in command and "safe-edge-cursor" in command
                token = "NewIOUsageCollector: detail aggregation job_id=8 "
                rows = [
                    {"__REALTIME_TIMESTAMP": "3000001", "MESSAGE": token},
                ]
                return SimpleNamespace(stdout="\n".join(json.dumps(row) for row in rows))
            raise AssertionError(command)
    def wait(phase, callback, timeout):
        assert not callback(), "one B aggregation cannot satisfy the barrier"
        raise TimeoutError("no post-edge collection")
    state = {"process_run_id": "run", "writers": [{"name": "file_writer", "rejected_full": 0,
             "rejected_too_large": 0, "rejected_closed": 0, "rejected_invalid": 0,
             "rejected_failed": 0, "flush_errors": 0}]}
    fake = SimpleNamespace(wait_phase=wait, wait_writer_idle=lambda worker: events.append("idle"),
                           sample_offset=lambda worker: 50,
                           writer_output_status=lambda worker: state)
    monkeypatch.setitem(sys.modules, "utils", fake)
    flow = module()
    with pytest.raises(TimeoutError, match="post-edge"):
        flow._wait_control_post_edge(Worker(), 8)
    assert events.count("idle") == 1  # initial fence only; no false post-edge completion


def test_post_edge_reject_or_flush_error_is_not_a_successful_barrier(monkeypatch):
    entries = [json.dumps({"MESSAGE": "NewIOUsageCollector: detail aggregation job_id=8 include_process_details=true"})] * 2
    class Worker:
        def sudo(self, command, **kwargs):
            return SimpleNamespace(stdout="-- cursor: safe\n" if "--show-cursor" in command else "\n".join(entries))
    writer = {"name": "file_writer", "rejected_full": 0, "rejected_too_large": 0,
              "rejected_closed": 0, "rejected_invalid": 0, "rejected_failed": 0, "flush_errors": 0}
    state = {"process_run_id": "run", "writers": [writer]}
    def wait(phase, callback, timeout):
        assert callback()
        writer["flush_errors"] = 1
    fake = SimpleNamespace(wait_phase=wait, wait_writer_idle=lambda worker: True,
                           sample_offset=lambda worker: 50,
                           writer_output_status=lambda worker: state)
    monkeypatch.setitem(sys.modules, "utils", fake)
    flow = module()
    with pytest.raises(AssertionError, match="file_writer"):
        flow._wait_control_post_edge(Worker(), 8)


def test_post_edge_barrier_requires_written_b_summary_beyond_cursor_offset(monkeypatch):
    entries = [json.dumps({"MESSAGE": "NewIOUsageCollector: detail aggregation job_id=8 include_process_details=true"})] * 2
    class Worker:
        def sudo(self, command, **kwargs):
            if "--show-cursor" in command:
                return SimpleNamespace(stdout="-- cursor: safe\n")
            return SimpleNamespace(stdout="\n".join(entries))
    writer = {"name": "file_writer", "rejected_full": 0, "rejected_too_large": 0,
              "rejected_closed": 0, "rejected_invalid": 0, "rejected_failed": 0, "flush_errors": 0}
    fake = SimpleNamespace(wait_phase=lambda phase, callback, timeout: callback(),
                           wait_writer_idle=lambda worker: True, sample_offset=lambda worker: 50,
                           writer_output_status=lambda worker: {"process_run_id": "run", "writers": [writer]})
    monkeypatch.setitem(sys.modules, "utils", fake)
    flow = module()
    monkeypatch.setattr(flow, "_read_newio_window", lambda worker, offset: [])
    with pytest.raises(AssertionError, match="summary not written"):
        flow._wait_control_post_edge(Worker(), 8)
    monkeypatch.setattr(flow, "_read_newio_window", lambda worker, offset: [
        "NewIOUsageCollector job_id=8 collect_period=1 rchar=0 wchar=0 syscr=0 syscw=0"])
    flow._wait_control_post_edge(Worker(), 8)


def test_final_window_rechecks_summary_and_foreign_ids(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    baseline = ["NewIOUsageCollector job_id=8 collect_period=1 rchar=100 wchar=200 syscr=1 syscw=2"] * 2
    clean = baseline + ["NewIOUsageCollector job_id=8 collect_period=1 rchar=100 wchar=200 syscr=1 syscw=2"]
    progress = [(0, 0, 0, 0), (4194304, 4194304, 1024, 1024)]
    flow._check_final_io_window(clean, baseline, 8, 7, 23390, "/tmp/identity.io", progress)
    with pytest.raises(AssertionError, match="summary"):
        flow._check_final_io_window(clean + ["NewIOUsageCollector job_id=8 collect_period=1 rchar=1048676 wchar=200 syscr=257 syscw=2"],
                                    baseline, 8, 7, 23390, "/tmp/identity.io", progress)
    with pytest.raises(AssertionError, match="foreign"):
        flow._check_final_io_window(clean + ["NewIOUsageCollector file job_id=4 path=/tmp/identity.io rchar=8192"],
                                    baseline, 8, 7, 23390, "/tmp/identity.io", progress)


def test_final_summary_pollution_fails_even_if_earlier_window_was_clean(monkeypatch):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    baseline = ["NewIOUsageCollector job_id=8 collect_period=1 rchar=100 wchar=200 syscr=1 syscw=2"] * 2
    clean = baseline + ["NewIOUsageCollector job_id=8 collect_period=1 rchar=100 wchar=200 syscr=1 syscw=2"]
    target = [(0, 0, 0, 0), (4194304, 4194304, 1024, 1024)]
    flow.assert_control_summary_isolated(baseline, clean, 8, target)
    with pytest.raises(AssertionError, match="summary"):
        flow.assert_control_summary_isolated(baseline, clean + [
            "NewIOUsageCollector job_id=8 collect_period=1 rchar=1048676 wchar=200 syscr=257 syscw=2"], 8, target)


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
        assert not evidence.with_suffix(".io").exists() or evidence.with_suffix(".io").stat().st_size == 0
        Path(str(evidence) + ".io-start").touch()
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
        start = Path(str(evidence) + ".io-start")
        start.touch()
        Path(str(evidence) + ".finish").touch()
        assert process.wait(timeout=3) == 0
        done = json.loads(Path(str(evidence) + ".done").read_text())
        assert done == {"result": "success", "reason": "released",
                        "parent": identities["parent"], "worker": identities["worker"]}
        assert start.exists(), "workload must leave the host-owned start marker for host cleanup"
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_control_io_can_stop_without_exiting_and_markers_remain_host_owned(tmp_path):
    script = PATH.parent.parent / "test_jobs/kernel_io_gate_workload.py"
    evidence = tmp_path / "worker.json"
    process = subprocess.Popen([sys.executable, str(script), str(evidence), "15"])
    try:
        deadline = time.monotonic() + 5
        while not evidence.exists() and time.monotonic() < deadline:
            time.sleep(.02)
        start = Path(str(evidence) + ".io-start")
        stop = Path(str(evidence) + ".io-stop")
        stopped = Path(str(evidence) + ".io-stopped")
        start.touch()
        deadline = time.monotonic() + 5
        while (not evidence.with_suffix(".io").exists() or
               evidence.with_suffix(".io").stat().st_size == 0) and time.monotonic() < deadline:
            time.sleep(.02)
        stop.touch()
        while not stopped.exists() and time.monotonic() < deadline:
            time.sleep(.02)
        assert stopped.exists() and process.poll() is None
        before = evidence.with_suffix(".io").stat().st_mtime_ns
        time.sleep(.15)
        assert evidence.with_suffix(".io").stat().st_mtime_ns == before
        Path(str(evidence) + ".finish").touch()
        assert process.wait(timeout=3) == 0
        assert start.exists() and stop.exists() and stopped.exists()
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


def test_io_workload_does_not_remove_host_start_marker_when_terminated(tmp_path):
    script = PATH.parent.parent / "test_jobs/kernel_io_gate_workload.py"
    evidence = tmp_path / "worker.json"
    process = subprocess.Popen([sys.executable, str(script), str(evidence), "10"])
    try:
        deadline = time.monotonic() + 5
        while not evidence.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        start = Path(str(evidence) + ".io-start")
        start.touch()
        process.terminate()
        process.wait(timeout=5)
        assert start.exists(), "terminated workload must not unlink the host-owned start marker"
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=5)


@pytest.mark.parametrize("fail", [False, True])
def test_host_cleans_start_marker_on_success_and_failure(monkeypatch, tmp_path, fail):
    monkeypatch.setitem(sys.modules, "utils", object())
    flow = module()
    calls = []
    class Worker:
        def sudo(self, command, **kwargs):
            calls.append(command)
            subprocess.run(command, shell=True, check=True)
    path = tmp_path / "host marker"
    def run():
        with flow._started_io(Worker(), str(path)):
            assert path.exists()
            if fail:
                raise RuntimeError("workload failed")
    if fail:
        with pytest.raises(RuntimeError, match="workload failed"):
            run()
    else:
        run()
    assert not path.exists()
    assert len(calls) == 2 and calls[1].startswith("rm -f ")
