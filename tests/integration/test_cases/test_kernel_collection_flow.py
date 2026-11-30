"""Production NewIO attribution through the candidate service, never a fixture BPF map."""

import json
from contextlib import contextmanager
from pathlib import PurePosixPath
import re
import shlex
import time

import pytest
import utils


def _process_rows(lines: list[str]):
    for line in lines:
        parts = line.split()
        if parts[:2] != ["NewIOUsageCollector", "process"]:
            continue
        values = dict(part.split("=", 1) for part in parts[2:] if "=" in part)
        yield values


def newio_progress(lines: list[str], job_id: int, pid: int) -> list[tuple[int, int, int, int]]:
    values = [(int(row["rchar"]), int(row["wchar"]), int(row["syscr"]), int(row["syscw"]))
              for row in _process_rows(lines)
              if row.get("job_id") == str(job_id) and row.get("pid") == str(pid)]
    assert any(all(b > a for a, b in zip(first, second)) for first, second in zip(values, values[1:])), (
        f"NewIO counters did not advance for job={job_id} pid={pid}: {values}"
    )
    return values


def assert_no_cross_attribution(lines: list[str], other_job: int, pid: int) -> None:
    assert not any(row.get("job_id") == str(other_job) and row.get("pid") == str(pid)
                   for row in _process_rows(lines)), f"pid {pid} attributed to control job {other_job}"


def has_job_snapshot(lines: list[str], job_id: int) -> bool:
    return any(line.split()[:2] == ["NewIOUsageCollector", f"job_id={job_id}"] for line in lines)


def assert_no_file_cross_attribution(lines: list[str], other_job: int, pid: int, path: str) -> None:
    for line in lines:
        parts = line.split()
        if parts[:2] != ["NewIOUsageCollector", "file_process"]:
            continue
        row = dict(part.split("=", 1) for part in parts[2:] if "=" in part)
        assert not (row.get("job_id") == str(other_job) and
                    (row.get("pid") == str(pid) or row.get("path") == path)), (
            f"target IO attributed to control job {other_job}: {row}"
        )


def newio_file_progress(lines: list[str], job_id: int, pid: int, path: str) -> list[tuple[int, int, int, int]]:
    values = []
    for line in lines:
        parts = line.split()
        if parts[:2] != ["NewIOUsageCollector", "file_process"]:
            continue
        row = dict(part.split("=", 1) for part in parts[2:] if "=" in part)
        if row.get("job_id") == str(job_id) and row.get("pid") == str(pid) and row.get("path") == path:
            values.append(tuple(int(row[key]) for key in ("rchar", "wchar", "syscr", "syscw")))
    assert any(all(b > a for a, b in zip(first, second)) for first, second in zip(values, values[1:])), (
        f"NewIO file counters did not advance for job={job_id} pid={pid} path={path}: {values}"
    )
    return values


def _start_io_workload(gate_workloads, scheduler: str):
    workload = gate_workloads(scheduler, duration=600,
                              workload_script="/vagrant/test_jobs/kernel_io_gate_workload.py",
                              slurm_oversubscribe=scheduler == "slurm")
    path = PurePosixPath(workload.evidence_path)
    assert path.suffix == ".json" and path.is_absolute() and len(path.parts) >= 5 and not any(
        part in {".", ".."} for part in path.parts
    ) and re.fullmatch(r"/[A-Za-z0-9_./-]+", workload.evidence_path) and not any(root == path or root in path.parents for root in
                  map(PurePosixPath, ("/tmp", "/var/tmp", "/dev/shm"))), (
        f"worker-visible controlled evidence path required: {path}"
    )
    return workload


def _read_newio_window(worker, offset: int) -> list[str]:
    program = ("import json,sys; f=open(sys.argv[1], 'rb'); f.seek(0,2); size=f.tell(); "
               "offset=int(sys.argv[2]); f.seek(offset); "
               "print(json.dumps({'size':size,'data':f.read().decode('utf-8')}))")
    result = worker.sudo(f"python3 -c {shlex.quote(program)} {shlex.quote(utils.JOBLENS_OUTPUT_LOG)} {offset}",
                         hide=True, timeout=10)
    payload = json.loads(result.stdout)
    assert int(payload["size"]) >= offset, "NewIO output truncated during attribution window"
    data = payload["data"]
    # Never parse a partly written last line as counter evidence.
    return data.rsplit("\n", 1)[0].splitlines() if "\n" in data else []


def _job_summaries(lines: list[str], job_id: int) -> list[tuple[int, int, int, int]]:
    values = []
    for line in lines:
        parts = line.split()
        if parts[:2] != ["NewIOUsageCollector", f"job_id={job_id}"]:
            continue
        row = dict(part.split("=", 1) for part in parts[1:] if "=" in part)
        values.append(tuple(int(row[key]) for key in ("rchar", "wchar", "syscr", "syscw")))
    return values


class ControlBaseline:
    """Only newly appended B summaries can establish a stable observation window."""

    def __init__(self, job_id: int, stable_seconds: float):
        self.job_id = job_id
        self.stable_seconds = stable_seconds
        self.count = 0
        self.value = None
        self.since = None
        self.last_lines = []

    def observe(self, lines: list[str], now: float):
        assert lines[:len(self.last_lines)] == self.last_lines, "control baseline output changed"
        self.last_lines = list(lines)
        values = _job_summaries(lines, self.job_id)
        assert len(values) >= self.count, "control summary stream truncated"
        previous_count = self.count
        for row in values[self.count:]:
            current = row[:2]
            if current != self.value:
                self.value = current
                self.since = now
        self.count = len(values)
        if (self.count > previous_count and self.count >= 2 and self.since is not None and
                now - self.since >= self.stable_seconds):
            return lines
        return None


def assert_control_summary_isolated(baseline_lines: list[str], after_lines: list[str],
                                    job_id: int, target_progress: list[tuple[int, int, int, int]]) -> bool:
    baseline = _job_summaries(baseline_lines, job_id)
    after = _job_summaries(after_lines, job_id)
    assert len(baseline) >= 2 and baseline[-1][:2] == baseline[-2][:2], f"control baseline not stable: {baseline}"
    assert len(after_lines) > len(baseline_lines) and after_lines[:len(baseline_lines)] == baseline_lines, (
        "control baseline output window changed"
    )
    assert len(after) > len(baseline), "control summary has no post-IO sample"
    target_delta = tuple(b - a for a, b in zip(target_progress[0], target_progress[-1]))
    assert target_delta[0] >= 1024 * 1024 and target_delta[1] >= 1024 * 1024, (
        f"target IO is not large enough to separate control noise: {target_delta}"
    )
    deltas = [tuple(b - a for a, b in zip(baseline[-1], row)) for row in after[len(baseline):]]
    for delta in deltas:
        assert all(value >= 0 for value in delta), f"control summary regressed: {delta}"
    # The caller takes B's complete snapshot only after A's growth window.
    delta = deltas[-1]
    # B is the independently paired CPU-only workload. Its startup IO was
    # excluded by the stable baseline; allow 128 KiB per direction afterward,
    # independent of A's volume. This rejects one-way contamination even when
    # A produces arbitrarily large traffic. Syscall counts are not precise IO
    # budgets and remain monotonic-only.
    assert delta[0] < 128 * 1024 and delta[1] < 128 * 1024, (
        f"control summary contaminated by target IO: control_delta={delta} target_delta={target_delta}"
    )
    # Also reject an earlier contaminated snapshot even if A later grows much
    # faster: B's later cumulative value may not be smaller than that snapshot.
    assert all(row[0] <= after[-1][0] and row[1] <= after[-1][1] for row in after[len(baseline):]), (
        "control summary was non-monotonic"
    )
    return True


def _require_slurm_pair_partition(controller) -> None:
    result = controller.run("scontrol show partition debug -o", hide=True, timeout=10)
    match = re.search(r"(?:^|\s)OverSubscribe=YES:(\d+)(?:\s|$)", result.stdout)
    assert match and int(match.group(1)) >= 2, f"M4 requires debug OverSubscribe=YES:2: {result.stdout}"


@contextmanager
def _started_io(worker, start_path: str):
    try:
        worker.sudo(f"touch {shlex.quote(start_path)}", hide=True, timeout=10)
        yield
    finally:
        # Host owns the root-created marker, including after a lost touch reply.
        worker.sudo(f"rm -f {shlex.quote(start_path)}", hide=True, timeout=10)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_production_probe_attributes_io_to_own_job(scheduler, gate_workloads, controller, worker, joblens_api):
    # B is an independently paired CPU-only job. Its fixture owns scheduler cleanup.
    if scheduler == "slurm":
        _require_slurm_pair_partition(controller)
    control = gate_workloads(scheduler, duration=600, slurm_oversubscribe=scheduler == "slurm")
    target = _start_io_workload(gate_workloads, scheduler)
    target_id = int(utils.wait_gate_job(joblens_api, target)["JobID"])
    control_id = int(utils.wait_gate_job(joblens_api, control)["JobID"])
    assert target_id != control_id
    def attached(job_id):
        response = joblens_api.get(f"/joblens/v2/jobs/{job_id}/collection")
        assert response.status_code == 200
        status = response.json()
        return "new_io_usage" in status["desired_collectors"] and "new_io_usage" in status["applied_collectors"]
    utils.wait_phase("NewIO attached to both jobs", lambda: attached(target_id) and attached(control_id), 60)
    # Keep startup/attachment IO outside the clean window.  Two equal job
    # snapshots after both workloads attach establish the control baseline.
    offset = utils.sample_offset(worker)
    baseline_tracker = ControlBaseline(control_id, 3.0)
    baseline_end = 0
    def stable_baseline():
        nonlocal baseline_end
        lines = _read_newio_window(worker, offset)
        result = baseline_tracker.observe(lines, time.monotonic())
        if result:
            baseline_end = offset + len(("\n".join(result) + "\n").encode("utf-8"))
        return result
    baseline_lines = utils.wait_phase("stable control NewIO baseline before target IO", stable_baseline, 60)
    start_path = target.evidence_path + '.io-start'
    summary_evidence = {}
    def evidence():
        lines = _read_newio_window(worker, offset)
        assert_no_cross_attribution(lines, control_id, target.worker["pid"])
        assert_no_file_cross_attribution(lines, control_id, target.worker["pid"], target.evidence_path[:-5] + ".io")
        progress = newio_progress(lines, target_id, target.worker["pid"])
        newio_file_progress(lines, target_id, target.worker["pid"], target.evidence_path[:-5] + ".io")
        assert has_job_snapshot(lines, control_id), "control has no NewIO job snapshot"
        assert progress[-1][0] - progress[0][0] >= 1024 * 1024
        assert progress[-1][1] - progress[0][1] >= 1024 * 1024
        return progress, len(_job_summaries(lines, control_id))
    print(f"NewIO control baseline job={control_id} byte_window=[{offset},{baseline_end}) "
          f"summaries={len(_job_summaries(baseline_lines, control_id))}", flush=True)
    with _started_io(worker, start_path):
        progress, observed_control = utils.wait_phase("production NewIO PID/job counter growth", evidence, 90)
        def control_after_target():
            latest = _read_newio_window(worker, offset)
            if len(_job_summaries(latest, control_id)) <= observed_control:
                return None
            return latest
        control_lines = utils.wait_phase("control summary through target IO", control_after_target, 10)
        assert_control_summary_isolated(baseline_lines, control_lines, control_id, progress)
        summary_evidence["baseline"] = _job_summaries(baseline_lines, control_id)[-1]
        summary_evidence["after"] = _job_summaries(control_lines, control_id)[-1]
        lines = _read_newio_window(worker, offset)
        assert_no_cross_attribution(lines, control_id, target.worker["pid"])
        assert_no_file_cross_attribution(lines, control_id, target.worker["pid"], target.evidence_path[:-5] + ".io")
        stat = worker.run(f"cat /proc/{target.worker['pid']}/stat", hide=True, timeout=10).stdout
        assert int(stat.rsplit(") ", 1)[1].split()[19]) == target.worker["start_ticks"]
        print(f"NewIO target={target.identity} job={target_id} pid={target.worker} progress={progress} "
              f"control={control.identity} job={control_id} summary={summary_evidence}", flush=True)
        for workload in (target, control):
            utils.release_gate_workload(worker, workload)
        for workload in (target, control):
            utils.wait_phase("scheduler and workload successful completion",
                             lambda: utils.verify_natural_completion(controller, worker, workload), 120)
