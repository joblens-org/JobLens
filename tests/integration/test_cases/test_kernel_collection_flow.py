"""Production NewIO attribution through the candidate service, never a fixture BPF map."""

import json
import math
from contextlib import contextmanager
from pathlib import PurePosixPath
import re
import shlex

import pytest
import utils


def _process_rows(lines: list[str]):
    for line in lines:
        parts = line.split()
        if parts[:2] != ["NewIOUsageCollector", "process"]:
            continue
        values = dict(part.split("=", 1) for part in parts[2:] if "=" in part)
        yield values


def newio_progress(lines: list[str], job_id: int, pid: int, *, missing=AssertionError) -> list[tuple[int, int, int, int]]:
    values = [(int(row["rchar"]), int(row["wchar"]), int(row["syscr"]), int(row["syscw"]))
              for row in _process_rows(lines)
              if row.get("job_id") == str(job_id) and row.get("pid") == str(pid)]
    if not any(all(b > a for a, b in zip(first, second)) for first, second in zip(values, values[1:])):
        raise missing(f"NewIO counters did not advance for job={job_id} pid={pid}: {values}")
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


def assert_no_foreign_target(lines: list[str], own_job: int, pid: int, path: str) -> None:
    """The target PID or its unique file must not occur under any other JobID."""
    for line in lines:
        parts = line.split()
        if len(parts) < 3 or parts[0] != "NewIOUsageCollector" or parts[1] not in {"process", "file", "file_process"}:
            continue
        row = dict(part.split("=", 1) for part in parts[2:] if "=" in part)
        if row.get("job_id") != str(own_job) and (row.get("pid") == str(pid) or row.get("path") == path):
            raise AssertionError(f"target attributed to foreign job: {row}")


def _require_no_foreign_target(worker, offset: int, own_job: int, workload) -> None:
    lines = _read_newio_window(worker, offset)
    assert_no_foreign_target(lines, own_job, workload.worker["pid"], workload.evidence_path[:-5] + ".io")


def newio_file_progress(lines: list[str], job_id: int, pid: int, path: str, *, missing=AssertionError) -> list[tuple[int, int, int, int]]:
    values = []
    for line in lines:
        parts = line.split()
        if parts[:2] != ["NewIOUsageCollector", "file_process"]:
            continue
        row = dict(part.split("=", 1) for part in parts[2:] if "=" in part)
        if row.get("job_id") == str(job_id) and row.get("pid") == str(pid) and row.get("path") == path:
            values.append(tuple(int(row[key]) for key in ("rchar", "wchar", "syscr", "syscw")))
    if not any(all(b > a for a, b in zip(first, second)) for first, second in zip(values, values[1:])):
        raise missing(f"NewIO file counters did not advance for job={job_id} pid={pid} path={path}: {values}")
    return values


def assert_control_probe(lines: list[str], job_id: int, pid: int, path: str, *, missing=AssertionError):
    """Require B summary and probe bytes to grow comparably in two samples.

    The job and per-FD maps are separate reads, so this is an observed
    magnitude check rather than an atomic attribution proof.
    """
    blocks = []
    current = None
    for line in lines:
        parts = line.split()
        if len(parts) < 2 or parts[0] != "NewIOUsageCollector":
            continue
        if parts[1].startswith("job_id="):
            row = dict(field.split("=", 1) for field in parts[1:] if "=" in field)
            current = {"job": row.get("job_id"), "summary": row, "process": None, "file": None}
            blocks.append(current)
        elif current is not None and parts[1] in {"process", "file_process"}:
            row = dict(field.split("=", 1) for field in parts[2:] if "=" in field)
            if row.get("job_id") != current["job"] or row.get("pid") != str(pid):
                continue
            if parts[1] == "process":
                current["process"] = row
            elif row.get("path") == path:
                current["file"] = row
    names = ("rchar", "wchar", "syscr", "syscw")
    matched = []
    for block in blocks:
        if block["job"] == str(job_id) and block["process"] is not None and block["file"] is not None:
            matched.append(tuple(tuple(int(block[key][name]) for name in names)
                                 for key in ("summary", "process", "file")))
    for first, second in zip(matched, matched[1:]):
        deltas = [tuple(b - a for a, b in zip(before, after)) for before, after in zip(first, second)]
        # Summary and FD counters are separate, non-atomic map reads. Permit
        # half a 4 KiB workload operation per direction rather than exact
        # equality or syscall-count synchronization; 1-byte unrelated summary
        # noise must not validate a real 4 KiB target-file increment.
        if (all(all(value > 0 for value in delta) for delta in deltas) and
                all(deltas[0][i] >= max(2048, deltas[2][i] // 2) for i in (0, 1))):
            return matched
    raise missing(f"control NewIO probe positive missing same-block growth: {matched}")


def _post_edge_b_sample(journal_json: str, job_id: int) -> bool:
    """Two fresh B aggregations prove the earlier B callback finished emitting."""
    marker = f"NewIOUsageCollector: detail aggregation job_id={job_id} "
    count = 0
    for line in journal_json.splitlines():
        entry = json.loads(line)
        if marker in entry["MESSAGE"]:
            count += 1
    return count >= 2


def _file_writer_errors(worker):
    state = utils.writer_output_status(worker)
    writers = [writer for writer in state["writers"] if writer["name"] == "file_writer"]
    assert len(writers) == 1, "file_writer missing or ambiguous"
    writer = writers[0]
    fields = ("rejected_full", "rejected_too_large", "rejected_closed", "rejected_invalid",
              "rejected_failed", "flush_errors")
    return state["process_run_id"], tuple(int(writer[field]) for field in fields)


def _wait_control_post_edge(worker, job_id: int) -> int:
    """Observe two real B aggregations after a cursor fixed beyond A drain."""
    # A collector drain has already completed on the worker before this
    # cursor is acquired. All following journal entries are causal successors,
    # without relying on wall-clock granularity or delayed FileWriter output.
    utils.wait_writer_idle(worker)
    before = _file_writer_errors(worker)
    # Capture the file boundary before the journal cursor. Any completed B
    # samples between these SSH calls are in the file window, but not counted
    # toward the two post-cursor aggregations below.
    edge_offset = utils.sample_offset(worker)
    result = worker.sudo("journalctl -u joblens -n 0 --show-cursor --no-pager", hide=True, timeout=10)
    assert "-- cursor: " in result.stdout
    cursor = result.stdout.rsplit("-- cursor: ", 1)[1].strip()
    assert cursor and "\n" not in cursor
    def sample():
        result = worker.sudo(f"journalctl -u joblens --after-cursor={shlex.quote(cursor)} "
                             "--no-pager -o json", hide=True, timeout=10)
        return _post_edge_b_sample(result.stdout, job_id)
    utils.wait_phase("control production sampling after target drain", sample, 30)
    # The same periodic collector lane serializes B's next sample: a later B
    # aggregation means the earlier post-cursor B sample completed emission.
    # A successful enqueue and flush are required to link that aggregation to
    # the final FileWriter read, not just an empty or failed queue.
    utils.wait_writer_idle(worker)
    assert _file_writer_errors(worker) == before, "file_writer rejected or failed post-edge output"
    new_lines = _read_newio_window(worker, edge_offset)
    assert has_job_snapshot(new_lines, job_id), "post-edge B summary not written"
    return edge_offset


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


def _job_periods(lines: list[str], job_id: int) -> list[float]:
    periods = []
    for line in lines:
        parts = line.split()
        if parts[:2] != ["NewIOUsageCollector", f"job_id={job_id}"]:
            continue
        row = dict(part.split("=", 1) for part in parts[1:] if "=" in part)
        period = float(row["collect_period"])
        assert math.isfinite(period) and period >= 0, "invalid control collect_period"
        periods.append(period)
    return periods


class ControlBaseline:
    """Only newly appended B summaries can establish a stable observation window."""

    def __init__(self, job_id: int, stable_seconds: float):
        self.job_id = job_id
        self.stable_seconds = stable_seconds
        self.count = 0
        self.value = None
        self.duration = 0.0
        self.last_lines = []

    def observe(self, lines: list[str]):
        assert lines[:len(self.last_lines)] == self.last_lines, "control baseline output changed"
        values = _job_summaries(lines, self.job_id)
        assert len(values) >= self.count, "control summary stream truncated"
        previous_count = self.count
        periods = _job_periods(lines, self.job_id)
        for period, row in zip(periods[self.count:], values[self.count:]):
            current = row[:2]
            if current != self.value:
                self.value = current
                self.duration = 0.0
            else:
                self.duration += period
        self.count = len(values)
        self.last_lines = list(lines)
        if self.count > previous_count and self.count >= 2 and self.duration >= self.stable_seconds:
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
    assert sum(_job_periods(after_lines, job_id)[len(baseline):]) > 0, "control post-IO sample has no collect_period"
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
        paths = (start_path, start_path[:-len(".io-start")] + ".io-stop",
                 start_path[:-len(".io-start")] + ".io-stopped")
        worker.sudo("rm -f " + " ".join(shlex.quote(path) for path in paths), hide=True, timeout=10)


def _assert_membership(row: dict, workload, *, missing=AssertionError) -> bool:
    members = {(item["pid"], item["start_ticks"]) for item in row["pid_identities"]}
    expected = {(process["pid"], process["start_ticks"]) for process in (workload.parent, workload.worker)}
    if not expected <= members:
        raise missing(f"control job missing process identities: expected={expected} actual={members}")
    return True


def _check_final_io_window(lines: list[str], baseline_lines: list[str], control_id: int,
                           target_id: int, target_pid: int, target_path: str,
                           target_progress: list[tuple[int, int, int, int]]) -> None:
    assert_no_foreign_target(lines, target_id, target_pid, target_path)
    assert_control_summary_isolated(baseline_lines, lines, control_id, target_progress)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_production_probe_attributes_io_to_own_job(scheduler, gate_workloads, controller, worker, joblens_api):
    # Both jobs use the production NewIO probe. B first runs a small independent
    # IO workload, proves its own attribution, then stays alive without IO.
    if scheduler == "slurm":
        _require_slurm_pair_partition(controller)
    control = _start_io_workload(gate_workloads, scheduler)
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
    def membership(*, missing=AssertionError):
        response = joblens_api.get(f"/joblens/v2/jobs/{control_id}")
        assert response.status_code == 200
        return _assert_membership(response.json(), control, missing=missing)
    utils.wait_phase("control job process identity membership", lambda: membership(missing=utils.PhaseNotReady), 60)
    probe_offset = utils.sample_offset(worker)
    control_start = control.evidence_path + ".io-start"
    control_stop = control.evidence_path + ".io-stop"
    control_stopped = control.evidence_path + ".io-stopped"
    with _started_io(worker, control_start):
        def positive_control():
            lines = _read_newio_window(worker, probe_offset)
            return assert_control_probe(lines, control_id, control.worker["pid"], control.evidence_path[:-5] + ".io",
                                        missing=utils.PhaseNotReady)
        control_progress = utils.wait_phase("control production NewIO PID/file positive", positive_control, 60)
        assert_no_foreign_target(_read_newio_window(worker, probe_offset), control_id, control.worker["pid"],
                                 control.evidence_path[:-5] + ".io")
        worker.sudo(f"touch {shlex.quote(control_stop)}", hide=True, timeout=10)
        utils.wait_phase("control IO stopped", lambda: worker.sudo(
            f"test -f {shlex.quote(control_stopped)}", hide=True, warn=True, timeout=10).ok, 10)
        membership()
    print(f"NewIO control probe job={control_id} pid={control.worker} progress={control_progress}", flush=True)

    # The B probe has stopped and its start/stop markers are removed. Only new
    # B summaries, timed by production collect_period, establish the baseline.
    offset = utils.sample_offset(worker)
    baseline_tracker = ControlBaseline(control_id, 3.0)
    baseline_end = 0
    def stable_baseline():
        nonlocal baseline_end
        lines = _read_newio_window(worker, offset)
        result = baseline_tracker.observe(lines)
        if result:
            baseline_end = offset + len(("\n".join(result) + "\n").encode("utf-8"))
        return result
    baseline_lines = utils.wait_phase("stable control NewIO baseline before target IO", stable_baseline, 60)
    start_path = target.evidence_path + '.io-start'
    summary_evidence = {}
    def read_active_window():
        lines = _read_newio_window(worker, offset)
        # A's producer is still alive for this observation; detect a PID/file
        # attributed to *any* other job immediately, not only explicit B.
        assert_no_foreign_target(lines, target_id, target.worker["pid"], target.evidence_path[:-5] + ".io")
        return lines
    def evidence():
        lines = read_active_window()
        progress = newio_progress(lines, target_id, target.worker["pid"], missing=utils.PhaseNotReady)
        newio_file_progress(lines, target_id, target.worker["pid"], target.evidence_path[:-5] + ".io",
                            missing=utils.PhaseNotReady)
        if not has_job_snapshot(lines, control_id):
            raise utils.PhaseNotReady("control has no NewIO job snapshot")
        if any(progress[-1][i] - progress[0][i] < 1024 * 1024 for i in (0, 1)):
            raise utils.PhaseNotReady(f"waiting for 1 MiB of target reads and writes: {progress}")
        return progress, len(_job_summaries(lines, control_id))
    print(f"NewIO control baseline job={control_id} byte_window=[{offset},{baseline_end}) "
          f"summaries={len(_job_summaries(baseline_lines, control_id))}", flush=True)
    with _started_io(worker, start_path):
        try:
            progress, observed_control = utils.wait_phase("production NewIO PID/job counter growth", evidence, 90)
        except BaseException:
            _require_no_foreign_target(worker, offset, target_id, target)
            raise
        def control_after_target():
            latest = read_active_window()
            if len(_job_summaries(latest, control_id)) <= observed_control:
                return None
            return latest
        control_lines = utils.wait_phase("control summary through target IO", control_after_target, 10)
        assert_control_summary_isolated(baseline_lines, control_lines, control_id, progress)
        summary_evidence["baseline"] = _job_summaries(baseline_lines, control_id)[-1]
        summary_evidence["after"] = _job_summaries(control_lines, control_id)[-1]
        lines = read_active_window()
        _check_final_io_window(lines, baseline_lines, control_id, target_id, target.worker["pid"],
                               target.evidence_path[:-5] + ".io", progress)
        stat = worker.run(f"cat /proc/{target.worker['pid']}/stat", hide=True, timeout=10).stdout
        assert int(stat.rsplit(") ", 1)[1].split()[19]) == target.worker["start_ticks"]
        print(f"NewIO target={target.identity} job={target_id} pid={target.worker} progress={progress} "
              f"control={control.identity} job={control_id} summary={summary_evidence}", flush=True)
        utils.release_gate_workload(worker, target)
        utils.wait_phase("target scheduler and workload successful completion",
                         lambda: utils.verify_natural_completion(controller, worker, target), 120)
        # A's producer is now stopped. Drain its collector before placing the
        # B observation edge, then inspect the full FileWriter window.
        # Ensure the target collector has detached/drained (or archived) before
        # asserting the final writer window; target completion alone isn't drain.
        def target_drained():
            response = joblens_api.get(f"/joblens/v2/jobs/{target_id}")
            if response.status_code == 404:
                return True
            assert response.status_code == 200
            if response.json().get("state") == "closing":
                return False
            collection = joblens_api.get(f"/joblens/v2/jobs/{target_id}/collection")
            if collection.status_code == 404:
                return True
            assert collection.status_code == 200
            status = collection.json()
            return not status["applied_collectors"] and not status.get("draining", False)
        utils.wait_phase("target collector drain after release", target_drained, 30)
        post_edge_offset = _wait_control_post_edge(worker, control_id)
        utils.wait_writer_idle(worker)
        final_lines = _read_newio_window(worker, offset)
        post_edge_lines = _read_newio_window(worker, post_edge_offset)
        assert has_job_snapshot(post_edge_lines, control_id), "final B post-edge summary missing"
        _check_final_io_window(final_lines, baseline_lines, control_id, target_id, target.worker["pid"],
                               target.evidence_path[:-5] + ".io", progress)
        utils.release_gate_workload(worker, control)
        utils.wait_phase("control scheduler and workload successful completion",
                         lambda: utils.verify_natural_completion(controller, worker, control), 120)
