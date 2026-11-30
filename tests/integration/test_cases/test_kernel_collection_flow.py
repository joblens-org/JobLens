"""Production NewIO attribution through the candidate service, never a fixture BPF map."""

import inspect
import json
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


def _require_m3_r1(gate_workloads=None):
    # Refuse the old helper and fixture before either scheduler job is submitted.
    submit = utils.start_gate_workload
    if (not {"workload_script", "slurm_oversubscribe"} <= set(inspect.signature(submit).parameters) or
        (gate_workloads is not None and not {"workload_script", "slurm_oversubscribe"} <=
         set(inspect.signature(gate_workloads).parameters))):
        raise RuntimeError("M3 R1 worker-visible workload_script and slurm_oversubscribe helper is required before IO submission")
    return submit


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


def _require_slurm_pair_partition(controller) -> None:
    result = controller.run("scontrol show partition debug -o", hide=True, timeout=10)
    match = re.search(r"(?:^|\s)OverSubscribe=YES:(\d+)(?:\s|$)", result.stdout)
    assert match and int(match.group(1)) >= 2, f"M4 requires debug OverSubscribe=YES:2: {result.stdout}"


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_production_probe_attributes_io_to_own_job(scheduler, gate_workloads, controller, worker, joblens_api):
    # B is an independently paired CPU-only job. Its fixture owns scheduler cleanup.
    _require_m3_r1(gate_workloads)
    if scheduler == "slurm":
        _require_slurm_pair_partition(controller)
    control = gate_workloads(scheduler, duration=600, slurm_oversubscribe=scheduler == "slurm")
    offset = utils.sample_offset(worker)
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
    def evidence():
        lines = _read_newio_window(worker, offset)
        assert_no_cross_attribution(lines, control_id, target.worker["pid"])
        assert_no_file_cross_attribution(lines, control_id, target.worker["pid"], target.evidence_path[:-5] + ".io")
        progress = newio_progress(lines, target_id, target.worker["pid"])
        newio_file_progress(lines, target_id, target.worker["pid"], target.evidence_path[:-5] + ".io")
        assert has_job_snapshot(lines, control_id), "control has no NewIO job snapshot"
        return progress
    progress = utils.wait_phase("production NewIO PID/job counter growth", evidence, 90)
    lines = _read_newio_window(worker, offset)
    assert_no_cross_attribution(lines, control_id, target.worker["pid"])
    assert_no_file_cross_attribution(lines, control_id, target.worker["pid"], target.evidence_path[:-5] + ".io")
    stat = worker.run(f"cat /proc/{target.worker['pid']}/stat", hide=True, timeout=10).stdout
    assert int(stat.rsplit(") ", 1)[1].split()[19]) == target.worker["start_ticks"]
    print(f"NewIO target={target.identity} job={target_id} pid={target.worker} progress={progress} "
          f"control={control.identity} job={control_id}", flush=True)
    for workload in (target, control):
        utils.release_gate_workload(worker, workload)
    for workload in (target, control):
        utils.wait_phase("scheduler and workload successful completion",
                         lambda: utils.verify_natural_completion(controller, worker, workload), 120)
