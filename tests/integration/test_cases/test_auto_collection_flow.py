"""End-to-end automatic discovery and collection, with no manual registration."""

import time

import pytest

from utils import sample_offset, wait_gate_attached, wait_gate_job, wait_natural_quiet, wait_gate_samples, wait_phase


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_auto_profile_produces_samples(scheduler, gate_workloads, controller, worker, joblens_api):
    # Offset precedes submission because automatic collection can attach immediately.
    offset = sample_offset(worker)
    workload = gate_workloads(scheduler, duration=45)
    job = wait_gate_job(joblens_api, workload)
    job_id = int(job["JobID"])
    wait_gate_attached(joblens_api, job_id)
    wait_gate_samples(worker, offset, job_id, workload.worker)

    def exited():
        if scheduler == "condor":
            result = controller.run(f"condor_q {workload.native_id} -autoformat JobStatus", hide=True, timeout=10)
            return not result.stdout.strip()
        result = controller.run(f"squeue -h -j {workload.native_id}", hide=True, timeout=10)
        return not result.stdout.strip()

    wait_phase("scheduler natural exit", exited, 120)
    wait_natural_quiet(joblens_api, worker, job_id)


def test_services_stop_restart_and_collect_new_job(gate_workloads, worker, joblens_api):
    for action, service in (("stop", "joblens-trigger"), ("stop", "joblens"),
                            ("start", "joblens"), ("start", "joblens-trigger")):
        started = time.monotonic()
        worker.sudo(f"systemctl {action} {service}", hide=True, timeout=30)
        assert time.monotonic() - started < 30, f"{service} {action} exceeded 30s"
    wait_phase("authorized status after restart", lambda: joblens_api.get("/joblens/v2/status").status_code == 200, 30)
    offset = sample_offset(worker)
    workload = gate_workloads("condor", duration=45)
    job = wait_gate_job(joblens_api, workload)
    job_id = int(job["JobID"])
    wait_gate_attached(joblens_api, job_id)
    wait_gate_samples(worker, offset, job_id, workload.worker)
