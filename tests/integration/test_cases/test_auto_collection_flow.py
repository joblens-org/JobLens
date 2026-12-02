"""End-to-end automatic discovery and collection, with no manual registration."""

import time

import pytest

from utils import (phase_deadline, release_gate_workload, sample_offset, verify_natural_completion, wait_gate_attached,
                   wait_gate_job, wait_natural_quiet, wait_gate_samples, wait_phase)


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_auto_profile_produces_samples(scheduler, gate_workloads, controller, worker, joblens_api):
    # Offset precedes submission because automatic collection can attach immediately.
    offset = sample_offset(worker)
    workload = gate_workloads(scheduler)
    job = wait_gate_job(joblens_api, workload)
    job_id = int(job["JobID"])
    wait_gate_attached(joblens_api, job_id)
    wait_gate_samples(worker, offset, job_id, workload.worker)

    with phase_deadline("release through scheduler exit and writer drain", 30):
        release_gate_workload(worker, workload)
        wait_phase("scheduler natural exit", lambda: verify_natural_completion(controller, worker, workload), 30)
        wait_natural_quiet(joblens_api, worker, job_id)


def test_services_stop_restart_and_collect_new_job(gate_workloads, worker, joblens_api):
    for action, service in (("stop", "joblens-trigger"), ("stop", "joblens"),
                            ("start", "joblens"), ("start", "joblens-trigger")):
        started = time.monotonic()
        worker.sudo(f"systemctl {action} {service}", hide=True, timeout=30)
        assert time.monotonic() - started < 30, f"{service} {action} exceeded 30s"
    print("Core and Trigger stopped and restarted within their individual 30s bounds", flush=True)
    wait_phase("authorized status after restart", lambda: joblens_api.get("/joblens/v2/status").status_code == 200, 30)
    offset = sample_offset(worker)
    workload = gate_workloads("condor")
    job = wait_gate_job(joblens_api, workload)
    job_id = int(job["JobID"])
    wait_gate_attached(joblens_api, job_id)
    wait_gate_samples(worker, offset, job_id, workload.worker)
