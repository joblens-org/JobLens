"""Manual-only profiles must collect the scheduler's actual process generation."""

from utils import (
    assert_manual_profile, assert_unauthorized_trigger_absent, exact_job_record,
    list_v2_jobs, sample_offset, trigger_payload,
    wait_gate_attached, wait_gate_job, wait_gate_quiet, wait_gate_samples, wait_phase,
)


def _manual_flow(scheduler, gate_workloads, worker, api):
    assert_manual_profile(api)
    workload = gate_workloads(scheduler)
    assert_unauthorized_trigger_absent(api, workload)
    offset = sample_offset(worker)
    path, payload = trigger_payload(workload)
    response = api.post_json(path, payload)
    assert response.status_code == 200, f"manual trigger: HTTP {response.status_code}: {response.text[:300]}"
    assert response.json()["status"] == "ok"
    record = wait_gate_job(api, workload)
    job_id = int(record["JobID"])
    wait_gate_attached(api, job_id)
    wait_gate_samples(worker, offset, job_id, workload.worker)
    response = api.post_json(f"/joblens/v2/jobs/{job_id}/stop", {})
    assert response.status_code == 200, f"stop: HTTP {response.status_code}: {response.text[:300]}"
    wait_gate_quiet(api, worker, job_id)


def test_manual_condor_produces_samples(gate_workloads, worker, joblens_api):
    _manual_flow("condor", gate_workloads, worker, joblens_api)


def test_manual_slurm_produces_samples(gate_workloads, worker, joblens_api):
    _manual_flow("slurm", gate_workloads, worker, joblens_api)


def test_manual_condor_single_seed_expands_and_samples(gate_workloads, worker, joblens_api):
    assert_manual_profile(joblens_api)
    target = gate_workloads("condor")
    other = gate_workloads("condor")
    assert target.slot != other.slot, "exclusion job must have a different scheduler slot"
    assert exact_job_record(list_v2_jobs(joblens_api), target.identity) is None
    cluster, proc = map(int, target.native_id.split("."))
    offset = sample_offset(worker)
    payload = {"type": "job.condor", "JobPIDs": [target.parent["pid"]],
               "Lens": ["cpumem_collector"],
               "sub_attr": {"cluster_id": cluster, "proc_id": proc,
                            "scheduler_name": target.identity["clusterTag"],
                            "collector_host": target.identity["clusterName"]}}
    response = joblens_api.put_json("/joblens/v2/jobs", payload)
    assert response.status_code == 200, f"single-seed upsert: HTTP {response.status_code}: {response.text[:300]}"
    record = wait_gate_job(joblens_api, target)
    job_id = int(record["JobID"])

    def membership():
        row = exact_job_record(list_v2_jobs(joblens_api), target.identity)
        if not row:
            return None
        identities = {(item["pid"], item["start_ticks"]) for item in row["pid_identities"]}
        assert (other.worker["pid"], other.worker["start_ticks"]) not in identities, "other job leaked into target"
        assert (target.worker["pid"], target.worker["start_ticks"]) in identities, "unseeded member missing"
        return row

    wait_phase("single-seed expansion", membership, 60)
    wait_gate_attached(joblens_api, job_id)
    rows = wait_gate_samples(worker, offset, job_id, target.worker)
    assert all(p.get("pid") != other.worker["pid"] for row in rows
               if str(row.get("_job_id")) == str(job_id) for p in row.get("process_data", []))
    for process in (target.worker, other.worker):
        stat = worker.run(f"cat /proc/{process['pid']}/stat", hide=True, timeout=10).stdout
        assert int(stat.rsplit(") ", 1)[1].split()[19]) == process["start_ticks"], "exclusion workload no longer live"
    # Recheck the exclusion on a fresh current JobRecord as well as the samples.
    membership()
    response = joblens_api.post_json(f"/joblens/v2/jobs/{job_id}/stop", {})
    assert response.status_code == 200
    wait_gate_quiet(joblens_api, worker, job_id)
