"""v1 manual routes must forward authenticated requests to the Core boundary."""

from __future__ import annotations

import pytest
from flask import Flask

from trigger.api import auth
from trigger.api.routes import register_routes
from trigger.core import tools
from trigger.core.rpc_client import RPCError


TOKEN = "test-token-do-not-use"
CONDOR = {"opt": "add", "JobID": 41, "slot": "slot1_1",
          "Lens": ["cpumem_collector"], "sub_attr": {"cluster_id": 41, "proc_id": 0}}
SLURM = {"opt": "add", "JobID": 41, "Lens": ["cpumem_collector"],
         "sub_attr": {"job_id": 41, "step_id": 0}}


class CorePeer:
    def __init__(self, response=None, error=None):
        self.response = response or {"status": "success", "JobID": "41", "revision": 1}
        self.error = error
        self.calls = []

    def call(self, method, params):
        self.calls.append((method, params))
        if self.error:
            raise self.error
        return self.response


@pytest.fixture
def client_and_peer(monkeypatch):
    monkeypatch.setenv(auth.AUTH_ENV, "on")
    monkeypatch.setenv(auth.TOKEN_ENV, TOKEN)
    peer = CorePeer()
    monkeypatch.setattr(tools, "_rpc_client_and_methods", lambda: (peer, {"jobs/upsert", "jobs/stop", "jobs/erase"}))
    # Current Condor discovery returns execution-scope evidence as well as PIDs.
    monkeypatch.setattr(tools, "find_slot_processes", lambda slot: (0, [1234, 1235], ""))
    monkeypatch.setattr(tools, "get_job_processes", lambda job: [("node", "1234", "work"), ("node", "1235", "work")])
    app = Flask(__name__)
    register_routes(app, None, None, None, None)
    return app.test_client(), peer


@pytest.mark.parametrize("path,body,expected", [
    ("/joblens/condor_job", CONDOR,
     {"opt": "add", "type": "job.condor", "JobID": 41, "JobPIDs": [1234, 1235],
      "Lens": ["cpumem_collector"], "sub_attr": {"cluster_id": 41, "proc_id": 0}}),
    ("/joblens/slurm_job", SLURM,
     {"opt": "add", "type": "job.slurm", "JobID": 41, "JobPIDs": [1234, 1235],
      "Lens": ["cpumem_collector"], "sub_attr": {"job_id": 41, "step_id": 0}}),
])
def test_manual_add_routes_send_exact_upsert(client_and_peer, path, body, expected):
    client, peer = client_and_peer
    response = client.post(path, json=body, headers={"Authorization": f"Bearer {TOKEN}"})
    assert response.status_code == 200
    assert response.get_json()["status"] == "ok"
    assert peer.calls == [("jobs/upsert", expected)]


def test_condor_forwards_discovered_execution_scope(client_and_peer, monkeypatch):
    client, peer = client_and_peer
    monkeypatch.setattr(tools, "find_slot_processes", lambda slot: (1200, [1234, 1235], "/fixture/slot1_1"))
    response = client.post("/joblens/condor_job", json=CONDOR,
                           headers={"Authorization": f"Bearer {TOKEN}"})
    assert response.status_code == 200
    assert peer.calls == [("jobs/upsert", {
        "opt": "add", "type": "job.condor", "JobID": 41, "JobPIDs": [1234, 1235],
        "Lens": ["cpumem_collector"], "sub_attr": {
            "cluster_id": 41, "proc_id": 0, "starter_pid": 1200,
            "slots_cgroup_path": "/fixture/slot1_1"}})]


@pytest.mark.parametrize("path,body", [("/joblens/condor_job", CONDOR), ("/joblens/slurm_job", SLURM)])
@pytest.mark.parametrize("header,status", [({}, 401), ({"Authorization": "Bearer wrong"}, 403)])
def test_manual_add_rejects_unauthorized_without_core_call(client_and_peer, path, body, header, status):
    client, peer = client_and_peer
    response = client.post(path, json=body, headers=header)
    assert response.status_code == status
    assert peer.calls == []


@pytest.mark.parametrize("path,body", [("/joblens/condor_job", CONDOR), ("/joblens/slurm_job", SLURM)])
@pytest.mark.parametrize("error", [False, True], ids=["core-rejected", "core-unavailable"])
def test_manual_add_core_error_never_reports_success(client_and_peer, path, body, error):
    client, peer = client_and_peer
    if error:
        peer.error = RPCError("unavailable")
    else:
        peer.response = {"status": "error", "code": "rejected", "msg": "rejected"}
    response = client.post(path, json=body, headers={"Authorization": f"Bearer {TOKEN}"})
    assert response.status_code == 500
    assert response.get_json().get("status") != "ok"
    assert len(peer.calls) == 1


@pytest.mark.parametrize("erase,method", [(False, "jobs/stop"), (True, "jobs/erase")])
def test_legacy_remove_distinguishes_stop_from_erase(client_and_peer, erase, method):
    client, peer = client_and_peer
    response = client.post("/joblens/job", json={"opt": "remove", "type": "job.common", "JobID": 41,
                                                  "Lens": ["cpumem_collector"], "erase": erase},
                           headers={"Authorization": f"Bearer {TOKEN}"})
    assert response.status_code == 200
    assert peer.calls == [(method, {"opt": "remove", "type": "job.common", "JobID": 41,
                                    "Lens": ["cpumem_collector"]})]
