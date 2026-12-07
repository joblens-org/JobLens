"""Exercise gate readiness without provisioning a scheduler or worker."""

import importlib
import shlex
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import requests
from urllib3.util import connection
from test_m3_collection_helpers import utils  # noqa: F401


@pytest.fixture
def profile(monkeypatch, utils):
    cases = Path(__file__).resolve().parents[1] / "test_cases"
    monkeypatch.syspath_prepend(str(cases))
    with patch.dict(sys.modules, utils=utils):
        for name in ("profile_http_stream", "profile_lifecycle", "test_profile_collectors"):
            sys.modules.pop(name, None)
        yield importlib.import_module("test_profile_collectors")


def test_absent_fixture_receipts_wait_but_published_wrong_identity_fails(profile, monkeypatch):
    workload = profile.Workload(None, "/fixture", "target")
    checks = (workload.read_ready, lambda: workload._ack("work"))
    monkeypatch.setattr(profile, "_json_file", lambda *_: None)
    for check in checks:
        with pytest.raises(profile.utils.PhaseNotReady):
            check()
    monkeypatch.setattr(profile, "_json_file", lambda *_: {"role": "other", "seq": 99})
    for check in checks:
        with pytest.raises(AssertionError):
            check()


def test_lagging_window_cannot_hide_gap_in_other_collector(profile, monkeypatch):
    names = (profile.POINT, profile.FUNCTION)
    log = []
    monkeypatch.setattr(profile, "_observed", lambda *_: log)
    def check():
        return profile._phase_rows(None, 7, (90, 123), dict.fromkeys(names, 10), 20, dict.fromkeys(names, "c"))

    with pytest.raises(profile.utils.PhaseNotReady):
        check()
    log.append({"collector": names[1], "kind": "summary", "observed_begin_ns": 12,
                "observed_end_ns": 21, "capture_id": "c"})
    with pytest.raises(AssertionError, match="gap/overlap"):
        check()
    log[0]["observed_begin_ns"] = 10
    log.append(dict(log[0], collector=names[0]))
    assert check() == log


@pytest.mark.parametrize("socket_error,retry", [(ConnectionRefusedError(), True), (TimeoutError(), True),
                                                 (ConnectionResetError(), False)])
def test_restart_status_only_waits_for_connection_establishment(utils, monkeypatch, socket_error, retry):
    def connect(*args, **kwargs):
        raise socket_error

    monkeypatch.setattr(connection, "create_connection", connect)
    api = utils.JobLensAPI("http://worker.invalid")
    api._session.trust_env = False
    with pytest.raises(utils.PhaseNotReady if retry else requests.ConnectionError):
        utils.status_after_restart(api)


@pytest.mark.parametrize("preset", ["span-wall", "file-io"])
def test_both_windowed_slurm_jobs_request_shared_cpus(utils, monkeypatch, tmp_path, preset):
    integration = Path(__file__).resolve().parents[1]
    monkeypatch.syspath_prepend(str(integration / "test_cases"))
    with patch.dict(sys.modules, utils=utils):
        for name in ("profile_http_stream", "profile_lifecycle", "test_cases.test_job_flamegraph_flow",
                     "test_cases.test_point_capture_flow", "test_cases.test_point_capture_follow",
                     "test_cases.test_profile_collectors", "test_cases.test_agent_profiler_captures"):
            sys.modules.pop(name, None)
        agent = importlib.import_module("test_cases.test_agent_profiler_captures")
        point = importlib.import_module("test_cases.test_point_capture_flow")

    submits, scripts = [], []

    class Controller:
        def run(self, command, *, in_stream=None, **kwargs):
            args = shlex.split(command)
            if args[0] == "cat":
                scripts.append(in_stream.read())
            elif args[0] == "sbatch":
                submits.append(args)
                return SimpleNamespace(stdout=f"{len(submits)}\n")
            else:
                assert args[0] in {"scancel", "squeue"}, args
            return SimpleNamespace(stdout="")

        def sudo(self, *args, **kwargs):
            pass

    class BothSubmitted(Exception):
        pass

    def pair(controller, worker, scheduler, native, target):
        if len(submits) == 2:
            raise BothSubmitted
        target.ready = {"uid": 1000, "pid": 123}
        return SimpleNamespace(worker={"pid": 123, "start_ticks": 45})

    monkeypatch.setattr(point, "_build_fixture", lambda *_: None)
    monkeypatch.setattr(point, "_root", lambda *_: None)
    monkeypatch.setattr(point, "_pair", pair)
    monkeypatch.setattr(agent, "_root", lambda *_: None)
    monkeypatch.setattr(agent, "_pair", pair)
    monkeypatch.setattr(agent, "_start_neighbour", lambda *_: {"uid": 1000, "pid": 456})
    monkeypatch.setattr(agent, "assert_no_profile_readers", lambda *_: None)
    monkeypatch.setattr(agent, "_protected_scope", lambda *_: "/fixture")
    monkeypatch.setattr(utils, "wait_gate_job", lambda *_: {"JobID": "42"})
    worker = SimpleNamespace(put=lambda *_: None)
    api = SimpleNamespace(get=lambda *args, **kwargs: SimpleNamespace(
        status_code=200, json=lambda: {"execution_id": "a" * 64}))
    with pytest.raises(BothSubmitted):
        agent.test_agent_profiler_capture(SimpleNamespace(scheduler="slurm", preset=preset),
                                          Controller(), worker, api, integration, tmp_path, None)

    assert len(submits) == len(scripts) == 2
    assert all("--oversubscribe" in command for command in submits), submits
    for script in scripts:
        steps = [shlex.split(line) for line in script.splitlines() if "srun " in line]
        assert len(steps) == 2
        assert all("--oversubscribe" in step for step in steps), steps
