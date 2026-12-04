from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from flask import Flask

from trigger.api.routes import register_routes
from trigger.core import tools
from trigger.core.rpc_client import RPCClient, RPCError


class CollectorStatusRPCClient:
    def __init__(self, response: object | None = None, error: Exception | None = None) -> None:
        self.response = response
        self.error = error
        self.calls: list[tuple[str, object | None]] = []

    def call(self, method: str, params: object | None = None) -> object:
        self.calls.append((method, params))
        if self.error is not None:
            raise self.error
        return self.response


def _collector_status_app(rpc_client: CollectorStatusRPCClient) -> Flask:
    app = Flask(__name__)
    register_routes(app, rpc_client, None, None, None)
    return app


def test_collectors_status_forwards_core_status_payload_unchanged() -> None:
    core_status = {
        "status": "ok",
        "lifecycle": "running",
        "observed_at_unix_ms": 123456789,
        "collector_count": 1,
        "collectors_with_error": 0,
        "active_callback_count": 0,
        "collectors": [{"name": "proc", "operations": {"collect": {"success_count": 4}}}],
    }
    rpc_client = CollectorStatusRPCClient(response=core_status)

    response = _collector_status_app(rpc_client).test_client().get("/joblens/collectors/status")

    assert response.status_code == 200
    assert response.get_json() == core_status
    assert rpc_client.calls == [("CollectorScheduler/status", {})]


def test_collectors_status_returns_structured_unsupported_result_when_method_is_missing() -> None:
    rpc_client = CollectorStatusRPCClient(error=RPCError("method not found: CollectorScheduler/status"))

    response = _collector_status_app(rpc_client).test_client().get("/joblens/collectors/status")

    assert response.status_code == 501
    assert response.get_json() == {
        "status": "error",
        "code": "unsupported",
        "supported": False,
        "message": "CollectorScheduler/status is not supported by this JobLens core",
    }


def test_collectors_status_returns_503_when_rpc_is_unreachable() -> None:
    rpc_client = CollectorStatusRPCClient(error=RPCError("Socket file not found: /var/JobLens/rpc.sock"))

    response = _collector_status_app(rpc_client).test_client().get("/joblens/collectors/status")

    assert response.status_code == 503
    assert response.get_json()["status"] == "error"
    assert response.get_json()["code"] == "rpc_unavailable"


def test_collectors_status_returns_502_for_core_error_response() -> None:
    rpc_client = CollectorStatusRPCClient(response={"status": "error", "code": "scheduler_failed", "msg": "snapshot failed"})

    response = _collector_status_app(rpc_client).test_client().get("/joblens/collectors/status")

    assert response.status_code == 502
    assert response.get_json() == {
        "status": "error",
        "code": "core_error",
        "message": "snapshot failed",
    }


def _serve_once(socket_path: str, response: object) -> threading.Thread:
    def server() -> None:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(socket_path)
            listener.listen(1)
            connection, _ = listener.accept()
            with connection:
                while connection.recv(4096):
                    pass
                connection.sendall(json.dumps(response).encode("utf-8"))

    thread = threading.Thread(target=server, daemon=True)
    thread.start()
    deadline = time.monotonic() + 2
    while not Path(socket_path).exists():
        if time.monotonic() > deadline:
            raise RuntimeError(f"socket 未在超时时间内创建: {socket_path}")
        time.sleep(0.01)
    return thread


def _call_with_response(tmp_path: Path, response: object) -> object:
    socket_path = str(tmp_path / f"rpc-{time.monotonic_ns()}.sock")
    thread = _serve_once(socket_path, response)
    try:
        return RPCClient(socket_path, timeout=1).call("test/method")
    finally:
        thread.join(timeout=2)


def _completed_process(stdout: str, stderr: str = "", returncode: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(
        args=["/usr/bin/ps", "-ax", "-o", "pid=,comm=,args="],
        returncode=returncode,
        stdout=stdout,
        stderr=stderr,
    )


def test_rpc_client_raises_rpc_error_when_legacy_error_envelope(tmp_path: Path) -> None:
    with pytest.raises(RPCError, match="method not found: es_writer/info"):
        _call_with_response(tmp_path, ["error", "method not found: es_writer/info"])


def test_rpc_client_preserves_legitimate_list_results(tmp_path: Path) -> None:
    result = _call_with_response(tmp_path, [{"name": "collector-a"}, {"name": "collector-b"}])

    assert result == [{"name": "collector-a"}, {"name": "collector-b"}]


def test_rpc_client_keeps_overlapping_requests_and_replies_on_separate_connections(tmp_path: Path) -> None:
    socket_path = str(tmp_path / "overlap.sock")
    client = RPCClient(socket_path, timeout=3)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener, ThreadPoolExecutor(2) as pool:
        listener.bind(socket_path)
        listener.listen(2)
        listener.settimeout(2)
        first = pool.submit(client.call, "first/method", {"value": 1})
        first_connection, _ = listener.accept()
        with first_connection, first_connection.makefile("rb") as first_request:
            first_connection.settimeout(2)
            assert json.load(first_request) == {"method": "first/method", "params": {"value": 1}}

            # The second call must complete while the first is still waiting for its reply.
            second = pool.submit(client.call, "second/method", {"value": 2})
            second_connection, _ = listener.accept()
            with second_connection, second_connection.makefile("rb") as second_request:
                second_connection.settimeout(2)
                assert json.load(second_request) == {"method": "second/method", "params": {"value": 2}}
                second_connection.sendall(b'{"value":20}')
                second_connection.shutdown(socket.SHUT_WR)
                assert second.result(timeout=2) == {"value": 20}

            assert not first.done()
            first_connection.sendall(b'{"value":10}')
            first_connection.shutdown(socket.SHUT_WR)
            assert first.result(timeout=2) == {"value": 10}


def test_rpc_client_does_not_treat_timeout_as_end_of_reply(tmp_path: Path) -> None:
    socket_path = str(tmp_path / "without-eof.sock")
    client = RPCClient(socket_path, timeout=0.5)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener, ThreadPoolExecutor(1) as pool:
        listener.bind(socket_path)
        listener.listen(1)
        listener.settimeout(2)
        reply = pool.submit(client.call, "test/method")
        connection, _ = listener.accept()
        with connection, connection.makefile("rb") as request:
            connection.settimeout(2)
            assert json.load(request) == {"method": "test/method", "params": {}}
            # A valid JSON prefix is not a complete EOF-delimited RPC reply.
            connection.sendall(b'{"status":"ok"}')
            with pytest.raises(RPCError, match="deadline"):
                reply.result(timeout=2)


def test_rpc_client_expired_caller_deadline_does_not_send_request(tmp_path: Path) -> None:
    socket_path = str(tmp_path / "expired.sock")
    client = RPCClient(socket_path, timeout=3)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(socket_path)
        listener.listen(1)
        listener.setblocking(False)
        with pytest.raises(RPCError, match="deadline"):
            client.call("test/method", deadline=time.monotonic() - 1)
        with pytest.raises(BlockingIOError):
            listener.accept()


def test_unknown_writer_info_returns_404_when_rpc_method_is_missing() -> None:
    class MissingMethodRPCClient:
        def call(self, method: str, params: object | None = None) -> None:
            raise RPCError("method not found: es_writer/info")

    app = Flask(__name__)
    register_routes(app, MissingMethodRPCClient(), None, None, None)

    response = app.test_client().get("/joblens/writers/es_writer/info")

    assert response.status_code == 404


def test_collectors_perf_returns_503_when_rpc_raises_legacy_error() -> None:
    class FailingRPCClient:
        def call(self, method: str, params: object | None = None) -> None:
            raise RPCError("collector perf failed")

    app = Flask(__name__)
    register_routes(app, FailingRPCClient(), None, None, None)

    response = app.test_client().get("/joblens/collectors/perf")

    assert response.status_code == 503


@pytest.mark.parametrize("path", ["/joblens/collectors/perf", "/joblens/writers/perf"])
def test_perf_routes_preserve_abort_status_for_rpc_error_dict(path: str) -> None:
    class ErrorStatusRPCClient:
        def call(self, method: str, params: object | None = None) -> dict[str, str]:
            return {"status": "error", "msg": "perf failed"}

    app = Flask(__name__)
    register_routes(app, ErrorStatusRPCClient(), None, None, None)

    response = app.test_client().get(path)

    assert response.status_code == 500
    body = response.get_json()
    assert body["error"] == "internal error"
    assert body["request_id"]
    assert response.headers["X-Request-Id"] == body["request_id"]
    # 内部错误细节只进日志，不回显给调用方
    assert "perf failed" not in response.get_data(as_text=True)


def test_use_rpc_opt_falls_back_when_function_list_uses_legacy_error(monkeypatch: pytest.MonkeyPatch) -> None:
    class LegacyFuncListRPCClient:
        def __init__(self, socket_path: str, timeout: float) -> None:
            self.socket_path = socket_path
            self.timeout = timeout

        def get_function_list(self) -> list[str]:
            raise RPCError("method not found: func_list")

    monkeypatch.setattr(tools, "config", {"lens_config": {"rpc_socket_path": "/tmp/rpc.sock", "rpc_timeout": 1}})
    monkeypatch.setattr(tools, "RPCClient", LegacyFuncListRPCClient)

    assert tools.use_rpc_opt() is False


def test_find_pids_by_slot_uses_exact_slot_not_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    ps_output = "\n".join(
        [
            "1170 condor_starter /usr/sbin/condor_starter -f slot1170@worker",
            "117 condor_starter /usr/sbin/condor_starter -f slot117@worker",
        ]
    )

    def fake_subprocess_run(
        args: list[str],
        text: bool,
        stdout: int,
        stderr: int,
    ) -> subprocess.CompletedProcess[str]:
        return _completed_process(ps_output)

    def fake_run(command: str, check: bool = True) -> str:
        if "pstree" in command and "1170" in command:
            return "condor_starter(1170)---wrong(9000)"
        if "pstree" in command and "117" in command:
            return "condor_starter(117)---python(3000)"
        return ps_output

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(tools, "run", fake_run)
    monkeypatch.setattr(tools, "_find_docker_container_by_slot", lambda slot, starter_pid: None)

    assert tools.find_pids_by_slot("slot117") == [3000]


def test_find_pids_by_slot_matches_dynamic_slot_exactly(monkeypatch: pytest.MonkeyPatch) -> None:
    ps_output = "\n".join(
        [
            "111 condor_starter /usr/sbin/condor_starter -f slot1@worker",
            "112 condor_starter /usr/sbin/condor_starter -f slot1_1@worker",
        ]
    )

    def fake_subprocess_run(
        args: list[str],
        text: bool,
        stdout: int,
        stderr: int,
    ) -> subprocess.CompletedProcess[str]:
        return _completed_process(ps_output)

    def fake_run(command: str, check: bool = True) -> str:
        return "condor_starter(112)---python(3001)"

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(tools, "run", fake_run)
    monkeypatch.setattr(tools, "_find_docker_container_by_slot", lambda slot, starter_pid: None)

    assert tools.find_pids_by_slot("slot1_1") == [3001]


def test_find_pids_by_slot_rejects_unrelated_command_argument(monkeypatch: pytest.MonkeyPatch) -> None:
    ps_output = "999 bash /bin/bash -lc echo condor_starter slot117"

    def fake_subprocess_run(
        args: list[str],
        text: bool,
        stdout: int,
        stderr: int,
    ) -> subprocess.CompletedProcess[str]:
        return _completed_process(ps_output)

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)

    with pytest.raises(RuntimeError, match="未找到 slot117"):
        tools.find_pids_by_slot("slot117")


def test_find_pids_by_slot_rejects_ambiguous_starters(monkeypatch: pytest.MonkeyPatch) -> None:
    ps_output = "\n".join(
        [
            "117 condor_starter /usr/sbin/condor_starter -f slot117@worker",
            "118 condor_starter /usr/sbin/condor_starter -f slot117@worker",
        ]
    )

    def fake_subprocess_run(
        args: list[str],
        text: bool,
        stdout: int,
        stderr: int,
    ) -> subprocess.CompletedProcess[str]:
        return _completed_process(ps_output)

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)

    with pytest.raises(RuntimeError, match="对应多个 condor_starter"):
        tools.find_pids_by_slot("slot117")


def test_find_pids_by_slot_ignores_ps_stderr_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    ps_output = "117 condor_starter /usr/sbin/condor_starter -f slot117@worker"

    def fake_subprocess_run(
        args: list[str],
        text: bool,
        stdout: int,
        stderr: int,
    ) -> subprocess.CompletedProcess[str]:
        return _completed_process(ps_output, stderr="warning: ignored namespace")

    def fake_run(command: str, check: bool = True) -> str:
        return "condor_starter(117)---python(3000)"

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(tools, "run", fake_run)
    monkeypatch.setattr(tools, "_find_docker_container_by_slot", lambda slot, starter_pid: None)

    assert tools.find_pids_by_slot("slot117") == [3000]


def test_find_pids_by_slot_reports_ps_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_subprocess_run(
        args: list[str],
        text: bool,
        stdout: int,
        stderr: int,
    ) -> subprocess.CompletedProcess[str]:
        return _completed_process("", stderr="ps failed", returncode=1)

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)

    with pytest.raises(RuntimeError, match="ps 查询 condor_starter 失败: ps failed"):
        tools.find_pids_by_slot("slot117")


def test_find_pids_by_slot_reports_empty_ps_output(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tools.subprocess, "run", lambda *args, **kwargs: _completed_process(""))

    with pytest.raises(RuntimeError, match="未找到 slot117"):
        tools.find_pids_by_slot("slot117")


def test_find_pids_by_slot_preserves_docker_container_discovery(monkeypatch: pytest.MonkeyPatch) -> None:
    ps_output = "117 condor_starter /usr/sbin/condor_starter -f slot117@worker"
    docker_top = "PID COMMAND\n5001 python\n5002 bash"

    def fake_subprocess_run(
        args: list[str],
        text: bool,
        stdout: int,
        stderr: int,
    ) -> subprocess.CompletedProcess[str]:
        return _completed_process(ps_output)

    def fake_run(command: str, check: bool = True) -> str:
        if "pstree" in command:
            return "condor_starter(117)---docker(222)"
        if "docker top" in command:
            return docker_top
        return ps_output

    def fake_cmdline(pid: int) -> str:
        if pid == 222:
            return "/usr/bin/docker start -a I0911"
        return "condor_starter -f slot117@worker"

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(tools, "run", fake_run)
    monkeypatch.setattr(tools, "_read_proc_cmdline", fake_cmdline)

    assert tools.find_pids_by_slot("slot117") == [5001, 5002]


def test_find_pids_by_slot_rejects_malformed_starter_pid(monkeypatch: pytest.MonkeyPatch) -> None:
    ps_output = "I0911 condor_starter /usr/sbin/condor_starter -f slot117@worker"

    def fake_subprocess_run(
        args: list[str],
        text: bool,
        stdout: int,
        stderr: int,
    ) -> subprocess.CompletedProcess[str]:
        return _completed_process(ps_output)

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)

    with pytest.raises(RuntimeError, match="condor_starter"):
        tools.find_pids_by_slot("slot117")


def test_find_slot_processes_returns_starter_and_member_cgroup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ps_output = "117 condor_starter /usr/sbin/condor_starter -f slot117@worker"

    def fake_subprocess_run(args, text, stdout, stderr):
        return _completed_process(ps_output)

    monkeypatch.setattr(tools.subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(tools, "run", lambda command, check=True: "condor_starter(117)---python(3000)")
    monkeypatch.setattr(tools, "_find_docker_container_by_slot", lambda slot, starter_pid: None)
    monkeypatch.setattr(
        tools, "_read_cgroup_path", lambda pid: f"/sys/fs/cgroup/htcondor/slot{pid}"
    )

    starter_pid, pids, cgroup_path = tools.find_slot_processes("slot117")

    assert starter_pid == 117
    assert pids == [3000]
    # The cgroup comes from the first member, never from the starter (which on
    # this layout sits in the daemon cgroup).
    assert cgroup_path == "/sys/fs/cgroup/htcondor/slot3000"


def test_add_condorjob_forwards_starter_and_cgroup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        tools,
        "find_slot_processes",
        lambda slot: (5001, [5002, 5003], "/sys/fs/cgroup/htcondor/slot1"),
    )
    captured: dict = {}

    def fake_job_opt(data):
        captured["data"] = data
        return {"status": "ok"}

    monkeypatch.setattr(tools, "job_opt", fake_job_opt)

    tools.add_condorjob(
        {
            "slot": "slot1",
            "JobID": 105712203,
            "sub_attr": {"cluster_id": 105712203, "proc_id": 0},
        }
    )

    data = captured["data"]
    assert data["JobPIDs"] == [5002, 5003]
    assert data["sub_attr"]["starter_pid"] == 5001
    assert data["sub_attr"]["slots_cgroup_path"] == "/sys/fs/cgroup/htcondor/slot1"


def test_add_condorjob_keeps_explicit_scope_evidence(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        tools,
        "find_slot_processes",
        lambda slot: (5001, [5002], "/sys/fs/cgroup/htcondor/slot1"),
    )
    captured: dict = {}
    monkeypatch.setattr(tools, "job_opt", lambda data: captured.setdefault("data", data))

    tools.add_condorjob(
        {
            "slot": "slot1",
            "JobID": 105712204,
            "sub_attr": {
                "cluster_id": 105712204,
                "proc_id": 0,
                "starter_pid": 9001,
                "slots_cgroup_path": "/sys/fs/cgroup/htcondor/explicit",
            },
        }
    )

    sub_attr = captured["data"]["sub_attr"]
    assert sub_attr["starter_pid"] == 9001
    assert sub_attr["slots_cgroup_path"] == "/sys/fs/cgroup/htcondor/explicit"


def test_slurm_ps_fallback_does_not_match_another_job_id(monkeypatch: pytest.MonkeyPatch) -> None:
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "12"): None,
        ("squeue", "-j", "12", "-h", "-o", "%N"): "worker",
        ("ps", "-eo", "pid,ppid,comm,args"):
            "501 1 slurmstepd slurmstepd: [123.batch]\n"
            "601 1 slurmstepd slurmstepd: [12.batch]",
        ("ps", "--ppid", "501", "-o", "pid,comm"): "PID COMMAND\n502 worker",
        ("ps", "--ppid", "601", "-o", "pid,comm"): "PID COMMAND\n602 worker",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert {pid for _, pid, _ in tools.get_job_processes("12")} == {"601", "602"}


def test_slurm_ps_fallback_with_only_a_neighbor_returns_no_pids(monkeypatch: pytest.MonkeyPatch) -> None:
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "12"): "",
        ("squeue", "-j", "12", "-h", "-o", "%N"): "worker",
        ("ps", "-eo", "pid,ppid,comm,args"): "501 1 slurmstepd slurmstepd: [123.batch]",
        ("ps", "--ppid", "501", "-o", "pid,comm"): "PID COMMAND\n502 worker",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("12") == []


def test_slurm_sstat_valid_pids_take_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): "101\ninvalid\n102",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("12") == [
        ("sstat-query", "101", "unknown"),
        ("sstat-query", "102", "unknown"),
    ]


@pytest.mark.parametrize("sstat_output", [None, "", "invalid"])
def test_slurm_sstat_without_valid_pids_uses_listpids(
    monkeypatch: pytest.MonkeyPatch, sstat_output: str | None
) -> None:
    # Synthetic PIDs using the header observed on the EL9 Slurm 22.05.11 worker.
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): sstat_output,
        ("scontrol", "listpids", "12"): "PID JOBID STEPID LOCALID GLOBALID\n201 12 0 0 0\n202 12 0 1 1",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    processes = tools.get_job_processes("12")

    assert [(node, pid) for node, pid, _ in processes] == [
        ("scontrol-query", "201"), ("scontrol-query", "202")
    ]


def test_slurm_listpids_preserves_step_id_in_process_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "12"): "PID JOBID STEPID LOCALID GLOBALID\n201 12 0 0 0",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("12") == [("scontrol-query", "201", "step:0")]


def test_slurm_el9_live_sstat_usage_then_listpids_batch_step(monkeypatch: pytest.MonkeyPatch) -> None:
    # AlmaLinux 9 / Slurm 22.05.11: excerpt from live-slurm-cli.retry.log.
    # Both commands exited 0; the sstat text is usage, not PID output.
    outputs = {
        ("sstat", "-j", "1.0", "--format=PID", "-h", "-n"):
            "sstat [<OPTION>] -j <job(.stepid)>\n"
            "    Valid <OPTION> values are:\n"
            "     -h, --help:   Print this description of use.",
        ("scontrol", "listpids", "1"):
            "PID      JOBID    STEPID   LOCALID GLOBALID\n"
            "3524     1        batch    0       0",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("1") == [("scontrol-query", "3524", "step:batch")]


def test_slurm_listpids_without_stepid_preserves_existing_second_column_behavior(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Characterizes existing behavior; this is not a claimed Slurm version format.
    outputs = {
        ("sstat", "-j", "1.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "1"): "PID OTHER\n3524 legacy",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("1") == [("scontrol-query", "3524", "step:legacy")]


def test_slurm_unrecognized_listpids_without_stepid_keeps_ps_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    outputs = {
        ("sstat", "-j", "1.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "1"): "3524 1 batch 0 0",
        ("squeue", "-j", "1", "-h", "-o", "%N"): "worker",
        ("ps", "-eo", "pid,ppid,comm,args"): "3511 1 slurmstepd slurmstepd: [1.batch]",
        ("ps", "--ppid", "3511", "-o", "pid,comm"): "PID COMMAND\n3524 slurm_script",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("1") == [
        ("worker", "3511", "slurmstepd"), ("worker", "3524", "slurm_script")
    ]


@pytest.mark.parametrize("listpids_output", [None, "", "PID JOBID STEPID LOCALID GLOBALID"])
def test_slurm_no_local_pids_and_no_nodes_returns_empty(
    monkeypatch: pytest.MonkeyPatch, listpids_output: str | None
) -> None:
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "12"): listpids_output,
        ("squeue", "-j", "12", "-h", "-o", "%N"): "",
        ("scontrol", "show", "job", "12"): None,
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("12") == []


def test_slurm_ps_fallback_ignores_id_in_other_steps_and_process_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): "",
        ("scontrol", "listpids", "12"): "PID JOBID STEPID LOCALID GLOBALID",
        ("squeue", "-j", "12", "-h", "-o", "%N"): "worker",
        ("ps", "-eo", "pid,ppid,comm,args"):
            "512 1 slurmstepd slurmstepd: [123.12]\n"
            "712 1 slurmstepd slurmstepd: [112.batch]\n"
            "800 1 slurmstepd slurmstepd: [12.0]",
        ("ps", "--ppid", "512", "-o", "pid,comm"): "PID COMMAND\n513 worker",
        ("ps", "--ppid", "712", "-o", "pid,comm"): "PID COMMAND\n713 worker",
        ("ps", "--ppid", "800", "-o", "pid,comm"): "PID COMMAND\n801 worker",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert {pid for _, pid, _ in tools.get_job_processes("12")} == {"800", "801"}


def test_slurm_ps_fallback_ignores_other_process_with_stepd_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "12"): None,
        ("squeue", "-j", "12", "-h", "-o", "%N"): "worker",
        ("ps", "-eo", "pid,ppid,comm,args"):
            "701 1 python python /tmp/monitor.py 'slurmstepd: [12.batch]'\n"
            "801 1 slurmstepd slurmstepd: [12.batch]",
        ("ps", "--ppid", "701", "-o", "pid,comm"): "PID COMMAND\n702 unrelated",
        ("ps", "--ppid", "801", "-o", "pid,comm"): "PID COMMAND\n802 worker",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert {pid for _, pid, _ in tools.get_job_processes("12")} == {"801", "802"}


def test_slurm_ps_fallback_uses_stepd_title_not_later_arguments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    outputs = {
        ("sstat", "-j", "1.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "1"): None,
        ("squeue", "-j", "1", "-h", "-o", "%N"): "worker",
        ("ps", "-eo", "pid,ppid,comm,args"):
            "501 1 slurmstepd slurmstepd: [123.batch] unrelated [1.batch]\n"
            "3511 1 slurmstepd slurmstepd: [1.batch]",
        ("ps", "--ppid", "501", "-o", "pid,comm"): "PID COMMAND\n502 unrelated",
        ("ps", "--ppid", "3511", "-o", "pid,comm"): "PID COMMAND\n3524 slurm_script",
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("1") == [
        ("worker", "3511", "slurmstepd"), ("worker", "3524", "slurm_script")
    ]


@pytest.mark.parametrize("ps_output", [None, ""])
def test_slurm_ps_failure_or_empty_returns_no_pids(
    monkeypatch: pytest.MonkeyPatch, ps_output: str | None
) -> None:
    outputs = {
        ("sstat", "-j", "12.0", "--format=PID", "-h", "-n"): None,
        ("scontrol", "listpids", "12"): None,
        ("squeue", "-j", "12", "-h", "-o", "%N"): "worker",
        ("ps", "-eo", "pid,ppid,comm,args"): ps_output,
    }
    monkeypatch.setattr(tools, "run_command", lambda cmd: outputs[tuple(cmd)])

    assert tools.get_job_processes("12") == []


@pytest.fixture
def collector_runner_fixture(tmp_path: Path) -> tuple[Path, dict[str, str], Path]:
    """Exercise the real shell runners with controlled compiler/OS boundaries."""
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    for name in ("bash", "cp", "chmod", "timeout", "python3", "dirname", "grep", "sed", "tr", "mktemp", "rm"):
        executable = shutil.which(name)
        assert executable is not None
        (fake_bin / name).symlink_to(executable)
    build = tmp_path / "build"
    build.mkdir()
    log = tmp_path / "calls"
    binary = tmp_path / "collector-test"
    binary.write_text(
        '#!/usr/bin/env bash\nprintf "test %s\\n" "$*" >> "$M1_CALLS"\n'
        '[[ "$*" != "--namespace-race" ]] || exit "${M1_RACE_EXIT:-0}"\n'
        'exit "${M1_TEST_EXIT:-0}"\n'
    )
    binary.chmod(0o755)

    programs = {
        "ninja": '#!/usr/bin/env bash\n'
        'printf "%s\\n" "c++ -DM1_TEST -o CMakeFiles/JobLens.dir/src/main.cpp.o" '
        '"m1-link CMakeFiles/JobLens.dir/src/main.cpp.o -o JobLens -Wl,--as-needed"\n',
        "cmake": '#!/usr/bin/env bash\nprintf "build %s\\n" "$*" >> "$M1_CALLS"\n'
        'exit "${M1_BUILD_EXIT:-0}"\n',
        "c++": '#!/usr/bin/env bash\nprintf "compile\\n" >> "$M1_CALLS"\n',
        "m1-link": '#!/usr/bin/env bash\n'
        'while [[ $# -gt 0 ]]; do\n'
        '  if [[ "$1" == "-o" ]]; then cp "$M1_BINARY" "$2"; chmod +x "$2"; exit; fi\n'
        '  shift\ndone\nexit 1\n',
        "strace": '#!/usr/bin/env bash\nprintf "trace\\n" >> "$M1_CALLS"\n'
        '[[ ${M1_TRACE_FORBIDDEN:-0} != 1 ]] || exit 93\n'
        'while [[ $# -gt 0 ]]; do\n'
        '  case "$1" in -f) shift;; -s|-e) shift 2;; '
        '-o) cp "$M1_TRACE" "$2"; shift 2; break;; *) exit 94;; esac\n'
        'done\nexec "$@"\n',
        "unshare": '#!/usr/bin/env bash\nprintf "unshare %s\\n" "$*" >> "$M1_CALLS"\n'
        '[[ ${M1_NETNS_AVAILABLE:-0} == 1 ]] || exit 96\n'
        '[[ "$*" == *"--net true" ]] && exit 0\nshift 2\nexec "$@"\n',
    }
    for name, script in programs.items():
        path = fake_bin / name
        path.write_text(script)
        path.chmod(0o755)

    env = {key: value for key, value in os.environ.items()
           if key not in {"SKIP_BUILD", "JOBLENS_SYSCALL_TRACE", "JOBLENS_REQUIRE_NETNS"}
           and not key.startswith("M1_")}
    env.update(PATH=str(fake_bin), CXX="c++",
               M1_CALLS=str(log), M1_BINARY=str(binary))
    return build, env, log


@pytest.mark.parametrize("runner", ["cpumem", "net_usage"])
@pytest.mark.parametrize("test_exit", [0, 37])
def test_collector_runner_untraced_executes_and_propagates_test(
    collector_runner_fixture: tuple[Path, dict[str, str], Path], runner: str, test_exit: int
) -> None:
    build, env, log = collector_runner_fixture
    env.update(JOBLENS_SYSCALL_TRACE="0", M1_TRACE_FORBIDDEN="1", M1_TEST_EXIT=str(test_exit))
    script = Path(__file__).resolve().parents[2] / "tests/integration" / f"run_{runner}_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode == test_exit, result.stdout + result.stderr
    calls = log.read_text().splitlines()
    assert any(call.startswith("build ") for call in calls)
    assert "test " in calls
    assert "trace" not in calls


@pytest.mark.parametrize("runner", ["cpumem", "net_usage"])
@pytest.mark.parametrize("test_exit", [0, 37])
def test_collector_runner_untraced_skip_build_executes_and_propagates_test(
    collector_runner_fixture: tuple[Path, dict[str, str], Path], runner: str, test_exit: int
) -> None:
    build, env, log = collector_runner_fixture
    env.update(SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0", M1_TRACE_FORBIDDEN="1",
               M1_BUILD_EXIT="87", M1_TEST_EXIT=str(test_exit))
    script = Path(__file__).resolve().parents[2] / "tests/integration" / f"run_{runner}_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode == test_exit, result.stdout + result.stderr
    calls = log.read_text().splitlines()
    assert "compile" in calls
    assert "test " in calls
    assert not any(call.startswith("build ") for call in calls)
    assert "trace" not in calls


def test_net_runner_required_netns_fails_if_unavailable(
    collector_runner_fixture: tuple[Path, dict[str, str], Path],
) -> None:
    build, env, log = collector_runner_fixture
    env.update(SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0", JOBLENS_REQUIRE_NETNS="1")
    script = Path(__file__).resolve().parents[2] / "tests/integration/run_net_usage_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode != 0
    assert "test " in log.read_text().splitlines()
    assert "namespace" in (result.stdout + result.stderr).lower()


def test_net_runner_required_netns_does_not_silently_skip(collector_runner_fixture, tmp_path: Path) -> None:
    build, env, log = collector_runner_fixture
    trace = tmp_path / "trace"
    trace.write_text(
        'write(2, "NET_BEGIN shared\\n", 17) = 17\n'
        'openat(AT_FDCWD, "/proc/101/fd", 0) = 3\n'
        'openat(AT_FDCWD, "/proc/102/fd", 0) = 3\n'
        + ''.join(f'openat(AT_FDCWD, "/proc/101/net/{name}", 0) = 3\n'
                  for name in ("tcp", "tcp6", "udp", "udp6"))
        + 'sendto(3, "", 0, 0, NULL, 0) = 0\n' * 2
        + 'write(2, "NET_END shared\\n", 15) = 15\n'
        + 'write(2, "NET_BEGIN updated\\n", 18) = 18\n'
        + 'openat(AT_FDCWD, "/proc/101/fd", 0) = 3\n'
        + 'openat(AT_FDCWD, "/proc/102/fd", 0) = 3\n'
        + ''.join(f'openat(AT_FDCWD, "/proc/101/net/{name}", 0) = 3\n'
                  for name in ("tcp", "tcp6", "udp", "udp6"))
        + 'sendto(3, "", 0, 0, NULL, 0) = 0\n' * 2
        + 'write(2, "NET_END updated\\n", 16) = 16\n'
        + 'write(2, "NET_BEGIN empty\\n", 16) = 16\n'
        + 'openat(AT_FDCWD, "/proc/101/fd", 0) = 3\n'
        + 'write(2, "NET_END empty\\n", 14) = 14\n'
        + 'write(2, "NET_BEGIN unknown_namespace\\n", 28) = 28\n'
        + 'openat(AT_FDCWD, "/proc/101/fd", 0) = 3\n'
        + 'openat(AT_FDCWD, "/proc/102/fd", 0) = 3\n'
        + ''.join(f'openat(AT_FDCWD, "/proc/{pid}/net/{name}", 0) = 3\n'
                  for pid in (101, 102) for name in ("tcp", "tcp6", "udp", "udp6"))
        + 'sendto(3, "", 0, 0, NULL, 0) = 0\n' * 4
        + 'write(2, "NET_END unknown_namespace\\n", 26) = 26\n'
        + 'write(2, "NET_BEGIN without_netlink\\n", 26) = 26\n'
        + 'openat(AT_FDCWD, "/proc/101/fd", 0) = 3\n'
        + ''.join(f'openat(AT_FDCWD, "/proc/101/net/{name}", 0) = 3\n'
                  for name in ("tcp", "tcp6", "udp", "udp6"))
        + 'write(2, "NET_END without_netlink\\n", 24) = 24\n'
    )
    env.update(JOBLENS_REQUIRE_NETNS="1", M1_TRACE=str(trace))
    script = Path(__file__).resolve().parents[2] / "tests/integration/run_net_usage_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert "trace" in log.read_text().splitlines()
    assert "test " in log.read_text().splitlines()
    assert result.returncode != 0, result.stdout + result.stderr
    assert "namespace" in (result.stdout + result.stderr).lower()


def test_net_runner_executes_namespace_race_separately_when_required(
    collector_runner_fixture: tuple[Path, dict[str, str], Path],
) -> None:
    build, env, log = collector_runner_fixture
    env.update(SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0", JOBLENS_REQUIRE_NETNS="1",
               M1_NETNS_AVAILABLE="1")
    script = Path(__file__).resolve().parents[2] / "tests/integration/run_net_usage_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode == 0, result.stdout + result.stderr
    calls = log.read_text().splitlines()
    assert "test " in calls
    assert "test --namespace-race" in calls
    assert calls.index("test ") < calls.index("test --namespace-race")


@pytest.mark.parametrize("runner", ["cpumem", "net_usage"])
def test_collector_runner_skip_build_keeps_default_syscall_verification(
    collector_runner_fixture: tuple[Path, dict[str, str], Path], runner: str
) -> None:
    build, env, log = collector_runner_fixture
    env.update(SKIP_BUILD="1", M1_BUILD_EXIT="87", M1_TRACE_FORBIDDEN="1")
    script = Path(__file__).resolve().parents[2] / "tests/integration" / f"run_{runner}_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode == 93
    calls = log.read_text().splitlines()
    assert "trace" in calls
    assert not any(call.startswith("build ") for call in calls)


@pytest.mark.parametrize("runner", ["cpumem", "net_usage"])
def test_collector_runner_builds_by_default_when_trace_disabled(
    collector_runner_fixture: tuple[Path, dict[str, str], Path], runner: str
) -> None:
    build, env, log = collector_runner_fixture
    env.update(JOBLENS_SYSCALL_TRACE="0", M1_BUILD_EXIT="87")
    script = Path(__file__).resolve().parents[2] / "tests/integration" / f"run_{runner}_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode == 87
    calls = log.read_text().splitlines()
    assert f"build --build {build} -j 2" in calls
    assert "test " not in calls


def test_net_runner_propagates_namespace_race_failure(
    collector_runner_fixture: tuple[Path, dict[str, str], Path]
) -> None:
    build, env, log = collector_runner_fixture
    env.update(SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0", JOBLENS_REQUIRE_NETNS="1",
               M1_NETNS_AVAILABLE="1", M1_RACE_EXIT="38")
    script = Path(__file__).resolve().parents[2] / "tests/integration/run_net_usage_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode == 38
    assert "test --namespace-race" in log.read_text().splitlines()


@pytest.mark.parametrize("runner", ["cpumem", "net_usage"])
def test_collector_runner_default_trace_rejects_missing_syscalls(
    collector_runner_fixture: tuple[Path, dict[str, str], Path], tmp_path: Path, runner: str
) -> None:
    build, env, log = collector_runner_fixture
    trace = tmp_path / "empty-trace"
    trace.write_text("")
    env.update(SKIP_BUILD="1", M1_TRACE=str(trace))
    script = Path(__file__).resolve().parents[2] / "tests/integration" / f"run_{runner}_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode != 0
    assert "AssertionError" in result.stderr
    assert "trace" in log.read_text().splitlines()
    assert "test " in log.read_text().splitlines()


def test_net_runner_optionally_skips_unavailable_namespace(
    collector_runner_fixture: tuple[Path, dict[str, str], Path]
) -> None:
    build, env, log = collector_runner_fixture
    env.update(SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0")
    script = Path(__file__).resolve().parents[2] / "tests/integration/run_net_usage_test.sh"

    result = subprocess.run(["bash", str(script), str(build)], env=env, text=True, capture_output=True)

    assert result.returncode == 0, result.stdout + result.stderr
    assert "SKIP namespace" in result.stdout
    assert "test " in log.read_text().splitlines()
    assert "test --namespace-race" not in log.read_text().splitlines()
