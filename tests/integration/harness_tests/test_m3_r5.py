"""R5: actual Fabric/Invoke with delayed SSH handshake and close."""

import json
import threading
import time

import pytest
from fabric import Connection
from invoke.exceptions import CommandTimedOut

from test_m3_collection_helpers import utils  # noqa: F401


class Channel:
    def __init__(self, handshake=0, close_delay=0, output=b"", exit_code=-1):
        self.handshake = handshake
        self.close_delay = close_delay
        self.output = output
        self.exit_code = exit_code
        self.local_closed = threading.Event()
        self.close_done = threading.Event()
        self.close_calls = 0

    def exec_command(self, command):
        time.sleep(self.handshake)

    def recv(self, count):
        if self.output:
            data, self.output = self.output, b""
            return data
        self.local_closed.wait(1.5)
        return b""

    def recv_stderr(self, count):
        self.local_closed.wait(1.5)
        return b""

    def exit_status_ready(self):
        return self.local_closed.is_set()

    def recv_exit_status(self):
        return self.exit_code

    def close(self):
        self.close_calls += 1
        if self.local_closed.is_set():
            return
        self.local_closed.set()
        time.sleep(self.close_delay)
        self.close_done.set()


def client_with_channel(utils, monkeypatch, channel):
    connection = Connection("worker.invalid")
    connection.config.runners.remote = utils._PhaseRemote
    monkeypatch.setattr(connection, "open", lambda: None)
    monkeypatch.setattr(connection, "create_session", lambda: channel)
    client = object.__new__(utils.RemoteClient)
    client._conn = connection
    return client


@pytest.mark.parametrize("method", ["run", "sudo"])
def test_invoke_timer_accounts_for_delayed_exec_handshake(utils, monkeypatch, method):
    channel = Channel(handshake=0.22)
    client = client_with_channel(utils, monkeypatch, channel)
    start = time.monotonic()
    with pytest.raises(utils.PhaseTimeout):
        with utils.phase_deadline("handshake+command", 0.3):
            getattr(client, method)("sleep 1", timeout=10, hide=True, in_stream=False)
    elapsed = time.monotonic() - start
    print(f"{method}: delayed handshake phase elapsed={elapsed:.3f}s")
    assert elapsed < 0.4
    assert channel.local_closed.is_set()


@pytest.mark.parametrize("method", ["run", "sudo"])
def test_delayed_channel_close_rejects_complete_looking_partial_json(utils, monkeypatch, method):
    payload = json.dumps({"size": 20, "data": ""}).encode()
    channel = Channel(close_delay=0.5, output=payload, exit_code=-1)
    client = client_with_channel(utils, monkeypatch, channel)
    start = time.monotonic()
    try:
        with pytest.raises(Exception):
            with utils.phase_deadline("partial evidence", 0.5):
                result = getattr(client, method)("read", timeout=10, hide=True, in_stream=False, warn=True)
                json.loads(result.stdout)
        assert time.monotonic() - start < 0.55
    finally:
        channel.close_done.wait(1)


def test_timeout_rejects_partial_result_even_with_valid_exit_status(utils, monkeypatch):
    channel = Channel(close_delay=0.4, exit_code=0)
    client = client_with_channel(utils, monkeypatch, channel)
    try:
        with utils.phase_deadline("cleanup query", 1.0):
            with pytest.raises(CommandTimedOut):
                client.run("condor_q 42 -autoformat ClusterId", timeout=0.05,
                           hide=True, in_stream=False, warn=True)
    finally:
        assert channel.close_done.wait(1)


@pytest.mark.parametrize("code", [0, 1, 255])
def test_warn_true_accepts_actual_remote_exit_codes(utils, monkeypatch, code):
    channel = Channel(output=b'{"size": 0, "data": ""}', exit_code=code)
    channel.local_closed.set()  # Genuine exit status, not a locally timed-out result.
    client = client_with_channel(utils, monkeypatch, channel)
    result = client.run("read", timeout=1, hide=True, in_stream=False, warn=True)
    assert result.exited == code


def test_incomplete_byte_count_cannot_satisfy_filewriter_read(utils):
    class Worker:
        def sudo(self, command, **kwargs):
            return type("Result", (), {"stdout": '{"size": 20, "data": ""}'})()
    with pytest.raises(AssertionError, match="incomplete"):
        utils.read_sample_increment(Worker(), 10)


def test_slow_handshake_does_not_turn_phase_timeout_into_short_caller_timeout(utils, monkeypatch):
    channel = Channel(handshake=0.22)
    client = client_with_channel(utils, monkeypatch, channel)
    start = time.monotonic()
    with pytest.raises(utils.PhaseTimeout):
        with utils.phase_deadline("late handshake", 0.3):
            client.run("read", timeout=0.15, hide=True, in_stream=False)
    assert time.monotonic() - start < 0.4


@pytest.mark.parametrize("exit_code", [-1, 256, None])
def test_incomplete_remote_exit_status_is_always_rejected(utils, monkeypatch, exit_code):
    channel = Channel(output=b'{"size": 0, "data": ""}', exit_code=exit_code)
    channel.local_closed.set()
    client = client_with_channel(utils, monkeypatch, channel)
    with pytest.raises(utils.IncompleteRemoteResult):
        client.sudo("read", timeout=1, hide=True, in_stream=False, warn=True)
