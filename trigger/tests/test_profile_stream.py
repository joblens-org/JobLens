import json
import os
import socket
import struct
from contextlib import contextmanager

import pytest
from flask import Flask

from trigger.api.routes import register_routes
from trigger.core.rpc_client import RPCError


AUTH = {"X-JobLens-Token": "node-token"}
TARGET = {"JobID": "42", "execution_id": "exec-A", "collector_name": "profile", "format": "ndjson"}
PATH = "/joblens/v2/jobs/42/profile/stream?execution_id=exec-A&collector_name=profile&format=ndjson"


def frame(meta, body=b""):
    encoded = json.dumps(meta, separators=(",", ":")).encode()
    return struct.pack("!II", len(encoded), len(body)) + encoded + body


class Core:
    """Protocol fixture: a new real FIFO for each successful reservation."""

    def __init__(self, tmp_path):
        self.directory = tmp_path / "profile"
        self.directory.mkdir(mode=0o700)
        self.streams = {}
        self.calls = []
        self.meta = {}
        self.finish = True
        self.wire = None
        self.open_error = None
        self.bad_inode = False
        self.version = 1
        self.extra_frames = None
        self.routes = {"status": "ok", "routes": []}
        self.routes_error = None

    def call(self, method, params, *, deadline=None):
        self.calls.append((method, params, deadline))
        if method == "joblens/capabilities":
            result = {"status": "ok", "api_version": 2}
            if params.get("include_profile_stream") and self.version is not None:
                result["profile_stream_version"] = self.version
            return result
        if method == "jobs/get":
            result = {"JobID": params["JobID"]}
            if params.get("include_stream_identity") and self.version is not None:
                result["execution_id"] = "exec-A"
            return result
        if method == "streams/routes":
            if isinstance(self.routes_error, Exception):
                raise self.routes_error
            return self.routes
        if method == "streams/open":
            if isinstance(self.open_error, Exception):
                raise self.open_error
            if self.open_error is not None:
                return {"status": "error", "code": self.open_error}
            stream_id = f"run-{len(self.streams) + 1}"
            fifo = self.directory / (stream_id + ".fifo")
            os.mkfifo(fifo, 0o600)
            st = fifo.stat()
            self.streams[stream_id] = (fifo, params, None)
            return {"status": "ok", "stream_id": stream_id, "basename": fifo.name,
                    "device": str(st.st_dev), "inode": str(st.st_ino + self.bad_inode)}
        stream_id = params["stream_id"]
        fifo, target, writer = self.streams[stream_id]
        if method == "streams/activate":
            writer = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
            fifo.unlink()
            self.streams[stream_id] = (fifo, target, writer)
            wire = self.wire
            if wire is None:
                wire = frame({"type": "meta", "stream_id": stream_id, "version": 1, **target, **self.meta})
                if self.extra_frames is not None:
                    wire += self.extra_frames(stream_id)
                if self.finish:
                    wire += frame({"type": "end", "stream_id": stream_id, "reason": "retired", "ok": True})
            os.write(writer, wire)
            if self.finish:
                os.close(writer)
                self.streams[stream_id] = (fifo, target, None)
            return {"status": "ok"}
        if method == "streams/close":
            if writer is not None:
                os.close(writer)
            fifo.unlink(missing_ok=True)
            self.streams[stream_id] = (fifo, target, None)
            return {"status": "ok"}
        raise AssertionError(method)

    @property
    def methods(self):
        return [entry[0] for entry in self.calls]


@pytest.fixture
def app_and_core(tmp_path, monkeypatch):
    monkeypatch.setenv("JOBLENS_TRIGGER_AUTH", "on")
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", AUTH["X-JobLens-Token"])
    core = Core(tmp_path)
    app = Flask(__name__)
    app.config.update(
        TESTING=True,
        JOBLENS_PROFILE_STREAM_ENABLED=True,
        JOBLENS_PROFILE_STREAM_WORKER=True,
        JOBLENS_PROFILE_STREAM_DIR=str(core.directory),
    )
    register_routes(app, core, None, None, None)
    return app, core


@contextmanager
def stream_client(app):
    # Gunicorn contract in the route test. Real worker writes have a separate test.
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        yield app.test_client(), {
            "gunicorn.socket": conn,
            "wsgi.multithread": True,
            "wsgi.multiprocess": False,
        }


def test_only_authenticated_get_can_open_stream(app_and_core):
    app, core = app_and_core
    with stream_client(app) as (client, environ):
        assert client.get(PATH, environ_overrides=environ).status_code == 401
        assert client.head(PATH, headers=AUTH, environ_overrides=environ).status_code == 405
        assert client.get(PATH + "&fifo=/tmp/file", headers=AUTH, environ_overrides=environ).status_code == 400
        assert not core.calls


def test_unverified_worker_cannot_open_stream(app_and_core):
    app, core = app_and_core
    result = app.test_client().get(PATH, headers=AUTH)
    assert result.status_code == 503
    assert result.json["code"] == "stream_unavailable"
    assert not core.calls


@pytest.mark.parametrize("broken", ["empty", "half-meta", "wrong-target", "wrong-inode"])
def test_invalid_handshake_never_sends_200(app_and_core, broken):
    app, core = app_and_core
    if broken == "empty":
        core.wire = b""
    elif broken == "half-meta":
        core.wire = frame({"type": "meta"})[:-1]
    elif broken == "wrong-target":
        core.meta["JobID"] = "other"
    else:
        core.bad_inode = True
    with stream_client(app) as (client, environ):
        result = client.get(PATH, headers=AUTH, environ_overrides=environ)
    assert (result.status_code, result.json["code"]) == (
        (503, "stream_unavailable") if broken == "wrong-inode" else (502, "invalid_stream_meta")
    )
    expected = ["streams/open", "streams/close"] if broken == "wrong-inode" else [
        "streams/open", "streams/activate", "streams/close"
    ]
    assert core.methods == expected
    assert list(core.directory.iterdir()) == []


def profile(stream_id, fmt):
    return {"type": "profile", "stream_id": stream_id, "sequence": 1, "channel": "document",
            "record_id": "record-1", "observed_begin_ns": "7", "observed_end_ns": "8", "payload_format": fmt}


@pytest.mark.parametrize("fmt", ["ndjson", "framed"])
def test_verified_meta_first_and_profile_transmitted_losslessly(app_and_core, fmt):
    app, core = app_and_core
    body = b'{"big":9007199254740993,"text":"hi\\n"}' if fmt == "ndjson" else b"\x00\n\xff"
    core.extra_frames = lambda stream_id: frame(profile(stream_id, "json" if fmt == "ndjson" else "fixture"), body)
    target = dict(TARGET, format=fmt)
    with stream_client(app) as (client, environ):
        reply = client.get(PATH.replace("format=ndjson", "format=" + fmt), headers=AUTH, environ_overrides=environ)
        assert reply.status_code == 200
        assert reply.headers["X-JobLens-Stream-Id"] == "run-1"
        assert "no-store" in reply.headers["Cache-Control"]
        payload = reply.data
        reply.close()
        assert environ["gunicorn.socket"].gettimeout() is None
    meta = {"type": "meta", "stream_id": "run-1", "version": 1, **target}
    end = {"type": "end", "stream_id": "run-1", "reason": "retired", "ok": True}
    if fmt == "ndjson":
        assert reply.mimetype == "application/x-ndjson"
        assert [json.loads(line) for line in payload.splitlines()] == [
            meta, {**profile("run-1", "json"), "data": json.loads(body)}, end
        ]
    else:
        assert reply.mimetype == "application/octet-stream"
        assert payload == frame(meta) + core.extra_frames("run-1") + frame(end)
    assert core.methods == ["streams/open", "streams/activate", "streams/close"]
    assert core.calls[0][1] == target
    assert core.calls[0][2] == core.calls[1][2]


def test_missing_core_or_quota_never_retries_open(app_and_core):
    app, core = app_and_core
    with stream_client(app) as (client, environ):
        core.open_error = RPCError("method not found: streams/open")
        reply = client.get(PATH, headers=AUTH, environ_overrides=environ)
        assert (reply.status_code, reply.json["code"]) == (503, "stream_unavailable")
        core.open_error = "profile_quota_exceeded"
        reply = client.get(PATH, headers=AUTH, environ_overrides=environ)
        assert (reply.status_code, reply.json["code"]) == (429, "profile_quota_exceeded")
    assert core.methods == ["streams/open", "streams/open"]


def test_v2_opt_ins_do_not_confuse_core_protocol_with_trigger_readiness(app_and_core):
    app, core = app_and_core
    with stream_client(app) as (client, environ):
        def capabilities():
            return client.get("/joblens/v2/capabilities?include_profile_stream=true", headers=AUTH,
                              environ_overrides=environ).json
        assert capabilities()["profile_stream_ready"] is True
        app.config["JOBLENS_PROFILE_STREAM_ENABLED"] = False
        assert capabilities()["profile_stream_version"] == 1
        assert capabilities()["profile_stream_ready"] is False
        app.config["JOBLENS_PROFILE_STREAM_ENABLED"] = True
        core.version = None
        assert capabilities()["profile_stream_ready"] is False
        core.version = 1
        assert "profile_stream_version" not in client.get("/joblens/capabilities", headers=AUTH).json
        detail = "/joblens/v2/jobs/42"
        assert "execution_id" not in client.get(detail, headers=AUTH).json
        assert client.get(detail + "?include_stream_identity=true", headers=AUTH).json["execution_id"] == "exec-A"


def test_response_close_before_iteration_releases_fifo_and_slot(app_and_core):
    app, core = app_and_core
    core.finish = False
    with stream_client(app) as (_, environ):
        for _ in range(5):
            with app.test_request_context(PATH, headers=AUTH, environ_overrides=environ):
                response = app.full_dispatch_request()
                assert response.status_code == 200
                response.close()
                response.close()
        assert environ["gunicorn.socket"].gettimeout() is None
    assert core.methods == ["streams/open", "streams/activate", "streams/close"] * 5


def test_stalled_meta_hits_single_deadline(app_and_core, monkeypatch):
    from trigger.api import profile_stream

    app, core = app_and_core
    core.finish = False
    core.wire = b""
    monkeypatch.setattr(profile_stream, "HANDSHAKE_SECONDS", 0.15)
    with stream_client(app) as (client, environ):
        result = client.get(PATH, headers=AUTH, environ_overrides=environ)
    assert (result.status_code, result.json["code"]) == (504, "stream_handshake_timeout")
    assert core.methods == ["streams/open", "streams/activate", "streams/close"]


def test_half_frame_after_meta_interrupts_without_synthesizing_end(app_and_core):
    app, core = app_and_core
    core.wire = frame({"type": "meta", "stream_id": "run-1", "version": 1, **TARGET})
    core.wire += frame(profile("run-1", "json"), b'{"x":1}')[:-1]
    with stream_client(app) as (client, environ):
        result = client.get(PATH, headers=AUTH, environ_overrides=environ)
        try:
            assert result.status_code == 200
            assert json.loads(next(iter(result.response)))["type"] == "meta"
            with pytest.raises(RuntimeError, match="profile stream interrupted"):
                next(iter(result.response))
        finally:
            result.close()
    assert core.methods[-1] == "streams/close"


def test_route_table_is_authenticated_read_only_and_passed_through(app_and_core):
    app, core = app_and_core
    core.routes = {"status": "ok", "routes": [{
        "name": "alpha", "type": "FixtureCollector", "scope": "job",
        "trigger": "periodic", "config_name": "alpha_cfg",
        "route_ok": True, "route_error": "",
        "channels": [{
            "name": "document", "kind": "document",
            "carries_observation_window": True,
            "writers": [{"name": "profile", "type": "StreamWriter"}],
            "direct_writer": "profile", "stream": True, "formats": ["ndjson"],
        }],
    }]}
    client = app.test_client()
    assert client.get("/joblens/v2/profile/routes").status_code == 401
    assert client.post("/joblens/v2/profile/routes", headers=AUTH).status_code == 405
    result = client.get("/joblens/v2/profile/routes", headers=AUTH)
    assert result.status_code == 200 and result.json == core.routes
    assert result.headers["Cache-Control"] == "no-store"
    assert core.methods == ["streams/routes"]

    core.routes_error = RPCError("core down")
    assert client.get("/joblens/v2/profile/routes", headers=AUTH).status_code == 503
    core.routes_error = None
    core.routes = {"status": "error", "code": "unavailable"}
    assert client.get("/joblens/v2/profile/routes", headers=AUTH).status_code == 503
