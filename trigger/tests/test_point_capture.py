"""PointCount pilot contracts through the real Trigger router, with Core stubbed."""

import json
import socket
from contextlib import ExitStack
from io import BytesIO
from unittest.mock import Mock

import pytest
from flask import Flask

from trigger.api import point_capture
from trigger.api.routes import register_routes
from trigger.core import tools
from trigger.core.rpc_client import RPCError


BASE = "/joblens/v2/captures"
PRESETS = f"{BASE}/presets"
CAPTURE_ID = "ab12" * 8
DETAIL = f"{BASE}/{CAPTURE_ID}"
RECORDS = f"{DETAIL}/records"
STREAM = f"{DETAIL}/stream"
WORKER = "JOBLENS_POINT_CAPTURE_STREAM_WORKER"
ENABLE = "JOBLENS_POINT_CAPTURE_ENABLED"
MAX_U64 = "18446744073709551615"
AUTH = {"X-JobLens-Token": "node-test-token"}
TARGET = {
    "JobID": MAX_U64,
    "execution_id": "ef01" * 16,
    "preset": "point-getrusage",
    "duration_ms": 100,
    "request_id": "run_B-1",
}
CAPTURE = {"capture_id": CAPTURE_ID, "state": "pending"}
ROUTES = [("POST", BASE), ("GET", PRESETS), ("GET", DETAIL), ("DELETE", DETAIL), ("GET", RECORDS), ("GET", STREAM)]


@pytest.fixture
def node(monkeypatch):
    monkeypatch.setenv("JOBLENS_TRIGGER_AUTH", "on")
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", AUTH["X-JobLens-Token"])
    app = Flask(__name__)
    app.config.update(TESTING=True, **{ENABLE: True})
    core = Mock(return_value={"status": "ok", "capture": CAPTURE})
    monkeypatch.setattr(tools, "call_core_rpc", core)
    register_routes(app, None, None, None, None)
    return app, core


def _request(client, method, path, headers=AUTH):
    kwargs = {"json": TARGET} if method == "POST" else {}
    return client.open(path, method=method, headers=headers, **kwargs)


def _expect_error(response, status, code):
    assert response.status_code == status
    assert response.json["code"] == code


@pytest.mark.parametrize("method,path", ROUTES)
def test_captures_require_node_token(node, method, path):
    app, core = node
    client = app.test_client()
    _expect_error(_request(client, method, path, {}), 401, "unauthorized")
    _expect_error(_request(client, method, path, {"X-JobLens-Token": "wrong"}), 403, "forbidden")
    core.assert_not_called()


@pytest.mark.parametrize("flag", [None, False, 1, "true"])
def test_only_literal_true_enables_captures(node, flag):
    app, core = node
    if flag is None:
        del app.config[ENABLE]
    else:
        app.config[ENABLE] = flag
    client = app.test_client()
    for method, path in ROUTES:
        _expect_error(_request(client, method, path), 503, "capture_disabled")
    core.assert_not_called()


@pytest.mark.parametrize("method,path", ROUTES)
def test_auth_bypass_does_not_enable_captures(node, monkeypatch, method, path):
    app, core = node
    monkeypatch.setenv("JOBLENS_TRIGGER_AUTH", "off")
    _expect_error(_request(app.test_client(), method, path), 503, "capture_disabled")
    core.assert_not_called()


def test_opted_in_capture_without_a_configured_node_token_fails_closed(node, monkeypatch):
    app, core = node
    monkeypatch.delenv("JOBLENS_TRIGGER_TOKEN")
    _expect_error(_request(app.test_client(), "POST", BASE), 503, "auth_unconfigured")
    core.assert_not_called()


@pytest.mark.parametrize("state", ["pending", "running", "completed"])
def test_start_returns_202_and_forwards_only_the_capture_fields(node, state):
    app, core = node
    target = dict(TARGET, duration_ms=60000, request_id="Z" * 64)
    body = {"status": "ok", "capture": dict(CAPTURE, state=state)}
    core.return_value = body
    token = AUTH["X-JobLens-Token"]
    response = app.test_client().post(BASE, json=target, headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 202
    assert response.json == body
    assert token not in response.get_data(as_text=True)
    core.assert_called_once_with("captures/start", target, None)


def test_start_forwards_optional_dynamic_params_without_changing_legacy_fields(node):
    app, core = node
    target = dict(TARGET, params={"target": {"kind": "function", "module": {"basename": "app"},
                                      "name": "process_event"}})
    core.return_value = {"status": "ok", "capture": CAPTURE}
    response = app.test_client().post(BASE, json=target, headers=AUTH)
    assert response.status_code == 202
    core.assert_called_once_with("captures/start", target, None)


def test_start_accepts_the_minimum_duration_and_job_id(node):
    app, core = node
    target = dict(TARGET, JobID="1", duration_ms=100, request_id="x")
    assert app.test_client().post(BASE, json=target, headers=AUTH).status_code == 202
    core.assert_called_once_with("captures/start", target, None)


@pytest.mark.parametrize("known_length", [True, False], ids=["declared", "streamed"])
@pytest.mark.parametrize("size,status", [(65536, 202), (65537, 413), (70000, 413)])
def test_start_body_limit(node, known_length, size, status):
    app, core = node
    stream = BytesIO(json.dumps(TARGET).encode().ljust(size))
    environ = {"wsgi.input": stream}
    if known_length:
        environ["CONTENT_LENGTH"] = str(size)
    else:
        environ["wsgi.input_terminated"] = True
    response = app.test_client().post(BASE, content_type="application/json", headers=AUTH,
                                      environ_overrides=environ)
    assert response.status_code == status
    if status == 413:
        assert stream.tell() <= (0 if known_length else 65537)
        core.assert_not_called()
    else:
        core.assert_called_once_with("captures/start", TARGET, None)


def test_streamed_start_waits_for_eof_even_if_a_short_read_contains_valid_json(node):
    app, core = node
    prefix = json.dumps(TARGET).encode()

    class ShortReads(BytesIO):
        def read(self, size=-1):
            return super().read(min(size, len(prefix)) if size >= 0 else size)

    stream = ShortReads(prefix.ljust(65537))
    response = app.test_client().post(BASE, headers=AUTH, content_type="application/json",
                                      environ_overrides={"wsgi.input": stream, "wsgi.input_terminated": True})
    assert response.status_code == 413
    core.assert_not_called()


def test_start_body_limit_runs_after_authentication(node):
    app, core = node
    stream = BytesIO(b" " * 65537)
    response = app.test_client().post(BASE, content_type="application/json",
                                      environ_overrides={"wsgi.input": stream, "CONTENT_LENGTH": "65537"})
    _expect_error(response, 401, "unauthorized")
    assert stream.tell() == 0
    core.assert_not_called()


def test_start_body_limit_does_not_apply_to_job_creation(node):
    app, core = node
    core.return_value = {"status": "success", "JobID": "42"}
    body = b'{"type":"job.condor","JobPIDs":[1235],"Lens":["cpumem_collector"]}'.ljust(65537)
    response = app.test_client().post("/joblens/v2/jobs", headers=AUTH, content_type="application/json", data=body)
    assert response.status_code == 200
    assert core.call_args.args[0] == "jobs/create"


@pytest.mark.parametrize("method,rpc", [("GET", "captures/get"), ("DELETE", "captures/stop")])
def test_get_and_stop_only_target_the_path_capture_id(node, method, rpc):
    app, core = node
    response = _request(app.test_client(), method, DETAIL)
    assert response.status_code == 200
    assert response.json == core.return_value
    core.assert_called_once_with(rpc, {"capture_id": CAPTURE_ID}, None)


@pytest.mark.parametrize("query,after_seq", [("", "0"), ("?after_seq=18446744073709551615", MAX_U64)])
def test_records_pass_through_one_page_without_coercing_the_cursor(node, query, after_seq):
    app, core = node
    body = {"status": "ok", "capture": CAPTURE, "records": [{"seq": "3", "count": 5}], "more": True}
    core.return_value = body
    response = app.test_client().get(RECORDS + query, headers=AUTH)
    assert response.status_code == 200
    assert response.json == body
    core.assert_called_once_with("captures/records", {"capture_id": CAPTURE_ID, "after_seq": after_seq}, None)


def test_no_legacy_capture_paths(node):
    app, core = node
    client = app.test_client()
    assert _request(client, "POST", "/joblens/captures").status_code == 404
    assert _request(client, "POST", "/joblens/v1/captures").status_code == 404
    core.assert_not_called()


@pytest.mark.parametrize("field", TARGET)
def test_start_requires_every_field(node, field):
    app, core = node
    data = dict(TARGET)
    del data[field]
    _expect_error(app.test_client().post(BASE, json=data, headers=AUTH), 400, "invalid_request")
    core.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("JobID", 42), ("JobID", "0"), ("JobID", "000"), ("JobID", "-1"), ("JobID", "+1"),
        ("JobID", " 1"), ("JobID", "١"), ("JobID", "18446744073709551616"),
        ("execution_id", "a" * 63), ("execution_id", "A" * 64), ("execution_id", "g" * 64),
        ("preset", None), ("preset", []), ("preset", ""), ("preset", "9probe"),
        ("preset", "-probe"), ("preset", "Probe"), ("preset", "probe_name"),
        ("preset", "probe/name"), ("preset", "probe\n"), ("preset", "é"), ("preset", "a" * 65),
        ("duration_ms", 99), ("duration_ms", 60001), ("duration_ms", "100"),
        ("duration_ms", 100.0), ("duration_ms", True),
        ("request_id", ""), ("request_id", "x" * 65), ("request_id", "with spaces"),
        ("request_id", "abc\n"), ("request_id", "é"),
        ("username", "someone"), ("token", "not-an-rpc-param"), ("options", {}),
    ],
)
def test_invalid_start_fields_never_reach_core(node, field, value):
    app, core = node
    response = app.test_client().post(BASE, json={**TARGET, field: value}, headers=AUTH)
    _expect_error(response, 400, "invalid_request")
    core.assert_not_called()


def test_start_rejects_non_object_dynamic_params(node):
    app, core = node
    response = app.test_client().post(BASE, json={**TARGET, "params": []}, headers=AUTH)
    _expect_error(response, 400, "invalid_request")
    core.assert_not_called()


@pytest.mark.parametrize("data", ["[{}]", "null", "{", json.dumps(TARGET)[:-1] + ', "JobID": "42"}'])
def test_start_rejects_non_object_malformed_or_duplicate_json(node, data):
    app, core = node
    response = app.test_client().post(BASE, data=data, content_type="application/json", headers=AUTH)
    _expect_error(response, 400, "invalid_request")
    core.assert_not_called()


@pytest.mark.parametrize("bad_id", ["a" * 31, "a" * 33, "A" * 32, "z" * 32])
def test_invalid_capture_ids_never_reach_core(node, bad_id):
    app, core = node
    client = app.test_client()
    path = f"{BASE}/{bad_id}"
    for method, url in [("GET", path), ("DELETE", path), ("GET", path + "/records"), ("GET", path + "/stream")]:
        _expect_error(_request(client, method, url), 400, "invalid_request")
    core.assert_not_called()


@pytest.mark.parametrize(
    "query",
    ["after_seq=", "after_seq=-1", "after_seq=%2B1", "after_seq=1.0", "after_seq=%D9%A1",
     "after_seq=18446744073709551616", "after_seq=1&after_seq=2", "follow=true"],
)
def test_invalid_records_queries_never_reach_core(node, query):
    app, core = node
    _expect_error(app.test_client().get(RECORDS, query_string=query, headers=AUTH), 400, "invalid_request")
    core.assert_not_called()


@pytest.mark.parametrize(
    "code,status",
    [
        ("invalid_request", 400), ("not_found", 404), ("capture_conflict", 409),
        ("execution_unverified", 409), ("execution_mismatch", 409), ("stream_expired", 409),
        ("capture_quota", 429), ("capture_disabled", 503), ("rpc_unavailable", 503),
        ("capture_target_denied", 403),
    ],
)
def test_structured_core_error_statuses(node, code, status):
    app, core = node
    core.return_value = {"status": "error", "code": code, "msg": "Core rejected the capture"}
    response = _request(app.test_client(), "POST", BASE)
    _expect_error(response, status, code)
    assert response.json["message"] == "Core rejected the capture"
    core.assert_called_once_with("captures/start", TARGET, None)


def test_core_error_payload_message_spelling_is_supported(node):
    app, core = node
    core.return_value = {"status": "error", "code": "not_found", "message": "No capture"}
    response = _request(app.test_client(), "GET", DETAIL)
    _expect_error(response, 404, "not_found")
    assert response.json["message"] == "No capture"


@pytest.mark.parametrize(
    "reply",
    [None, [], {}, {"status": "pending", "capture": CAPTURE}, {"status": "ok", "capture": []},
     {"status": "error", "code": ["not_found"], "msg": "invalid type"},
     {"status": "error", "code": "not_found", "msg": 17},
     {"status": "error", "code": "future_code", "msg": "unexpected"}],
)
def test_unknown_or_malformed_core_reply_never_succeeds(node, reply):
    app, core = node
    core.return_value = reply
    response = _request(app.test_client(), "POST", BASE)
    assert response.status_code == 503
    core.assert_called_once_with("captures/start", TARGET, None)


@pytest.mark.parametrize(
    "page",
    [{"capture": None, "records": [], "more": False}, {"capture": CAPTURE, "records": {}, "more": False},
     {"capture": CAPTURE, "records": [], "more": 1}, {"capture": CAPTURE, "records": []}],
)
def test_records_requires_the_core_page_envelope(node, page):
    app, core = node
    core.return_value = {"status": "ok", **page}
    _expect_error(_request(app.test_client(), "GET", RECORDS), 503, "rpc_unavailable")
    core.assert_called_once_with("captures/records", {"capture_id": CAPTURE_ID, "after_seq": "0"}, None)


def test_transport_failure_is_not_retried_or_exposed(node):
    app, core = node
    core.side_effect = RPCError("private socket details")
    response = _request(app.test_client(), "POST", BASE)
    _expect_error(response, 503, "rpc_unavailable")
    assert "private socket details" not in response.get_data(as_text=True)
    core.assert_called_once_with("captures/start", TARGET, None)


@pytest.fixture
def follower(node):
    app, core = node
    app.config[WORKER] = True
    with ExitStack() as stack:
        def open_stream(query="", method="GET", *, path=STREAM, **overrides):
            conn, peer = socket.socketpair()
            stack.enter_context(conn)
            stack.enter_context(peer)
            environ = {"gunicorn.socket": conn, "wsgi.multithread": True,
                       "wsgi.multiprocess": False, **overrides}
            reply = app.test_client().open(path + query, method=method, headers=AUTH,
                                           buffered=False, environ_overrides=environ)
            stack.callback(reply.close)
            return reply, conn
        yield app, core, open_stream


@pytest.mark.parametrize("names", [[], ["file-io", "point-getrusage"]])
def test_presets_are_read_only_and_use_the_live_core_allowlist(follower, names):
    _, core, get = follower
    core.return_value = {"status": "ok", "presets": names}
    reply, _ = get(path=PRESETS)
    assert reply.status_code == 200
    assert reply.json == core.return_value
    core.assert_called_once_with("captures/presets", {}, None)


def test_capabilities_exposes_version_and_arm_limits(follower):
    _, core, get = follower
    core.return_value = {
        "status": "ok", "protocol_version": 1, "capture_protocol_version": 1,
        "limits": {"max_active": 4, "max_slots": 16, "max_records": 64,
                    "max_record_bytes": 65536, "retention_seconds": 300},
    }
    reply, _ = get(path=f"{BASE}/capabilities")
    assert reply.status_code == 200
    assert reply.json["follow_supported"] is True
    assert reply.json["follow_max_readers"] == 2
    assert reply.json["limits"]["max_active"] == 4
    core.assert_called_once_with("captures/capabilities", {}, None)


def test_capabilities_exposes_dynamic_presets(follower):
    _, core, get = follower
    core.return_value = {
        "status": "ok", "protocol_version": 1, "capture_protocol_version": 1,
        "limits": {"max_active": 4, "max_slots": 16, "max_records": 64,
                    "max_record_bytes": 65536, "retention_seconds": 300},
        "dynamic_presets": ["point-getrusage", "span-wall"],
    }
    reply, _ = get(path=f"{BASE}/capabilities")
    assert reply.status_code == 200
    assert reply.json["dynamic_presets"] == ["point-getrusage", "span-wall"]


def test_capabilities_rejects_unversioned_core_reply(follower):
    _, core, get = follower
    core.return_value = {"status": "ok", "limits": {"max_active": 4}}
    reply, _ = get(path=f"{BASE}/capabilities")
    _expect_error(reply, 503, "rpc_unavailable")


def test_presets_require_real_follow_support_and_no_query(follower):
    app, core, get = follower
    for overrides in [{"wsgi.multiprocess": True}, {"wsgi.multithread": False}, {"gunicorn.socket": None}]:
        reply, _ = get(path=PRESETS, **overrides)
        _expect_error(reply, 503, "stream_unavailable")
    _expect_error(get("?preset=file-io", path=PRESETS)[0], 400, "invalid_request")
    app.config[WORKER] = False
    _expect_error(get(path=PRESETS)[0], 503, "stream_unavailable")
    core.assert_not_called()


@pytest.mark.parametrize("payload", [
    {"presets": ["file-io"], "params": {"path": "/private/path"}},
    {"presets": ["/private/path"]}, {"presets": ["b", "a"]},
    {"presets": ["same", "same"]}, {"presets": [None]}, {"presets": "file-io"}, {},
])
def test_presets_never_expose_malformed_core_data(follower, payload):
    _, core, get = follower
    core.return_value = {"status": "ok", **payload}
    reply, _ = get(path=PRESETS)
    _expect_error(reply, 503, "rpc_unavailable")
    assert "/private/path" not in reply.get_data(as_text=True)


def _record(seq):
    return {"capture_id": CAPTURE_ID, "job_id": TARGET["JobID"], "seq": str(seq), "groups": []}


def _page(last, seqs=(), phase="running", more=False, **overrides):
    capture = {"id": CAPTURE_ID, "JobID": TARGET["JobID"], "execution_id": TARGET["execution_id"],
               "phase": phase, "last_seq": str(last), "tail_complete": phase == "ended",
               "coverage_state": "observed" if phase == "ended" else "pending", **overrides}
    return {"status": "ok", "capture": capture, "records": [_record(seq) for seq in seqs], "more": more}


def _lines(reply):
    for line in reply.response:
        assert line.endswith(b"\n") and line.count(b"\n") == 1
        frame = json.loads(line)
        assert frame["capture_id"] == CAPTURE_ID
        yield frame


def test_follow_uses_the_same_cursor_for_backlog_then_new_data_and_terminal(follower, monkeypatch):
    _, core, open_stream = follower
    monkeypatch.setattr(point_capture, "_FOLLOW_POLL_SECONDS", 0, raising=False)
    ended = _page(4, [4], "ended", coverage_state="partial", tail_complete=False)
    core.side_effect = [_page(3, [2], more=True), _page(3, [3]), ended]
    reply, conn = open_stream("?after_seq=1")
    assert reply.status_code == 200
    assert reply.mimetype == "application/x-ndjson"
    assert reply.headers["X-Accel-Buffering"] == "no"
    assert "no-store" in reply.headers["Cache-Control"]
    assert conn.gettimeout() is not None
    frames = list(_lines(reply))
    assert [item["type"] for item in frames] == ["meta", "record", "record", "record", "end"]
    assert frames[0]["after_seq"] == "1" and frames[0]["capture"]["id"] == CAPTURE_ID
    assert [item["record"] for item in frames[1:4]] == [_record(i) for i in (2, 3, 4)]
    assert frames[-1]["capture"] == ended["capture"]  # End is not a promise of complete coverage.
    assert [call.args[:2] for call in core.call_args_list] == [
        ("captures/records", {"capture_id": CAPTURE_ID, "after_seq": str(seq)}) for seq in (1, 2, 3)
    ]
    assert all(call.kwargs["deadline"] > 0 for call in core.call_args_list)
    reply.close()
    assert conn.gettimeout() is None


def test_follow_drains_a_sealed_capture_before_end_without_a_live_execution(follower):
    _, core, open_stream = follower
    core.side_effect = [_page(2, [1], "ended", more=True), _page(2, [2], "ended")]
    reply, _ = open_stream()
    assert reply.status_code == 200
    assert [item["type"] for item in _lines(reply)] == ["meta", "record", "record", "end"]
    assert core.call_count == 2


@pytest.mark.parametrize("query", ["?after_seq=-1", "?after_seq=1&after_seq=2", "?execution_id=abc"])
def test_follow_rejects_invalid_cursor_before_open(follower, query):
    _, core, open_stream = follower
    reply, _ = open_stream(query)
    _expect_error(reply, 400, "invalid_request")
    core.assert_not_called()


def test_follow_requires_a_vetted_thread_worker_and_rejects_head(follower):
    app, core, open_stream = follower
    reply, _ = open_stream(method="HEAD")
    assert reply.status_code == 405
    reply, _ = open_stream(**{"wsgi.multiprocess": True})
    _expect_error(reply, 503, "stream_unavailable")
    app.config.pop(WORKER)
    reply, _ = open_stream()
    _expect_error(reply, 503, "stream_unavailable")
    core.assert_not_called()


def test_follow_missing_before_headers_and_failure_after_meta_are_not_terminal_receipts(follower):
    _, core, open_stream = follower
    missing = {"status": "error", "code": "not_found", "message": "capture missing or expired"}
    core.side_effect = [missing, _page(0, phase="pending"), missing]
    first, _ = open_stream()
    _expect_error(first, 404, "not_found")
    second, _ = open_stream()
    assert second.status_code == 200
    frames = list(_lines(second))
    assert [item["type"] for item in frames] == ["meta", "error"]
    assert frames[-1]["code"] == "not_found"


def test_follow_never_forwards_an_unverified_page_or_sequence(follower):
    _, core, open_stream = follower
    core.side_effect = [_page(1, [1]), _page(2, [2], execution_id="00" * 32), _page(2, [1, 3])]
    reply, _ = open_stream()
    assert reply.status_code == 200
    frames = list(_lines(reply))
    assert [item["type"] for item in frames] == ["meta", "record", "error"]
    assert frames[-1]["code"] == "rpc_unavailable"
    reply.close()
    reply, _ = open_stream()
    _expect_error(reply, 503, "rpc_unavailable")


def test_follow_covers_slow_start_and_full_minute_capture(follower, monkeypatch):
    _, core, open_stream = follower
    now = 0

    def sleep(seconds):
        nonlocal now
        now += seconds

    def records(*args, **kwargs):
        phase = "pending" if now < 19 else "running" if now < 79 else "ended"
        return _page(0, phase=phase)

    monkeypatch.setattr(point_capture, "monotonic", lambda: now)
    monkeypatch.setattr(point_capture, "sleep", sleep)
    core.side_effect = records
    reply, _ = open_stream()
    frames = list(_lines(reply))
    assert frames[-1]["type"] == "end" and frames[-1]["capture"]["phase"] == "ended"


def test_follow_idle_heartbeats_and_absolute_budget_without_renewing_capture(follower, monkeypatch):
    _, core, open_stream = follower
    core.return_value = _page(0, phase="pending")
    now = 0

    def sleep(seconds):
        nonlocal now
        now += seconds

    monkeypatch.setattr(point_capture, "monotonic", lambda: now, raising=False)
    monkeypatch.setattr(point_capture, "sleep", sleep, raising=False)
    monkeypatch.setattr(point_capture, "_FOLLOW_LIFETIME_SECONDS", 1.0, raising=False)
    monkeypatch.setattr(point_capture, "_FOLLOW_POLL_SECONDS", 0.25, raising=False)
    monkeypatch.setattr(point_capture, "_FOLLOW_HEARTBEAT_SECONDS", 0.5, raising=False)
    reply, _ = open_stream()
    assert reply.status_code == 200
    frames = list(_lines(reply))
    assert [item["type"] for item in frames] == ["meta", "heartbeat", "error"]
    assert frames[-1]["code"] == "follow_deadline" and now == 1
    assert 1 < core.call_count <= 4
    for call in core.call_args_list:
        assert call.args[:2] == ("captures/records", {"capture_id": CAPTURE_ID, "after_seq": "0"})
        assert 0 < call.kwargs["deadline"] <= 1


def test_follow_reader_quota_is_reusable_after_disconnect_without_mutating_capture(follower):
    _, core, open_stream = follower
    core.return_value = _page(0, phase="pending")
    a, conn = open_stream()
    b, _ = open_stream()
    rejected, _ = open_stream()
    assert a.status_code == b.status_code == 200
    _expect_error(rejected, 429, "follow_quota")
    assert core.call_count == 2
    a.close()
    assert conn.gettimeout() is None
    c, _ = open_stream()
    assert c.status_code == 200 and core.call_count == 3
    assert {call.args[0] for call in core.call_args_list} == {"captures/records"}


@pytest.mark.parametrize("preset", ["span-wall", "file-io", "on-cpu", "off-cpu", "site-probe-2", "z", "a" * 64])
def test_core_configured_preset_starts_via_shared_rpc(node, preset):
    app, core = node
    capture = {"id": CAPTURE_ID, "preset": preset, "phase": "pending"}
    core.return_value = {"status": "ok", "capture": capture}
    target = {**TARGET, "preset": preset}
    response = app.test_client().post(BASE, json=target, headers=AUTH)
    assert response.status_code == 200
    assert response.json["capture"] == capture
    core.assert_called_once_with("captures/start", target, None)


@pytest.mark.parametrize("preset,code,status,message", [
    ("unknown-site-probe", "invalid_request", 400, "unknown preset"),
    ("disabled-site-probe", "capture_preset_unconfigured", 409, "not enabled on this node"),
])
def test_core_decides_if_a_well_formed_preset_can_run(node, preset, code, status, message):
    app, core = node
    target = {**TARGET, "preset": preset}
    core.return_value = {"status": "error", "code": code, "msg": message}
    response = app.test_client().post(BASE, json=target, headers=AUTH)
    _expect_error(response, status, code)
    assert response.json["message"] == message
    core.assert_called_once_with("captures/start", target, None)
