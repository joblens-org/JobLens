#   Copyright 2026 - 2026 wzycc
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
"""Opt-in v2 profiler captures for trusted lab callers and Spectra's backend only.

The node token authorizes these operations, not a per-user identity. Do not
expose them directly to end users. Core owns captures and their record pages.
"""

import json
import logging
import re
import socket
from threading import BoundedSemaphore
from time import monotonic, sleep

from flask import Blueprint, Response, jsonify, request

from trigger.api.auth import protected_routes_enabled
from trigger.core.rpc_client import RPCError

logger = logging.getLogger(__name__)

_MAX_U64 = 2**64 - 1
_DECIMAL = re.compile(r"[0-9]{1,20}")
_EXECUTION_ID = re.compile(r"[0-9a-f]{64}")
_CAPTURE_ID = re.compile(r"[0-9a-f]{32}")
_REQUEST_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_PRESET_NAME = re.compile(r"[a-z][a-z0-9-]{0,63}")
_START_FIELDS = {"JobID", "execution_id", "preset", "duration_ms", "request_id"}
_START_OPTIONAL_FIELDS = {"params"}
_MAX_START_BODY_BYTES = 64 * 1024
_FOLLOW_POLL_SECONDS = 0.25
_FOLLOW_HEARTBEAT_SECONDS = 4.0
_FOLLOW_LIFETIME_SECONDS = 88.0  # 20 s startup + 60 s sampling + drain/detach, within Spectra's 90 s
_FOLLOW_RPC_SECONDS = 1.0
_FOLLOW_WRITE_SECONDS = 2.0
_FOLLOW_READERS = 2  # Leaves two control threads even with all four v1 slots occupied.
_CORE_ERROR_HTTP = {
    "invalid_request": 400,
    "not_found": 404,
    "capture_conflict": 409,
    "capture_preset_unconfigured": 409,
    "execution_unverified": 409,
    "execution_mismatch": 409,
    "stream_expired": 409,
    "capture_quota": 429,
    "capture_target_denied": 403,
    "capture_disabled": 503,
    "rpc_unavailable": 503,
}


class _CaptureError(RuntimeError):
    def __init__(self, status, code, message):
        super().__init__(code)
        self.status, self.code, self.message = status, code, message


def _matches(value, pattern):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _is_u64(value, minimum=0):
    return _matches(value, _DECIMAL) and minimum <= int(value) <= _MAX_U64


def _unique_object(pairs):
    payload = dict(pairs)
    if len(payload) != len(pairs):
        raise ValueError("duplicate key in capture request")
    return payload


def _read_start_body():
    if request.content_length is None or request.content_length <= _MAX_START_BODY_BYTES:
        body = bytearray()
        # WSGI may return short reads. Probe one extra byte to distinguish a
        # full-sized JSON document from an oversized body with the same prefix.
        while len(body) <= _MAX_START_BODY_BYTES:
            chunk = request.stream.read(_MAX_START_BODY_BYTES + 1 - len(body))
            if not chunk:
                return body
            body.extend(chunk)
    raise _CaptureError(413, "request_too_large", "Profiler capture request exceeds 64 KiB")


def _valid_start(payload):
    return (
        isinstance(payload, dict)
        and _START_FIELDS.issubset(payload.keys())
        and payload.keys() <= (_START_FIELDS | _START_OPTIONAL_FIELDS)
        and _is_u64(payload["JobID"], minimum=1)  # 0 is the system sentinel.
        and _matches(payload["execution_id"], _EXECUTION_ID)
        and _matches(payload["preset"], _PRESET_NAME)
        and type(payload["duration_ms"]) is int
        and 100 <= payload["duration_ms"] <= 60000
        and _matches(payload["request_id"], _REQUEST_ID)
        and ("params" not in payload or isinstance(payload["params"], dict))
    )


def _error(status, code, message):
    return jsonify(code=code, message=message), status


def _valid_success(method, payload):
    if method == "captures/presets":
        names = payload.get("presets")
        return (
            payload.keys() == {"status", "presets"} and isinstance(names, list)
            and all(_matches(name, _PRESET_NAME) for name in names)
            and names == sorted(set(names))
        )
    if method == "captures/capabilities":
        limits = payload.get("limits")
        return (
            payload.keys() >= {"status", "protocol_version", "capture_protocol_version", "limits"}
            and payload["protocol_version"] == 1
            and payload["capture_protocol_version"] == 1
            and isinstance(limits, dict)
            and set(limits) == {"max_active", "max_slots", "max_records", "max_record_bytes", "retention_seconds"}
            and all(type(limits[key]) is int and limits[key] > 0 for key in limits)
            and isinstance(payload.get("dynamic_presets", []), list)
            and all(_matches(name, _PRESET_NAME) for name in payload.get("dynamic_presets", []))
        )
    # The capture and record contents are Core-owned; check the page envelope.
    if method == "captures/records":
        return (
            isinstance(payload.get("capture"), dict)
            and isinstance(payload.get("records"), list)
            and type(payload.get("more")) is bool
        )
    return "capture" not in payload or isinstance(payload["capture"], dict)


def _record_params(capture_id):
    if not _matches(capture_id, _CAPTURE_ID):
        raise _CaptureError(400, "invalid_request", "Invalid capture_id")
    args = request.args
    after_seq = args.get("after_seq", "0")
    if set(args) - {"after_seq"} or len(args.getlist("after_seq")) > 1 or not _is_u64(after_seq):
        raise _CaptureError(400, "invalid_request", "Invalid after_seq query")
    return {"capture_id": capture_id, "after_seq": after_seq}


def _check_follow_page(page, capture_id, cursor):
    # Each page is a single Core snapshot, not a new subscription. Validate
    # its sequence and target before any of that page is sent to the client.
    capture = page["capture"]
    job_id, execution = capture.get("JobID"), capture.get("execution_id")
    phase, last = capture.get("phase"), capture.get("last_seq")
    records = page["records"]
    if (capture.get("id") != capture_id or not _is_u64(job_id, 1) or not _matches(execution, _EXECUTION_ID)
            or phase not in ("pending", "running", "stopping", "ended") or not _is_u64(last)):
        raise ValueError("invalid capture receipt")
    end = cursor + len(records)
    if (end > int(last) or page["more"] != (end < int(last)) or (page["more"] and not records)
            or any(not isinstance(record, dict) or record.get("seq") != str(seq)
                   or record.get("capture_id") != capture_id or record.get("job_id") != job_id
                   for seq, record in enumerate(records, cursor + 1))):
        raise ValueError("invalid capture log page")
    return (job_id, execution), int(last)


def register_point_capture(app, core_rpc):
    routes = Blueprint("point_capture", __name__, url_prefix="/joblens/v2/captures")
    readers = BoundedSemaphore(_FOLLOW_READERS)

    @routes.before_request
    def require_opt_in():
        # install_auth checks the caller's token first. Its development bypass
        # must never let this pilot run, even with the opt-in flag set.
        if not protected_routes_enabled() or app.config.get("JOBLENS_POINT_CAPTURE_ENABLED") is not True:
            return _error(503, "capture_disabled", "Profiler capture is disabled")

    def call(method, params, *, deadline=None):
        try:
            payload = core_rpc(method, params) if deadline is None else core_rpc(method, params, deadline=deadline)
        except RPCError:
            logger.warning("Point capture RPC failed: %s", method)
        else:
            if isinstance(payload, dict):
                if payload.get("status") == "ok" and _valid_success(method, payload):
                    return payload
                if payload.get("status") == "error":
                    code = payload.get("code")
                    message = payload.get("message", payload.get("msg"))
                    if isinstance(code, str) and code in _CORE_ERROR_HTTP and isinstance(message, str):
                        raise _CaptureError(_CORE_ERROR_HTTP[code], code, message)
            logger.warning("Unexpected Core reply for point capture: %s", method)
        raise _CaptureError(503, "rpc_unavailable", "Point capture RPC is unavailable")

    def forward(method, params, success=200):
        try:
            return jsonify(call(method, params)), success
        except _CaptureError as e:
            return _error(e.status, e.code, e.message)

    def follow_socket():
        environ = request.environ
        conn = environ.get("gunicorn.socket")
        if (app.config.get("JOBLENS_POINT_CAPTURE_STREAM_WORKER") is not True
                or environ.get("wsgi.multithread") is not True or environ.get("wsgi.multiprocess") is not False
                or not isinstance(conn, socket.socket)):
            return None
        return conn

    @routes.get("/presets")
    def presets():
        if request.method != "GET":
            return _error(405, "method_not_allowed", "Use GET to list capture presets")
        if request.args:
            return _error(400, "invalid_request", "Capture discovery takes no query parameters")
        if follow_socket() is None:
            return _error(503, "stream_unavailable", "Capture follow requires the supported Trigger worker")
        return forward("captures/presets", {})

    @routes.get("/capabilities")
    def capabilities():
        if request.method != "GET":
            return _error(405, "method_not_allowed", "Use GET to list capture capabilities")
        if request.args:
            return _error(400, "invalid_request", "Capture capability discovery takes no query parameters")
        if follow_socket() is None:
            return _error(503, "stream_unavailable", "Capture follow requires the supported Trigger worker")
        payload = forward("captures/capabilities", {})
        if isinstance(payload, tuple) and len(payload) == 2 and payload[1] == 200:
            body = payload[0].get_json(silent=True) or {}
            body["follow_supported"] = True
            body["follow_max_readers"] = _FOLLOW_READERS
            return jsonify(body), 200
        return payload

    @routes.post("")
    def start():
        try:
            body = _read_start_body()
            payload = app.json.loads(body, object_pairs_hook=_unique_object) if request.is_json else None
        except _CaptureError as e:
            return _error(e.status, e.code, e.message)
        except (ValueError, RecursionError):
            payload = None
        if not _valid_start(payload):
            return _error(400, "invalid_request", "Invalid profiler capture request")
        # Preserve the original point pilot's HTTP status. Core resolves all preset names.
        return forward("captures/start", payload, success=202 if payload["preset"] == "point-getrusage" else 200)

    @routes.route("/<capture_id>", methods=["GET", "DELETE"])
    def detail(capture_id):
        if _CAPTURE_ID.fullmatch(capture_id) is None:
            return _error(400, "invalid_request", "Invalid capture_id")
        method = "captures/stop" if request.method == "DELETE" else "captures/get"
        return forward(method, {"capture_id": capture_id})

    @routes.get("/<capture_id>/records")
    def records(capture_id):
        try:
            params = _record_params(capture_id)
        except _CaptureError as e:
            return _error(e.status, e.code, e.message)
        return forward("captures/records", params)

    @routes.get("/<capture_id>/stream")
    def stream(capture_id):
        if request.method != "GET":  # Flask adds HEAD to GET routes.
            return _error(405, "method_not_allowed", "Use GET to follow a capture")
        try:
            params = _record_params(capture_id)
        except _CaptureError as e:
            return _error(e.status, e.code, e.message)
        conn = follow_socket()
        if conn is None:
            return _error(503, "stream_unavailable", "Capture follow requires the supported Trigger worker")
        if not readers.acquire(blocking=False):
            return _error(429, "follow_quota", "Too many capture follow readers")

        cursor = int(params["after_seq"])
        expires = monotonic() + _FOLLOW_LIFETIME_SECONDS
        saved_timeout = conn.gettimeout()
        transferred = False
        closed = False

        def finish():
            nonlocal closed
            if closed:
                return
            closed = True
            try:
                conn.settimeout(saved_timeout)
            except OSError:
                pass  # The worker may already have closed the connection.
            finally:
                readers.release()  # This does not change anything in Core.

        def page(after):
            now = monotonic()
            if now >= expires:
                raise _CaptureError(504, "follow_deadline", "Capture follow time limit reached")
            return call("captures/records", {"capture_id": capture_id, "after_seq": str(after)},
                        deadline=min(expires, now + _FOLLOW_RPC_SECONDS))

        def line(kind, **fields):
            payload = {"type": kind, "capture_id": capture_id, **fields}
            return (json.dumps(payload, separators=(",", ":"), allow_nan=False) + "\n").encode("ascii")

        def frames(current, first, position, last):
            heartbeat_at = monotonic() + _FOLLOW_HEARTBEAT_SECONDS
            yield first
            try:
                while True:
                    for record in current["records"]:
                        if monotonic() >= expires:
                            raise _CaptureError(504, "follow_deadline", "Capture follow time limit reached")
                        yield line("record", record=record)
                        position += 1
                    if not current["more"]:
                        if current["capture"]["phase"] == "ended":
                            yield line("end", capture=current["capture"])
                            return
                        now = monotonic()
                        if heartbeat_at <= now < expires:
                            yield line("heartbeat")
                            heartbeat_at = monotonic() + _FOLLOW_HEARTBEAT_SECONDS
                        delay = min(_FOLLOW_POLL_SECONDS, expires - monotonic())
                        if delay > 0:
                            sleep(delay)
                    current = page(position)
                    identity, size = _check_follow_page(current, capture_id, position)
                    if identity != target or size < last:
                        raise ValueError("capture log changed")
                    last = size
            except _CaptureError as e:
                yield line("error", code=e.code)
            except (ValueError, TypeError, RecursionError):
                logger.warning("Invalid Core capture log during follow")
                yield line("error", code="rpc_unavailable")

        try:
            initial = page(cursor)
            target, last = _check_follow_page(initial, capture_id, cursor)
            first = line("meta", version=1, after_seq=str(cursor), capture=initial["capture"])
            # Bound Gunicorn's actual sendall, not just iteration over records.
            conn.settimeout(_FOLLOW_WRITE_SECONDS)
            response = Response(frames(initial, first, cursor, last), mimetype="application/x-ndjson",
                                headers={"Cache-Control": "no-store, no-transform", "X-Accel-Buffering": "no"})
            response.call_on_close(finish)
            transferred = True
            return response
        except _CaptureError as e:
            return _error(e.status, e.code, e.message)
        except (ValueError, TypeError, RecursionError):
            logger.warning("Invalid Core capture log at follow open")
            return _error(503, "rpc_unavailable", "Point capture RPC is unavailable")
        except OSError:
            return _error(503, "stream_unavailable", "Could not open capture follow stream")
        finally:
            if not transferred:
                finish()

    app.register_blueprint(routes)
