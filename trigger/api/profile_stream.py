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
"""Node-side reader for the Core v1 profile FIFO protocol."""

import json
import logging
import math
import os
import re
import select
import socket
import stat
import struct
import time
from threading import BoundedSemaphore

from flask import Response, jsonify, request

from trigger.api.auth import protected_routes_enabled
from trigger.core.rpc_client import RPCDeadlineExceeded, RPCError

logger = logging.getLogger(__name__)

DEFAULT_DIRECTORY = "/run/JobLens/profile"
HANDSHAKE_SECONDS = 5.0
FRAME_SECONDS = 7.0
WRITE_SECONDS = 2.0
CLOSE_SECONDS = 0.5
MAX_METADATA = 16 * 1024
MAX_PAYLOAD = {"ndjson": 256 * 1024, "framed": 4 * 1024 * 1024}
CHUNK = 64 * 1024
_HEADER = struct.Struct("!II")
_UINT = re.compile(r"(?:0|[1-9][0-9]{0,19})\Z")
_STREAM_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_CORE_ERROR_HTTP = {
    "invalid_request": 400,
    "not_found": 404,
    "execution_mismatch": 409,
    "execution_unverified": 409,
    "stream_busy": 409,
    "stream_route_unconfigured": 409,
    "stream_expired": 409,
    "profile_quota_exceeded": 429,
    "profile_capacity_unavailable": 503,
    "reader_not_ready": 503,
    "stream_unavailable": 503,
}


class _StreamError(RuntimeError):
    def __init__(self, status, code):
        super().__init__(code)
        self.status = status
        self.code = code


class _InvalidFrame(ValueError):
    pass


def _uint(value):
    return isinstance(value, str) and _UINT.fullmatch(value) and int(value) <= 2**64 - 1


def _identifier(value):
    return isinstance(value, str) and value.isprintable() and len(value.encode("utf-8")) <= 256


def _request_target(job_id):
    args = request.args
    if set(args) != {"execution_id", "collector_name", "format"} or any(
        len(values) != 1 for _, values in args.lists()
    ):
        raise _StreamError(400, "invalid_request")
    if not _uint(job_id) or job_id == "0" or not _identifier(args["execution_id"]) or not _identifier(args["collector_name"]):
        raise _StreamError(400, "invalid_request")
    if args["format"] not in MAX_PAYLOAD:
        raise _StreamError(400, "invalid_request")
    return {"JobID": job_id, **args.to_dict()}


def _http_socket(app):
    environ = request.environ
    conn = environ.get("gunicorn.socket")
    if (app.config.get("JOBLENS_PROFILE_STREAM_ENABLED") is True
            and app.config.get("JOBLENS_PROFILE_STREAM_WORKER") is True
            and protected_routes_enabled()
            and environ.get("wsgi.multithread") is True
            and environ.get("wsgi.multiprocess") is False
            and isinstance(conn, socket.socket)):
        return conn
    return None


def profile_stream_ready(app, protocol_version):
    return type(protocol_version) is int and protocol_version == 1 and _http_socket(app) is not None


def _open_fifo(directory, reservation, stream_id):
    # Only Core supplies the basename and the dev/inode pair; a caller can
    # supply neither a filesystem path nor a descriptor. The writer itself
    # is also required to use a private, same-UID directory and FIFO.
    basename = reservation.get("basename")
    device = reservation.get("device")
    inode = reservation.get("inode")
    if basename != stream_id + ".fifo" or not _uint(device) or not _uint(inode):
        raise _StreamError(503, "stream_unavailable")
    dirfd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        info = os.fstat(dirfd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise _StreamError(503, "stream_unavailable")
        fd = os.open(basename, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=dirfd)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISFIFO(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o600
                    or (info.st_dev, info.st_ino) != (int(device), int(inode))):
                raise _StreamError(503, "stream_unavailable")
        except BaseException:
            os.close(fd)
            raise
        return fd
    finally:
        os.close(dirfd)


def _reject_constant(value):
    raise _InvalidFrame(f"non-JSON number {value}")


def _decode(data):
    try:
        return json.loads(data.decode("utf-8"), parse_constant=_reject_constant)
    except (ValueError, RecursionError) as e:
        raise _InvalidFrame("invalid frame JSON") from e


class _Subscription:
    """Owns the FIFO read end and reservation until response close or failure."""

    def __init__(self, rpc_call, target, release_slot):
        self.rpc_call = rpc_call
        self.target = target
        self.stream_id = None
        self.fd = None
        self.release_slot = release_slot
        self.closed = False
        self.poller = select.poll()

    def _command(self, method, params, deadline):
        try:
            result = self.rpc_call(method, params, deadline=deadline)
        except RPCDeadlineExceeded as e:
            raise _StreamError(504, "stream_handshake_timeout") from e
        except RPCError as e:
            raise _StreamError(503, "stream_unavailable") from e
        if isinstance(result, dict):
            if result.get("status") == "ok":
                return result
            code = result.get("code")
            if isinstance(code, str) and code in _CORE_ERROR_HTTP:
                raise _StreamError(_CORE_ERROR_HTTP[code], code)
        raise _StreamError(503, "stream_unavailable")

    def _exact(self, size, deadline):
        data = bytearray()
        while len(data) < size:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not self.poller.poll(math.ceil(remaining * 1000)):
                raise _StreamError(504, "stream_handshake_timeout")
            try:
                chunk = os.read(self.fd, size - len(data))
            except BlockingIOError:
                continue
            if not chunk:
                raise _InvalidFrame("unexpected end of FIFO")
            data.extend(chunk)
        if time.monotonic() >= deadline:
            raise _StreamError(504, "stream_handshake_timeout")
        return bytes(data)

    def _read_header(self, deadline):
        header = self._exact(_HEADER.size, deadline)
        info_size, size = _HEADER.unpack(header)
        if not 0 < info_size <= MAX_METADATA or size > MAX_PAYLOAD[self.target["format"]]:
            raise _InvalidFrame("frame exceeds v1 size limits")
        raw_info = self._exact(info_size, deadline)
        info = _decode(raw_info)
        if not isinstance(info, dict) or info.get("stream_id") != self.stream_id:
            raise _InvalidFrame("frame stream_id mismatch")
        return header + raw_info, info, size

    def prepare(self, directory):
        deadline = time.monotonic() + HANDSHAKE_SECONDS
        opened = self._command("streams/open", self.target, deadline)
        stream_id = opened.get("stream_id")
        if not isinstance(stream_id, str) or not _STREAM_ID.fullmatch(stream_id):
            raise _StreamError(503, "stream_unavailable")
        self.stream_id = stream_id
        self.fd = _open_fifo(directory, opened, stream_id)
        self.poller.register(self.fd, select.POLLIN)
        self._command("streams/activate", {"stream_id": stream_id}, deadline)
        raw, info, size = self._read_header(deadline)
        if (info.get("type") != "meta" or type(info.get("version")) is not int or info["version"] != 1
                or size or any(info.get(key) != value for key, value in self.target.items())):
            raise _InvalidFrame("meta does not match the requested target")
        return raw if self.target["format"] == "framed" else _json_line(info)

    def frames(self, first):
        binary = self.target["format"] == "framed"
        try:
            yield first
            while True:
                deadline = time.monotonic() + FRAME_SECONDS
                raw, info, size = self._read_header(deadline)
                kind = info.get("type")
                if kind == "profile":
                    _validate_profile(info, size, binary)
                    if binary:
                        yield raw
                        while size:
                            block = self._exact(min(size, CHUNK), deadline)
                            size -= len(block)
                            yield block
                    else:
                        data = self._exact(size, deadline)
                        _decode(data)
                        if b"\n" in data or b"\r" in data or "data" in info:
                            raise _InvalidFrame("invalid compact JSON profile")
                        # Embed the original JSON without rounding its numbers or
                        # re-encoding the payload, but never emit an incomplete line.
                        yield _json_line(info)[:-2] + b',"data":' + data + b"}\n"
                    continue
                if size or kind not in ("heartbeat", "gap", "end"):
                    raise _InvalidFrame("invalid control frame")
                if kind in ("gap", "end") and not _identifier(info.get("reason")):
                    raise _InvalidFrame("invalid terminal reason")
                if kind == "end" and type(info.get("ok")) is not bool:
                    raise _InvalidFrame("invalid terminal status")
                yield raw if binary else _json_line(info)
                if kind == "end":
                    return
        except (OSError, _InvalidFrame, _StreamError) as e:
            # After headers, interrupt the HTTP response (including its HTTP
            # framing). Do not translate failure into a synthetic `end`.
            logger.warning("Profile stream interrupted: %s", type(e).__name__)
            raise RuntimeError("profile stream interrupted") from None

    def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            if self.fd is not None:
                os.close(self.fd)
            if self.stream_id is not None:
                self._command("streams/close", {"stream_id": self.stream_id}, time.monotonic() + CLOSE_SECONDS)
        except (OSError, _StreamError):
            # Pending TTL and the writer's reader-loss detection are the
            # fallback. There is no blind retry and no effect on collection.
            logger.warning("Profile close could not be confirmed by Core")
        finally:
            self.release_slot()


def _json_line(info):
    try:
        return json.dumps(info, separators=(",", ":"), allow_nan=False).encode("ascii") + b"\n"
    except (ValueError, RecursionError) as e:
        raise _InvalidFrame("invalid metadata JSON") from e


def _validate_profile(info, size, binary):
    start = info.get("observed_begin_ns")
    end = info.get("observed_end_ns")
    fmt = info.get("payload_format")
    sequence = info.get("sequence")
    if (type(sequence) is not int or sequence <= 0
            or not _identifier(info.get("channel")) or not _identifier(info.get("record_id"))
            or not _uint(start) or not _uint(end) or int(start) > int(end)
            or not _identifier(fmt) or (not binary and (not size or fmt != "json"))):
        raise _InvalidFrame("invalid profile metadata")


def _error(status, code):
    return jsonify(code=code, message=code), status


def register_profile_stream(app, core_rpc):
    slots = BoundedSemaphore(4)

    @app.route("/joblens/v2/jobs/<string:job_id>/profile/stream", methods=["GET"])
    def get_profile_stream(job_id):
        if request.method != "GET":  # Flask also routes HEAD to GET handlers.
            return _error(405, "method_not_allowed")
        try:
            target = _request_target(job_id)
        except _StreamError as e:
            return _error(e.status, e.code)
        conn = _http_socket(app)
        if conn is None:
            return _error(503, "stream_unavailable")
        if not slots.acquire(blocking=False):
            return _error(429, "profile_quota_exceeded")
        source = _Subscription(core_rpc, target, slots.release)
        transferred = False
        socket_timeout = conn.gettimeout()

        def finish():
            try:
                source.close()
            finally:
                try:
                    conn.settimeout(socket_timeout)
                except OSError:
                    pass  # Gunicorn may already have closed the connection.

        try:
            first = source.prepare(app.config.get("JOBLENS_PROFILE_STREAM_DIR", DEFAULT_DIRECTORY))
            # Bound the actual Gunicorn send calls, including HTTP headers and
            # the first frame. Restore only after Gunicorn closes the iterable.
            conn.settimeout(WRITE_SECONDS)
            response = Response(
                source.frames(first),
                mimetype="application/octet-stream" if target["format"] == "framed" else "application/x-ndjson",
                headers={"X-JobLens-Stream-Id": source.stream_id, "Cache-Control": "no-store, no-transform",
                         "X-Accel-Buffering": "no"},
            )
            response.call_on_close(finish)
            transferred = True
            return response
        except _StreamError as e:
            return _error(e.status, e.code)
        except _InvalidFrame:
            return _error(502, "invalid_stream_meta")
        except OSError:
            return _error(503, "stream_unavailable")
        finally:
            if not transferred:
                finish()

    @app.route("/joblens/v2/profile/routes", methods=["GET"])
    def get_profile_routes():
        # Read-only capability discovery. It reports configured routes even
        # while the relay switch is off; it never opens a FIFO or a subscription.
        if request.method != "GET":  # Flask also routes HEAD to GET handlers.
            return _error(405, "method_not_allowed")
        try:
            result = core_rpc("streams/routes", {})
        except RPCError:
            return _error(503, "stream_unavailable")
        if not isinstance(result, dict) or result.get("status") != "ok":
            return _error(503, "stream_unavailable")
        response = jsonify(result)
        response.headers["Cache-Control"] = "no-store"
        return response
