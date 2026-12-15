"""Actual Gunicorn gthread + TCP backpressure, using a controllable Core peer."""
import http.client
import json
import os
import select
import socket
import socketserver
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from test_profile_stream import AUTH, frame, profile


class _CorePeer(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True

    def __init__(self, fixture_dir):
        super().__init__(str(fixture_dir / "core.sock"), _RpcHandler)
        self.directory = fixture_dir / "profile"
        self.directory.mkdir(mode=0o700)
        self.streams = {}
        self.close_requests = set()
        self.lock = threading.Lock()
        self.shutdown_writers = threading.Event()
        self.bulk_bytes = 0

    def rpc(self, method, params):
        if method == "jobs/get":
            return {"JobID": params["JobID"], "status": "ok"}
        if method == "joblens/capabilities":
            return {"status": "ok", "profile_stream_version": 1}
        if method == "streams/open":
            with self.lock:
                stream_id = f"gunicorn-{len(self.streams) + 1}"
                fifo = self.directory / (stream_id + ".fifo")
                os.mkfifo(fifo, 0o600)
                st = fifo.stat()
                self.streams[stream_id] = (fifo, params)
            return {"status": "ok", "stream_id": stream_id, "basename": fifo.name,
                    "device": str(st.st_dev), "inode": str(st.st_ino)}
        stream_id = params["stream_id"]
        fifo, target = self.streams[stream_id]
        if method == "streams/activate":
            fd = os.open(fifo, os.O_NONBLOCK | os.O_WRONLY)
            fifo.unlink()
            meta = frame({"type": "meta", "stream_id": stream_id, "version": 1, **target})
            os.write(fd, meta)
            threading.Thread(target=self.produce, args=(fd, stream_id, target["format"]), daemon=True).start()
        elif method == "streams/close":
            with self.lock:
                self.close_requests.add(stream_id)
        else:
            raise AssertionError(method)
        return {"status": "ok"}

    def produce(self, fd, stream_id, fmt):
        try:
            sequence = 0
            while not self.shutdown_writers.is_set():
                if fmt == "framed":
                    sequence += 1
                    wire = frame({**profile(stream_id, "fixture"), "sequence": sequence}, b"\0" * 65536)
                else:
                    if self.shutdown_writers.wait(0.1):
                        return
                    wire = frame({"type": "heartbeat", "stream_id": stream_id})
                remaining = memoryview(wire)
                while remaining and not self.shutdown_writers.is_set():
                    if not select.select([], [fd], [], 0.05)[1]:
                        continue
                    try:
                        amount = os.write(fd, remaining)
                    except BlockingIOError:
                        continue
                    if fmt == "framed":
                        self.bulk_bytes += amount
                    remaining = remaining[amount:]
        except BrokenPipeError:
            # A closed Trigger read end makes the producer stop independently.
            pass
        finally:
            os.close(fd)


class _RpcHandler(socketserver.StreamRequestHandler):
    def handle(self):
        raw = self.rfile.read()
        if not raw:  # startup connect/close probe
            return
        request = json.loads(raw)
        self.wfile.write(json.dumps(self.server.rpc(request["method"], request["params"])).encode())


def _wait(predicate, seconds):
    deadline = time.monotonic() + seconds
    while not predicate():
        assert time.monotonic() < deadline, "did not observe expected state before deadline"
        time.sleep(0.02)


def _request(port, path):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        conn.request("GET", path, headers=AUTH)
        return conn, conn.getresponse()
    except BaseException:
        conn.close()
        raise


def _path(job_id, fmt):
    return f"/joblens/v2/jobs/{job_id}/profile/stream?execution_id=exec-A&collector_name=profile&format={fmt}"


def test_real_gunicorn_reclaims_nonreading_socket_without_blocking_controls(tmp_path):
    fixture_dir = tmp_path
    root = Path(__file__).resolve().parents[2]
    config = fixture_dir / "trigger.yaml"
    config.write_text("profile_stream:\n  enabled: true\n", encoding="utf-8")
    stub = fixture_dir / "fixture_wsgi.py"
    stub.write_text(
        "import os\n"
        "from flask import Flask\n"
        "from trigger.api.routes import register_routes\n"
        "from trigger.core.rpc_client import RPCClient\n"
        "app = Flask(__name__)\n"
        "app.config.update(JOBLENS_PROFILE_STREAM_ENABLED=True, JOBLENS_PROFILE_STREAM_DIR=os.environ['FIXTURE_FIFO'])\n"
        "register_routes(app, RPCClient(os.environ['FIXTURE_RPC']), None, None, None)\n",
        encoding="utf-8",
    )
    with _CorePeer(fixture_dir) as core, socket.socket() as listener, (fixture_dir / "gunicorn.log").open("w+") as log:
        core_thread = threading.Thread(target=core.serve_forever, daemon=True)
        core_thread.start()
        listener.bind(("127.0.0.1", 0))
        listener.listen(16)
        port = listener.getsockname()[1]
        env = {**os.environ, "PYTHONPATH": f"{fixture_dir}:{root}", "JOBLENS_TRIGGER_CONFIG_PATH": str(config),
               "JOBLENS_TRIGGER_AUTH": "on", "JOBLENS_TRIGGER_TOKEN": AUTH["X-JobLens-Token"],
               "FIXTURE_FIFO": str(core.directory), "FIXTURE_RPC": str(core.server_address)}
        proc = subprocess.Popen(
            [sys.executable, "-m", "gunicorn", "-c", str(root / "trigger/gunicorn.conf.py"),
             "--bind", f"fd://{listener.fileno()}", "fixture_wsgi:app"],
            pass_fds=(listener.fileno(),), cwd=root, env=env, stdout=log, stderr=log,
        )
        clients = []
        try:
            conn, reply = _request(port, "/joblens/v2/capabilities?include_profile_stream=true")
            with reply:
                assert json.load(reply)["profile_stream_ready"] is True
            conn.close()

            # This socket never reads even the response headers. Core keeps
            # writing valid frames until Trigger drops the read end. If only
            # the generator were timed, this worker could hang in sendall.
            slow = socket.socket()
            clients.append(slow)
            slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            slow.settimeout(2)
            slow.connect(("127.0.0.1", port))
            slow.sendall((f"GET {_path(42, 'framed')} HTTP/1.1\r\nHost: localhost\r\n"
                          f"X-JobLens-Token: {AUTH['X-JobLens-Token']}\r\n\r\n").encode())
            _wait(lambda: core.bulk_bytes >= 65536, 2)
            started = time.monotonic()

            for job_id in (43, 44, 45):
                conn, reply = _request(port, _path(job_id, "ndjson"))
                clients.append(conn)
                assert reply.status == 200
                assert json.loads(reply.readline())["JobID"] == str(job_id)

            conn, reply = _request(port, _path(46, "ndjson"))
            with reply:
                assert (reply.status, json.load(reply)["code"]) == (429, "profile_quota_exceeded")
            conn.close()
            assert len(core.streams) == 4, "quota must reject before reserving another FIFO"

            def control(job_id):
                conn, reply = _request(port, f"/joblens/v2/jobs/{job_id}")
                try:
                    assert reply.status == 200
                    assert json.load(reply)["JobID"] == str(job_id)
                finally:
                    conn.close()

            with ThreadPoolExecutor(4) as pool:
                list(pool.map(control, range(100, 108)))
            assert "gunicorn-1" not in core.close_requests
            _wait(lambda: "gunicorn-1" in core.close_requests, 6)
            assert time.monotonic() - started < 6
            gunicorn_log = fixture_dir / "gunicorn.log"
            def send_timed_out():
                contents = gunicorn_log.read_text()
                return "sock.sendall(chunk)" in contents and (
                    "TimeoutError: timed out" in contents or "socket.timeout: timed out" in contents
                )

            _wait(send_timed_out, 1)
            assert core.close_requests == {"gunicorn-1"}

            conn, reply = _request(port, _path(42, "ndjson"))
            clients.append(conn)
            assert reply.status == 200
            assert json.loads(reply.readline())["stream_id"] == "gunicorn-5"
            for conn in clients:
                conn.close()
            _wait(lambda: len(core.close_requests) == 5, 3)
            assert not list(core.directory.iterdir())
        finally:
            for conn in clients:
                conn.close()
            core.shutdown_writers.set()
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=2)
            core.shutdown()
            core_thread.join(timeout=2)
