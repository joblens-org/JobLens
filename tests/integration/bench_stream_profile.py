#!/usr/bin/env python3
"""Local, unprivileged, synthetic Core FIFO benchmark. Writes raw pairs and verdict.

Run via JOBLENS_STREAM_BENCH_DIR=/absolute/results bash run_collection_rpc_test.sh build.
The default is strict production capacity. JOBLENS_STREAM_BENCH_PIPE_BYTES=4096
is useful for reproduction where resizing is denied, but isn't 512 KiB evidence.
"""
import fcntl
import json
import math
import os
from pathlib import Path
import select
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

ROLES = {"small": 4096, "medium": 256 * 1024, "large": 1024 * 1024, "fourth": 4096}
COUNT = 24


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def until(read, seconds=7):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        result = read()
        if result:
            return result
        time.sleep(0.005)
    raise RuntimeError("deadline waiting for benchmark state")


def rpc(path, method, params=None):
    with socket.socket(socket.AF_UNIX) as peer:
        peer.settimeout(2)
        peer.connect(path)
        peer.sendall(json.dumps({"method": method, "params": params or {}}).encode())
        with peer.makefile("rb") as wire:
            return json.load(wire)


def exact(fd, count, deadline):
    data = bytearray()
    while len(data) < count:
        remaining = deadline - time.monotonic()
        require(remaining > 0 and select.select([fd], [], [], remaining)[0], "FIFO read timeout")
        part = os.read(fd, count - len(data))
        require(part, "EOF without complete frame")
        data.extend(part)
    return data


def frame(fd, stream_id, deadline):
    header, size = struct.unpack("!II", exact(fd, 8, deadline))
    require(0 < header <= 16384 and size <= 4 * 1024 * 1024, "invalid frame lengths")
    meta = json.loads(exact(fd, header, deadline))
    require(meta["stream_id"] == stream_id, "cross-stream record")
    require(meta["type"] == "profile" or size == 0, "control frame has data")
    return meta, exact(fd, size, deadline)


def percentile(samples, p):
    return sorted(samples)[math.ceil(len(samples) * p) - 1] if samples else None


def trial(driver, capacity, mode, roles):
    mux = mode.startswith("mux")
    slow = mode.endswith("slow")
    collectors = ["mux"] if mux else roles
    with tempfile.TemporaryDirectory(prefix="jl-bench-") as work:
        proc = subprocess.Popen([driver, work, str(capacity), mode], stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, text=True)
        leases = {}
        try:
            require(select.select([proc.stdout], [], [], 5)[0] and proc.stdout.readline().strip() == "ready",
                    "fixture failed to start")
            path = work + "/rpc"
            call = lambda method, params=None: rpc(path, method, params)
            execution = call("jobs/get", {"JobID": "42", "include_stream_identity": True})["execution_id"]

            def reserve(name, fmt="framed"):
                return call("streams/open", {"JobID": "42", "execution_id": execution,
                                             "collector_name": name, "format": fmt})

            def activate(name):
                deadline = time.monotonic() + 5
                lease = reserve(name)
                require(lease.get("status") == "ok", f"{name}: {lease}")
                root = os.open(work + "/profile", os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
                try:
                    require("/" not in lease["basename"], "non-basename FIFO")
                    fd = os.open(lease["basename"], os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC,
                                 dir_fd=root)
                    leases[name] = (lease["stream_id"], fd)
                finally:
                    os.close(root)
                st = os.fstat(fd)
                require(st.st_dev == int(lease["device"]) and st.st_ino == int(lease["inode"]), "wrong inode")
                answer = call("streams/activate", {"stream_id": lease["stream_id"]})
                require(answer.get("status") == "ok", f"{name}: {answer}")
                require(fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ) == capacity, "incorrect measured capacity")
                meta, _ = frame(fd, lease["stream_id"], deadline)
                require((meta["type"], meta["version"], meta["JobID"], meta["execution_id"],
                         meta["collector_name"], meta["format"]) == ("meta", 1, "42", execution, name, "framed"),
                        "wrong meta")
                return lease["stream_id"], fd

            baseline_fds = len(os.listdir(f"/proc/{proc.pid}/fd"))
            handshake_start = time.monotonic_ns()
            for name in collectors:
                activate(name)
            handshake_ms = (time.monotonic_ns() - handshake_start) / 1e6
            fd_peak = len(os.listdir(f"/proc/{proc.pid}/fd"))
            rejection = None
            if len(collectors) == 4:
                rejection = reserve("optional", "ndjson").get("code")
                require(rejection == "profile_quota_exceeded", "fifth FIFO lease was accepted")
            start = call("bench/metrics")
            stop = threading.Event()
            calls = []
            start_at = time.monotonic()
            paused = "mux" if mux else "large"

            def read(name):
                stream_id, fd = leases[name]
                expected = roles if mux else [name]
                clock = time.thread_time_ns()
                rows = {k: [] for k in expected}
                order = []
                for sequence in range(1, COUNT * len(expected) + 1):
                    meta, data = frame(fd, stream_id, start_at + 6)
                    received = time.monotonic_ns()
                    role = meta["channel"]
                    sample = len(rows[role])
                    require(meta["type"] == "profile" and meta["sequence"] == sequence and
                            meta["payload_format"] == "bench-bytes", "invalid sequence/format")
                    require(meta["record_id"].split(":")[1] == str(sample), "changed order or replay")
                    require(data == bytes([sample]) * ROLES[role], f"{role}: lost or changed bytes")
                    begin, end = int(meta["observed_begin_ns"]), int(meta["observed_end_ns"])
                    require(begin == end <= received, "wrong monotonic observation")
                    rows[role].append((received - end) / 1e6)
                    order.append(role)
                if mux:
                    require(order == roles * COUNT, "mux reordered records")
                return rows, (time.thread_time_ns() - clock) / 1e6

            def probe():
                while not stop.wait(0.003):
                    stamp = time.monotonic_ns()
                    value = call("joblens/capabilities", {"include_profile_stream": True})
                    require(value.get("profile_stream_version") == 1, "failed control RPC during load")
                    calls.append((time.monotonic_ns() - stamp) / 1e6)

            with ThreadPoolExecutor(max_workers=6) as pool:
                readers = [pool.submit(read, name) for name in collectors if not slow or name != paused]
                probe_done = pool.submit(probe)
                try:
                    require(call("bench/run", {"roles": roles, "mux": mux, "count": COUNT})["started"], "no schedule")
                    steady = until(lambda: (m if (m := call("bench/metrics"))["done"] and
                                            len(m["persisted"]) >= COUNT else None))
                    times = {}
                    reader_cpu = 0.0
                    for future in readers:
                        rows, cpu = future.result(timeout=7)
                        times.update(rows)
                        reader_cpu += cpu
                    end = call("bench/metrics")
                finally:
                    stop.set()
                    probe_done.result(timeout=3)
            require(steady["persisted"] == list(range(COUNT)), "persistent samples differ")
            stream = end.get("stream", {})
            require(end["built_optional"] == 0, "payload constructed without demand")
            if not collectors:
                require(not any(stream.get(field) for field in ("data_fds", "wakeups", "accepted", "wake_fd")),
                        "idle stream created FD, queued, or woke pump")

            recovery_ms = None
            if slow:
                expected = len(collectors) - 1
                reaped = until(lambda: (m if (m := call("bench/metrics")["stream"])["subscriptions"] == expected else None))
                recovery_ms = (time.monotonic() - start_at) * 1000
                require(recovery_ms <= 10000 and reaped["pending_records"] == 0, "slow FIFO did not recover in time")
            for stream_id, fd in leases.values():
                answer = call("streams/close", {"stream_id": stream_id})
                require(answer.get("status") == "ok", "close after benchmark")
                os.close(fd)
            leases.clear()
            if stream:
                until(lambda: call("bench/metrics")["stream"]["subscriptions"] == 0)

            kill_ms = None
            if len(collectors) == 4:
                # Reconnect after explicit close; let a separate reader own
                # the only read FD, kill it, and check kernel-driven cleanup.
                _, fd = activate("small")
                with subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], pass_fds=(fd,)) as client:
                    os.close(fd)
                    leases.clear()
                    stamp = time.monotonic_ns()
                    client.kill()
                    client.wait(timeout=2)
                    final = until(lambda: (m if not (m := call("bench/metrics")["stream"])["subscriptions"] else None))
                    kill_ms = (time.monotonic_ns() - stamp) / 1e6
                    require(final["pipe_bytes"] == 0 and final["pending_bytes"] == 0 and kill_ms <= 10000, "reader kill leaked resources")
            peak_rss = next(line.split()[1] for line in Path(f"/proc/{proc.pid}/status").read_text().splitlines()
                            if line.startswith("VmHWM:"))
            final_fds = len(os.listdir(f"/proc/{proc.pid}/fd"))
            require(final_fds <= baseline_fds + bool(collectors), "retained FD beyond idle wake descriptor")
            return {"core_cpu_ms": (end["cpu_ns"] - start["cpu_ns"]) / 1e6, "reader_cpu_ms": reader_cpu,
                    "handshake_ms": handshake_ms, "core_peak_rss_kib": int(peak_rss), "core_fds": fd_peak,
                    "core_fd_final": final_fds, "core_fd_headroom": start["fd_limit"] - fd_peak,
                    "reader_fds": len(collectors), "reader_fd_headroom": os.sysconf("SC_OPEN_MAX") - len(os.listdir("/proc/self/fd")),
                    "pipe_bytes": start.get("stream", {}).get("pipe_bytes", 0), "queue_peak": stream.get("peak_pending_bytes", 0),
                    "rpc_p95": percentile(calls, .95), "rpc_count": len(calls), "slow_recovery_ms": recovery_ms,
                    "kill_recovery_ms": kill_ms, "rejection": rejection, "persisted": len(steady["persisted"]),
                    "received": {k: len(v) for k, v in times.items()}, "lost": {k: COUNT - len(times.get(k, [])) for k in roles},
                    "received_bytes": sum(len(v) * ROLES[k] for k, v in times.items()),
                    "small_p99": percentile(times.get("small", []), .99),
                    "data_first_ms": {k: v[0] for k, v in times.items()}, "data_p99_ms": {k: percentile(v, .99) for k, v in times.items()}}
        finally:
            for _, fd in leases.values():
                os.close(fd)
            proc.stdin.close()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            require(proc.returncode == 0, "benchmark Core did not shut down cleanly")


def main():
    driver, output = sys.argv[1:]
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    capacity = int(os.environ.get("JOBLENS_STREAM_BENCH_PIPE_BYTES", 524288))
    pairs = int(os.environ.get("JOBLENS_STREAM_BENCH_PAIRS", 12))
    three = list(ROLES)[:3]
    cases = [("zero", ("off", []), ("on", [])),
             ("layout", ("split", three), ("mux", three)),
             ("slow-split", ("split", three), ("split-slow", three)),
             ("slow-mux", ("mux", three), ("mux-slow", three)),
             ("scale-1-to-2", ("split", three[:1]), ("split", three[:2])),
             ("scale-2-to-4", ("split", three[:2]), ("split", list(ROLES)))]
    summary = {}
    with (output / "rounds.jsonl").open("x") as log:
        # Fail explicitly before collecting pairs if the host cannot resize.
        trial(driver, capacity, "split", ["medium"])
        for name, a, b in cases:
            rows = []
            for i in range(pairs):
                order = [("a", a), ("b", b)] if i % 2 == 0 else [("b", b), ("a", a)]
                row = {"case": name, "pair": i + 1, "order": ''.join(key for key, _ in order), "pipe_capacity": capacity}
                for key, (mode, roles) in order:
                    row[key] = trial(driver, capacity, mode, roles)
                log.write(json.dumps(row) + "\n")
                log.flush()
                rows.append(row)
            stats = {}
            for key in ("a", "b"):
                for metric in ("core_cpu_ms", "reader_cpu_ms", "core_peak_rss_kib", "rpc_p95", "small_p99",
                               "slow_recovery_ms", "kill_recovery_ms", "queue_peak"):
                    values = [row[key][metric] for row in rows if row[key][metric] is not None]
                    stats[f"{key}_{metric}"] = statistics.median(values) if values else None
            if name == "slow-split":
                for metric, cap in (("small_p99", 5), ("rpc_p95", 10)):
                    deltas = [row["b"][metric] - row["a"][metric] for row in rows]
                    stats[f"median_delta_{metric}"] = statistics.median(deltas)
                    stats[f"max_delta_{metric}"] = max(deltas)
                    stats[f"within_{metric}"] = max(deltas) <= cap
            summary[name] = stats
            print(name, json.dumps(stats), flush=True)
    (output / "summary.json").write_text(json.dumps({"pairs": pairs, "capacity": capacity, "results": summary}, indent=2) + "\n")
    require(all(summary["slow-split"][f"within_{metric}"] for metric in ("small_p99", "rpc_p95")), "slow-reader latency gate exceeded")


if __name__ == "__main__":
    main()
