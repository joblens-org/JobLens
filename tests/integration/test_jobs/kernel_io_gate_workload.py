#!/usr/bin/env python3
"""Publish a parent/child identity while the child continuously does pread/pwrite."""

import json
import os
import signal
import sys
import time
from pathlib import Path


def identity(pid: int) -> dict[str, int]:
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    return {"pid": pid, "start_ticks": int(fields[19])}


def main() -> None:
    evidence = Path(sys.argv[1])
    duration = int(sys.argv[2])
    path = evidence.with_suffix(".io")
    deadline = time.monotonic() + duration
    finish = evidence.with_name(evidence.name + ".finish")
    start = evidence.with_name(evidence.name + ".io-start")
    # B uses a short bounded probe before becoming idle. Keep these files
    # inside the helper-owned evidence directory so existing cleanup applies.
    probe_stop = evidence.with_name(evidence.name + ".io-stop")
    probe_done = evidence.with_name(evidence.name + ".io-stopped")
    done = evidence.with_name(evidence.name + ".done")
    read_fd, write_fd = os.pipe()
    child = os.fork()
    if child == 0:
        os.close(write_fd)
        os.set_blocking(read_fd, False)
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o600)
        try:
            data = b"J" * 4096
            while not start.is_file():
                if time.monotonic() >= deadline:
                    raise SystemExit("IO start was not requested")
                time.sleep(0.05)
            while True:
                if probe_stop.is_file():
                    probe_done.touch()
                    while True:
                        try:
                            if os.read(read_fd, 1) == b"1":
                                break
                        except BlockingIOError:
                            pass
                        time.sleep(0.05)
                    break
                assert os.pwrite(fd, data, 0) == len(data)
                assert len(os.pread(fd, len(data), 0)) == len(data)
                try:
                    if os.read(read_fd, 1) == b"1":
                        break
                except BlockingIOError:
                    pass
                time.sleep(0.02)
        finally:
            os.close(fd)
            os.close(read_fd)
        os._exit(0)
    os.close(read_fd)

    def stop(signum, frame):
        try:
            os.kill(child, signal.SIGTERM)
        except ProcessLookupError:
            pass
        os.waitpid(child, 0)
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, stop)
    data = {"parent": identity(os.getpid()), "worker": identity(child),
            "slurm_job": os.environ.get("SLURM_JOB_ID"),
            "slurm_step": os.environ.get("SLURM_STEP_ID"),
            "slurm_cluster": os.environ.get("SLURM_CLUSTER_NAME")}
    temporary = evidence.with_name(evidence.name + ".tmp")
    temporary.write_text(json.dumps(data), encoding="utf-8")
    temporary.replace(evidence)
    while not finish.is_file():
        if time.monotonic() >= deadline:
            os.kill(child, signal.SIGTERM)
            os.waitpid(child, 0)
            raise SystemExit("IO workload safety deadline exceeded before release")
        time.sleep(0.1)
    os.write(write_fd, b"1")
    os.close(write_fd)
    _, status = os.waitpid(child, 0)
    if not os.WIFEXITED(status) or os.WEXITSTATUS(status) != 0:
        raise SystemExit("IO child did not exit successfully")
    temporary = done.with_name(done.name + ".tmp")
    temporary.write_text(json.dumps({"result": "success", "reason": "released",
                                     "parent": data["parent"], "worker": data["worker"]}), encoding="utf-8")
    temporary.replace(done)


if __name__ == "__main__":
    main()
