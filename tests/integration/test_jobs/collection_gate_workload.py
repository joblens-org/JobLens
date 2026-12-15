#!/usr/bin/env python3
"""Publish our own process identities; one child consumes CPU until exit."""

import json
import os
import signal
import sys
import time
from pathlib import Path


def identity(pid: int) -> dict:
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    return {"pid": pid, "start_ticks": int(fields[19])}


def main() -> None:
    output = Path(sys.argv[1])
    duration = int(sys.argv[2])
    deadline = time.monotonic() + duration
    finish = output.with_name(output.name + ".finish")
    done = output.with_name(output.name + ".done")
    read_fd, write_fd = os.pipe()
    child = os.fork()
    if child == 0:
        os.close(write_fd)
        os.set_blocking(read_fd, False)
        value = 0
        while True:
            value = (value * 1664525 + 1013904223) & 0xffffffff
            if value % 8192 == 0:
                try:
                    if os.read(read_fd, 1) == b"1":
                        os._exit(0)
                except BlockingIOError:
                    pass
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
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(json.dumps(data), encoding="utf-8")
    temporary.replace(output)
    while not finish.is_file():
        if time.monotonic() >= deadline:
            os.kill(child, signal.SIGTERM)
            os.waitpid(child, 0)
            raise SystemExit("workload safety deadline exceeded before release")
        time.sleep(0.1)
    os.write(write_fd, b"1")
    os.close(write_fd)
    _, status = os.waitpid(child, 0)
    if not os.WIFEXITED(status) or os.WEXITSTATUS(status) != 0:
        raise SystemExit("CPU child did not exit successfully")
    temporary = done.with_name(done.name + ".tmp")
    temporary.write_text(json.dumps({"result": "success", "reason": "released", "parent": data["parent"],
                                     "worker": data["worker"]}),
                         encoding="utf-8")
    temporary.replace(done)


if __name__ == "__main__":
    main()
