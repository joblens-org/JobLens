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
    child = os.fork()
    if child == 0:
        value = 0
        while time.monotonic() < deadline:
            value = (value * 1664525 + 1013904223) & 0xffffffff
        os._exit(0)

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
    os.waitpid(child, 0)


if __name__ == "__main__":
    main()
