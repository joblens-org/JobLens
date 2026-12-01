"""Run one declared core test binary and record its actual completion status."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid


def record(path, event):
    with open(path, "a", encoding="utf-8") as out:
        out.write(json.dumps(event, separators=(",", ":")) + "\n")
        out.flush()


def main():
    path = os.environ["JOBLENS_GATE_TEST_RESULTS"]
    if len(sys.argv) >= 2 and sys.argv[1] == "--optional":
        if len(sys.argv) != 5 or sys.argv[3] != "NOT_RUN" or not sys.argv[2] or not sys.argv[4]:
            raise ValueError("invalid optional test outcome")
        record(path, {"event": "optional", "name": sys.argv[2],
                      "result": sys.argv[3], "reason": sys.argv[4]})
        return 0
    token = uuid.uuid4().hex
    mode = os.environ.get("JOBLENS_GATE_TEST_MODE", "default")
    started = time.monotonic()
    binary_text = sys.argv[2] if len(sys.argv) > 2 else ""
    scope = os.environ.get("JOBLENS_GATE_TEST_SCOPE")
    record(path, {"event": "start", "token": token, "binary": binary_text, "mode": mode,
                  "scope": scope})
    try:
        if len(sys.argv) < 3:
            raise ValueError("expected timeout and test executable")
        seconds = float(sys.argv[1])
        if not 0 < seconds <= 1800:
            raise ValueError("invalid test timeout")
        binary = Path(sys.argv[2]).resolve(strict=True)
        if scope:
            roots = [Path(part).resolve(strict=True) for part in scope.split(os.pathsep)]
            if (not roots or any(not root.is_dir() for root in roots) or
                    not any(binary.is_relative_to(root) and binary != root for root in roots)):
                raise ValueError("test executable is outside this runner's private scope")
        if not binary.is_file():
            raise ValueError("declared test is not a regular file")
        # Controlled core runners compile native test executables. Do not count
        # a shell preparation command, compiler, or echo as a test.
        with binary.open("rb") as source:
            if source.read(4) != b"\x7fELF":
                raise ValueError("declared core test is not a native executable")
        if not os.access(binary, os.X_OK):
            raise ValueError("declared core test is not executable")
        if mode not in {"default", "namespace-race"}:
            raise ValueError("invalid gate test mode")
        if mode == "namespace-race" and sys.argv[3:] != ["--namespace-race"]:
            raise ValueError("namespace race requires the exact test argument")
        record(path, {"event": "resolved", "token": token, "binary": str(binary), "mode": mode,
                      "scope": scope})
        in_netns = os.environ.get("JOBLENS_GATE_USER_NETNS") == "1"
        prefix = ["unshare", "--user", "--map-root-user"] if mode == "namespace-race" or in_netns else []
        process = subprocess.run(["timeout", sys.argv[1], *prefix, str(binary), *sys.argv[3:]], check=False)
        status = process.returncode
    except (OSError, ValueError) as error:
        print(f"core test helper: {error}", file=sys.stderr)
        status = 127
    if status < 0:
        status = 128 - status
    record(path, {"event": "finish", "token": token, "exit_code": status,
                  "duration_seconds": round(time.monotonic() - started, 3)})
    return status


try:
    sys.exit(main())
except (OSError, ValueError, KeyError) as error:
    print(f"core test helper: {error}", file=sys.stderr)
    sys.exit(2)
