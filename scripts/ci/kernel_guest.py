#!/usr/bin/env python3
"""Run selected kernel fixtures inside the disposable EL9 guest."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gate_catalog import load_catalog


def main(root, selected, output):
    catalog = load_catalog(root / "tests/gate/catalog.yaml", root)
    rows = {row["id"]: row for row in catalog["checks"] if row["kind"] == "kernel_runner"}
    identifiers = json.loads(selected.read_text())
    if (not isinstance(identifiers, list) or not identifiers or len(set(identifiers)) != len(identifiers)
            or any(identifier not in rows for identifier in identifiers)):
        raise ValueError("invalid selected kernel checks")
    needs_build = any(rows[identifier].get("needs_build", True) for identifier in identifiers)
    build = None
    if needs_build:
        build = Path(tempfile.mkdtemp(prefix="jlg-kernel-", dir="/var/tmp"))
        subprocess.run(["cmake", "--preset", "rpm-system-deps", "-B", str(build)], cwd=root, check=True)
        subprocess.run(["cmake", "--build", str(build), "--parallel", "2"], cwd=root, check=True)
    if any(rows[identifier]["capability"] == "user_netns" for identifier in identifiers):
        if os.geteuid() == 0:
            raise ValueError("user_netns must run without root")
        subprocess.run(["unshare", "--user", "--map-root-user", "--net", "true"], check=True)
    results = {}
    tool_root = Path(tempfile.mkdtemp(prefix="jlg-tools-", dir="/tmp"))
    source = Path(__file__).resolve().parents[2] / "tests/integration/gate_timeout.c"
    subprocess.run(["cc", "-std=c99", "-Wall", "-Werror", str(source), "-o", str(tool_root / "timeout")], check=True)
    # sudo must be able to traverse this directory, but cannot choose a new tool.
    tool_root.chmod(0o755)
    for identifier in identifiers:
        row = rows[identifier]
        handshake = tool_root / (identifier + ".events")
        handshake.touch(mode=0o666)
        handshake.chmod(0o666)
        env = dict(os.environ, SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0",
                   PATH=str(tool_root) + os.pathsep + os.environ["PATH"], JOBLENS_KERNEL_HANDSHAKE=str(handshake))
        command = ["bash", str(root / row["target"])]
        if row.get("needs_build", True):
            command.append(str(build))
        if row["capability"] == "bpf":
            command = ["sudo", "-n", "env", "SKIP_BUILD=1", "JOBLENS_SYSCALL_TRACE=0",
                       "PATH=" + env["PATH"], "JOBLENS_KERNEL_HANDSHAKE=" + str(handshake), *command]
        elif row["capability"] == "user_netns":
            if os.geteuid() == 0:
                raise ValueError("user_netns must run without root")
            env["JOBLENS_REQUIRE_NETNS"] = "1"
        else:
            raise ValueError("unsupported kernel capability")
        started = time.monotonic()
        try:
            result = subprocess.run(command, cwd=root, env=env, check=False, timeout=1800).returncode
        except subprocess.TimeoutExpired:
            result = 124
        events = handshake.read_text().splitlines()
        if result == 0 and (not events or len(events) % 2 or
                            any(events[i:i + 2] != ["start", "finish 0"] for i in range(0, len(events), 2))):
            result = 125
        results[identifier] = result
        print(f"KERNEL {identifier} capability={row['capability']} needs_build={row.get('needs_build', True)} "
              f"exit={result} test_processes={len(events) // 2} seconds={time.monotonic() - started:.3f}", flush=True)
    output.write_text(json.dumps(results, indent=2) + "\n")
    shutil.rmtree(tool_root)
    if any(result != 0 for result in results.values()):
        raise ValueError("kernel check failed")


if __name__ == "__main__":
    try:
        main(Path(sys.argv[1]).resolve(), Path(sys.argv[2]), Path(sys.argv[3]))
    except (IndexError, ValueError, OSError, subprocess.CalledProcessError) as error:
        print(f"kernel guest: {error}", file=sys.stderr)
        sys.exit(1)
