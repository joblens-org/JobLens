#!/usr/bin/env python3
"""Run selected kernel fixtures inside the disposable EL9 guest."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gate_catalog import load_catalog


def test_results(path):
    """Require matched driver start/finish events from temporary test binaries."""
    if not path.is_file():
        return []
    try:
        def unique(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("duplicate result key")
                result[key] = value
            return result
        events = [json.loads(line, object_pairs_hook=unique) for line in path.read_text().splitlines()]
        starts, finishes = {}, {}
        for item in events:
            if not isinstance(item, dict) or not isinstance(item.get("token"), str):
                return []
            token = item["token"]
            if item.get("event") == "start" and token not in starts:
                binary = item.get("binary")
                if (not isinstance(binary, str) or not Path(binary).is_absolute() or
                        not Path(binary).is_relative_to("/tmp") or
                        item.get("mode") not in {"default", "namespace-race"}):
                    return []
                starts[token] = item
            elif item.get("event") == "finish" and token in starts and token not in finishes:
                if type(item.get("exit_code")) is not int:
                    return []
                finishes[token] = item
            else:
                return []
        if not starts or starts.keys() != finishes.keys():
            return []
        return [{"binary": starts[token]["binary"], "mode": starts[token]["mode"],
                 "exit_code": finishes[token]["exit_code"],
                 "duration_seconds": finishes[token].get("duration_seconds")} for token in starts]
    except (ValueError, OSError, TypeError):
        return []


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
    with tempfile.TemporaryDirectory(prefix="jlg-kernel-results-", dir="/tmp") as temporary:
        for identifier in identifiers:
            row = rows[identifier]
            handshake = Path(temporary) / (identifier + ".jsonl")
            env = dict(os.environ, SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0",
                       JOBLENS_GATE_TEST_RESULTS=str(handshake))
            command = ["bash", str(root / row["target"])]
            if row.get("needs_build", True):
                command.append(str(build))
            if row["capability"] == "bpf":
                command = ["sudo", "-n", "env", "SKIP_BUILD=1", "JOBLENS_SYSCALL_TRACE=0",
                           "JOBLENS_GATE_TEST_RESULTS=" + str(handshake), *command]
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
            processes = test_results(handshake)
            if result == 0 and (not processes or any(process["exit_code"] != 0 for process in processes) or
                                (row["capability"] == "user_netns" and
                                 not any(process["mode"] == "namespace-race" for process in processes))):
                result = 125
            results[identifier] = {"exit_code": result, "test_processes": processes}
            print(f"KERNEL {identifier} capability={row['capability']} needs_build={row.get('needs_build', True)} "
                  f"exit={result} test_processes={len(processes)} seconds={time.monotonic() - started:.3f}", flush=True)
    output.write_text(json.dumps(results, indent=2) + "\n")
    if any(result["exit_code"] != 0 for result in results.values()):
        raise ValueError("kernel check failed")


if __name__ == "__main__":
    try:
        main(Path(sys.argv[1]).resolve(), Path(sys.argv[2]), Path(sys.argv[3]))
    except (IndexError, ValueError, OSError, subprocess.CalledProcessError) as error:
        print(f"kernel guest: {error}", file=sys.stderr)
        sys.exit(1)
