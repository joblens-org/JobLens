#!/usr/bin/env python3
"""Transfer guest kernel results explicitly; publish only after VM cleanup."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import posixpath
import stat
import subprocess
import sys


ID = re.compile(r"[a-z0-9]+(?:[.-][a-z0-9]+)*\Z")
GUEST_COMMAND = ("python3 /vagrant/source/scripts/ci/kernel_results.py export "
                 "--path /tmp/joblens-gate-kernel-results.json")


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def validate(plan_path, content):
    plan = json.loads(plan_path.read_text(encoding="utf-8"), object_pairs_hook=unique)
    checks = [row for row in plan["required_checks"] if row["slot"] == "kernel"]
    rows = [row["id"] for row in checks]
    if (not rows or len(set(rows)) != len(rows) or
            any(not isinstance(item, str) or not ID.fullmatch(item) for item in rows) or
            any(row.get("capability") not in {"bpf", "user_netns"} for row in checks)):
        raise ValueError("invalid kernel plan")
    results = json.loads(content, object_pairs_hook=unique)
    if (not isinstance(results, dict) or set(results) != set(rows) or
            any(not isinstance(item, dict) or type(item.get("exit_code")) is not int or
                item["exit_code"] != 0 or not isinstance(item.get("test_processes"), list) or
                not item["test_processes"] for item in results.values())):
        raise ValueError("incomplete or failing guest results")
    for row in checks:
        processes = results[row["id"]]["test_processes"]
        if any(not isinstance(process, dict) or process.get("mode") not in {"default", "namespace-race"} or
               type(process.get("exit_code")) is not int or process["exit_code"] != 0 or
               not isinstance(process.get("binary"), str) or not isinstance(process.get("scope"), str) or
               not Path(process["binary"]).is_absolute() or
               posixpath.normpath(process["binary"]) != process["binary"] or
               any(not Path(scope).is_absolute() or posixpath.normpath(scope) != scope or scope == "/"
                   for scope in process["scope"].split(os.pathsep)) or
               not any(Path(process["binary"]).is_relative_to(scope) and Path(process["binary"]) != Path(scope)
                       for scope in process["scope"].split(os.pathsep) if Path(scope).is_absolute())
               for process in processes):
            raise ValueError("invalid test process evidence")
        if row.get("required_test_mode") and not any(p["mode"] == row["required_test_mode"] for p in processes):
            raise ValueError("missing required test mode")
    return plan, results


def export_file(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as file:
        info = os.fstat(file.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > 1048576:
            raise ValueError("guest result must be a bounded regular file")
        content = file.read(1048577)
        if len(content) > 1048576:
            raise ValueError("guest result too large")
        sys.stdout.buffer.write(content)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    export = sub.add_parser("export")
    export.add_argument("--path", type=Path, required=True)
    collect = sub.add_parser("collect")
    collect.add_argument("--plan", type=Path, required=True)
    collect.add_argument("--output", type=Path, required=True)
    publish = sub.add_parser("publish")
    publish.add_argument("--plan", type=Path, required=True)
    publish.add_argument("--results", type=Path, required=True)
    publish.add_argument("--evidence-dir", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "export":
        export_file(args.path)
    elif args.command == "collect":
        import tempfile
        with tempfile.TemporaryFile() as received:
            subprocess.run(["vagrant", "ssh", "worker", "-c", GUEST_COMMAND],
                           stdout=received, check=True, timeout=60)
            received.seek(0)
            content = received.read(1048577)
            if len(content) > 1048576:
                raise ValueError("guest result too large")
            validate(args.plan, content)
            with args.output.open("xb") as out:
                out.write(content)
    else:
        plan, results = validate(args.plan, args.results.read_bytes())
        if not args.evidence_dir.is_dir() or any(args.evidence_dir.iterdir()):
            raise ValueError("evidence directory must be empty")
        plan_sha = hashlib.sha256(args.plan.read_bytes()).hexdigest()
        for identifier, result in results.items():
            record = {"schema_version": 1, "check_id": identifier, "candidate_sha": plan["candidate_sha"],
                      "plan_sha256": plan_sha, "result": "PASS", "test_processes": result["test_processes"]}
            (args.evidence_dir / (identifier + ".json")).write_text(json.dumps(record) + "\n")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as error:
        print(f"kernel results: {error}", file=sys.stderr)
        sys.exit(1)
