#!/usr/bin/env bash
# Dispatch catalog-selected core runners against one prebuilt JobLens tree.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd -P)
if [[ $# != 1 ]]; then
    printf 'Usage: bash tests/integration/run_gate_core.sh BUILD_DIR\n' >&2
    exit 2
fi
export PYTHONDONTWRITEBYTECODE=1
exec python3 - "$root" "$1" <<'PY'
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

root = Path(sys.argv[1]).resolve()
build = Path(sys.argv[2]).resolve()


def fail(message):
    raise ValueError(message)


def cache_values(path):
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line or line.startswith(("#", "//")) or "=" not in line or ":" not in line:
            continue
        key = line.split(":", 1)[0]
        if key in {"CMAKE_HOME_DIRECTORY", "CMAKE_PROJECT_NAME", "CMAKE_GENERATOR"}:
            if key in values:
                fail("duplicate CMake cache identity field")
            values[key] = line.split("=", 1)[1]
    return values


def reject_duplicate_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            fail("duplicate plan key")
        result[key] = value
    return result


def selected_rows(catalog, plan_path):
    checks = {check["id"]: check for check in catalog["checks"]}
    if plan_path is None:
        return [check for check in catalog["checks"] if check["kind"] == "core_runner"], None, None
    raw = plan_path.read_bytes()
    plan = json.loads(raw, object_pairs_hook=reject_duplicate_pairs)
    if not isinstance(plan, dict) or type(plan.get("schema_version")) is not int or plan["schema_version"] != 1:
        fail("invalid plan schema")
    candidate = plan.get("candidate_sha")
    if not isinstance(candidate, str) or not re.fullmatch(r"[0-9a-f]{40}", candidate):
        fail("invalid plan candidate SHA")
    rows = plan.get("required_checks")
    if not isinstance(rows, list) or not rows or plan.get("docs_only") is not False:
        fail("empty or invalid plan")
    seen = set()
    selected = []
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("id"), str):
            fail("invalid plan check")
        identifier = row["id"]
        if identifier in seen:
            fail("duplicate plan check")
        seen.add(identifier)
        if row.get("slot") != "core_fast":
            if identifier in checks and checks[identifier]["kind"] == "core_runner":
                fail("core check assigned to wrong slot")
            continue
        check = checks.get(identifier)
        if not check or check["kind"] != "core_runner":
            fail("unknown core check")
        if row.get("target") != check["target"] or row.get("suite") != check.get("suite"):
            fail("plan check does not match catalog")
        selected.append(check)
    return selected, candidate, hashlib.sha256(raw).hexdigest()


def test_results(path):
    """Reject missing, incomplete, duplicated, or failing helper executions."""
    if not path.exists():
        return [], [], False
    try:
        events = [json.loads(line, object_pairs_hook=reject_duplicate_pairs)
                  for line in path.read_text(encoding="utf-8").splitlines()]
        started = {}
        finished = {}
        optional = {}
        for event in events:
            if isinstance(event, dict) and event.get("event") == "optional":
                name = event.get("name")
                reason = event.get("reason")
                if (not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_-]*", name)
                        or name in optional or event.get("result") != "NOT_RUN"
                        or not isinstance(reason, str) or not reason):
                    return [], [], False
                optional[name] = {"name": name, "result": "NOT_RUN", "reason": reason}
                continue
            if not isinstance(event, dict) or not isinstance(event.get("token"), str):
                return [], [], False
            token = event["token"]
            if event.get("event") == "start" and token not in started:
                started[token] = event
            elif event.get("event") == "resolved" and token in started and token not in finished:
                started[token] = {**started[token], "binary": event.get("binary")}
            elif event.get("event") == "finish" and token in started and token not in finished:
                finished[token] = event
            else:
                return [], [], False
        complete = bool(started) and started.keys() == finished.keys()
        complete = complete and all(type(item.get("exit_code")) is int and item["exit_code"] == 0
                                    for item in finished.values())
        results = [{**started[token], **item} for token, item in finished.items()]
        return results, list(optional.values()), complete
    except (ValueError, OSError, json.JSONDecodeError):
        return [], [], False


def main():
    if not build.is_dir() or not (build / "JobLens").is_file() or not os.access(build / "JobLens", os.X_OK):
        fail("build directory or JobLens binary is missing")
    cache = cache_values(build / "CMakeCache.txt")
    if (cache.get("CMAKE_PROJECT_NAME") != "JobLens" or cache.get("CMAKE_GENERATOR") != "Ninja" or
            Path(cache.get("CMAKE_HOME_DIRECTORY", "")).resolve() != root or not (build / "build.ninja").is_file()):
        fail("build directory is not a Ninja JobLens build for this worktree")
    spec = importlib.util.spec_from_file_location("gate_catalog", root / "scripts/ci/gate_catalog.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    catalog = module.load_catalog(root / "tests/gate/catalog.yaml", root)
    plan_env = os.environ.get("JOBLENS_GATE_PLAN")
    evidence_env = os.environ.get("JOBLENS_GATE_EVIDENCE_DIR")
    if bool(plan_env) != bool(evidence_env):
        fail("plan and evidence directory must be supplied together")
    evidence = Path(evidence_env).resolve() if evidence_env else None
    if evidence is not None and (not evidence.is_dir() or any(evidence.iterdir())):
        fail("evidence directory must exist and be empty for this run")
    selected, candidate, plan_sha = selected_rows(catalog, Path(plan_env) if plan_env else None)
    if not selected:
        fail("no selected core runners")
    if candidate:
        checkout = subprocess.run(["git", "rev-parse", "--verify", "HEAD^{commit}"], cwd=root,
                                  capture_output=True, text=True, check=True).stdout.strip()
        if checkout != candidate:
            fail("plan candidate does not match checkout HEAD")
        dirty = subprocess.run(["git", "status", "--porcelain=v1", "--untracked-files=all"], cwd=root,
                               capture_output=True, check=True).stdout
        if dirty:
            fail("plan mode requires a clean tracked, staged and untracked worktree")
    print("core gate: " + ("plan mode" if evidence else "LOCAL mode; not PR evidence"), flush=True)
    try:
        jobs = int(os.environ.get("JOBLENS_GATE_CORE_JOBS", "1"))
    except ValueError:
        fail("JOBLENS_GATE_CORE_JOBS must be a positive integer")
    if jobs < 1:
        fail("JOBLENS_GATE_CORE_JOBS must be a positive integer")
    failed = False
    env = dict(os.environ, SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0", JOBLENS_GATE_FAST="1")
    # Each runner is invoked as an argv list from validated catalog fields. Each
    # runner uses its own temporary link directory and results file, so selected
    # checks can run concurrently against the read-only production objects.
    with tempfile.TemporaryDirectory(prefix="joblens-core-gate-") as temporary:
        work = Path(temporary)

        def run_check(check):
            identifier = check["id"]
            log = evidence / (identifier + ".log") if evidence else work / (identifier + ".log")
            results_path = work / (identifier + ".results.jsonl")
            args = ["bash", str(root / check["target"]), str(build)]
            if "suite" in check:
                args += ["--suite", check["suite"]]
            started = time.monotonic()
            print("START " + identifier, flush=True)
            runner_env = dict(env, JOBLENS_GATE_TEST_RESULTS=str(results_path))
            with log.open("wb") as output:
                process = subprocess.run(args, stdout=output, stderr=subprocess.STDOUT,
                                         cwd=root, env=runner_env, check=False)
            elapsed = time.monotonic() - started
            results, optional, complete = test_results(results_path)
            ok = process.returncode == 0 and complete and log.stat().st_size > 0
            record = {"schema_version": 1, "check_id": identifier, "candidate_sha": candidate,
                      "plan_sha256": plan_sha, "result": "PASS" if ok else "FAIL",
                      "exit_code": process.returncode, "duration_seconds": round(elapsed, 3),
                      "test_processes": results, "optional_tests": optional, "log": identifier + ".log"}
            if evidence:
                (evidence / (identifier + ".json")).write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
            return ok, record, optional, log, identifier, complete

        with ThreadPoolExecutor(max_workers=jobs) as pool:
            futures = [pool.submit(run_check, check) for check in selected]
            for future in as_completed(futures):
                ok, record, optional, log, identifier, complete = future.result()
                failed |= not ok
                if not evidence:
                    sys.stdout.write(log.read_text(encoding="utf-8", errors="replace"))
                    for item in optional:
                        print(f"OPTIONAL {identifier} {item['name']} {item['result']}: {item['reason']}", flush=True)
                print(f"{record['result']} {identifier} exit={record['exit_code']} "
                      f"seconds={record['duration_seconds']:.3f} tests={len(record['test_processes'])} "
                      f"complete={complete}", flush=True)
    return 1 if failed else 0


try:
    sys.exit(main())
except (ValueError, OSError, json.JSONDecodeError, subprocess.CalledProcessError) as error:
    print(f"core gate: {error}", file=sys.stderr)
    sys.exit(2)
PY
