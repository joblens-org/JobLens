#!/usr/bin/env python3
"""Fixed slot adapters; catalog entries select tests, not shell commands."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import shutil

from develop_gate import classify, unique_pairs


def plan_rows(root, path, slot):
    raw = path.read_bytes()
    plan = json.loads(raw, object_pairs_hook=unique_pairs)
    if plan != classify(root, plan.get("base_sha", ""), plan.get("candidate_sha", "")):
        raise ValueError("plan differs from candidate catalog")
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if head != plan["candidate_sha"]:
        raise ValueError("plan candidate differs from checkout")
    dirty = subprocess.check_output(["git", "status", "--porcelain=v1", "--untracked-files=all"], cwd=root)
    if dirty:
        raise ValueError("plan mode requires a clean worktree")
    rows = [row for row in plan["required_checks"] if row["slot"] == slot]
    if not rows:
        raise ValueError("empty slot")
    return plan, hashlib.sha256(raw).hexdigest(), rows


def run_python(root, plan_path, output):
    from gate_evidence import _junit_cases

    plan, plan_hash, rows = plan_rows(root, plan_path, "python_fast")
    if not output.is_dir() or any(output.iterdir()):
        raise ValueError("evidence output must be empty")
    failed = False
    for row in rows:
        target = row["target"]
        python = os.environ["JOBLENS_TRIGGER_PYTHON"] if target.startswith("trigger/tests") else sys.executable
        junit = output / (row["id"] + ".junit.xml")
        log = output / (row["id"] + ".log")
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(root / "tests/integration"), env.get("PYTHONPATH", "")]))
        # Some harness tests create AF_UNIX sockets; a long runner.temp path
        # can exceed sun_path even though the actual test is otherwise sound.
        temporary = Path(tempfile.mkdtemp(prefix="jlg-", dir="/tmp"))
        try:
            # A catalog may register multiple pytest checks. Each invocation
            # must see the clean candidate even when a prior test compiles a
            # fixture in the workspace or a subprocess inherits no bytecode flag.
            env["PYTHONPYCACHEPREFIX"] = str(temporary / "pycache")
            command = [python, "-m", "pytest", "-q", target, "-p", "gate_evidence", "-p", "no:cacheprovider",
                       "-o", "xfail_strict=true", "--basetemp", str(temporary / "t"), "--junitxml", str(junit)]
            with log.open("wb") as out:
                proc = subprocess.run(command, cwd=root, env=env, stdout=out, stderr=subprocess.STDOUT, check=False)
        finally:
            shutil.rmtree(temporary)
        try:
            xml, cases = _junit_cases(junit)
            valid = bool(cases) and not any(node.tag in {"failure", "error", "skipped"} for node in xml.iter())
        except ValueError:
            valid = False
        if proc.returncode != 0 or not valid or not log.stat().st_size:
            failed = True
            print(f"FAIL {row['id']}: pytest exit={proc.returncode}, valid JUnit={valid}", file=sys.stderr)
            continue
        record = {"schema_version": 1, "check_id": row["id"], "candidate_sha": plan["candidate_sha"],
                  "plan_sha256": plan_hash, "result": "PASS", "test_count": len(cases)}
        (output / (row["id"] + ".json")).write_text(json.dumps(record, indent=2) + "\n")
        print(f"PASS {row['id']}: {len(cases)} tests")
    if failed:
        raise ValueError("python slot failed")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("slot", choices=["python"])
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    args = parser.parse_args()
    run_python(Path.cwd(), args.plan, args.evidence_dir)


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, OSError, subprocess.CalledProcessError) as error:
        print(f"gate slot: {error}", file=sys.stderr)
        sys.exit(1)
