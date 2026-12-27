"""Offline black-box checks for the fixed core gate dispatch protocol."""

from __future__ import annotations

import json
import hashlib
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[3]


@pytest.fixture
def sandbox(tmp_path):
    root = tmp_path / "repo"
    for relative in ("tests/integration/run_gate_core.sh", "tests/integration/gate_core_test.sh",
                     "tests/integration/gate_core_test.py", "scripts/ci/gate_catalog.py"):
        source = ROOT / relative
        target = root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if source.exists():
            shutil.copyfile(source, target)
    build = tmp_path / "build"
    build.mkdir()
    (build / "JobLens").write_text("fixture executable\n")
    (build / "JobLens").chmod(0o755)
    (build / "CMakeCache.txt").write_text(
        f"CMAKE_PROJECT_NAME:STATIC=JobLens\nCMAKE_HOME_DIRECTORY:INTERNAL={root}\n"
        "CMAKE_GENERATOR:INTERNAL=Ninja\n"
    )
    (build / "build.ninja").write_text("# isolated fixture\n")
    checks = []
    calls = tmp_path / "calls"
    binary = root / "tests/integration/fixture_test.c"
    binary.write_text('#include <stdio.h>\nint main(void) { puts("fixture test executed"); return 0; }\n')
    for name in ("alpha", "beta"):
        runner = root / f"tests/integration/run_{name}_test.sh"
        runner.write_text(
            '#!/usr/bin/env bash\nset -euo pipefail\n'
            'root=$(cd "$(dirname "$0")/../.." && pwd)\n'
            'source "$root/tests/integration/gate_core_test.sh"\n'
            f'printf "{name} %s %s %s %s\\n" "$SKIP_BUILD" "$JOBLENS_SYSCALL_TRACE" '
            '"$JOBLENS_GATE_FAST" "$*" >> "$GATE_FIXTURE_CALLS"\n'
            f'[[ "${{GATE_FIXTURE_SILENT:-}}" != "{name}" ]] || exit 0\n'
            f'[[ "${{GATE_FIXTURE_FAIL:-}}" != "{name}" ]] || exit 37\n'
            'work=$(mktemp -d)\ncc "$root/tests/integration/fixture_test.c" -o "$work/test"\n'
            'gate_run_test 5 "$work/test"\n'
        )
        checks.append({"id": f"core.{name}", "kind": "core_runner", "layer": ["module"],
                       "target": runner.relative_to(root).as_posix(), "when": ["always"]})
    checks[0]["suite"] = "all"
    catalog = root / "tests/gate/catalog.yaml"
    catalog.parent.mkdir(parents=True)
    catalog.write_text(yaml.safe_dump({"schema_version": 1, "risk_paths": {}, "checks": checks}))
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("JOBLENS_GATE_") and not k.startswith("GATE_FIXTURE_")}
    env.update(GATE_FIXTURE_CALLS=str(calls), PYTHONDONTWRITEBYTECODE="1")
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    commit_fixture(root)
    return root, build, checks, calls, env


def run_gate(root, build, env):
    return subprocess.run(["bash", str(root / "tests/integration/run_gate_core.sh"), str(build)],
                          cwd=root, env=env, capture_output=True, text=True, timeout=30)


def commit_fixture(root):
    """Commit only the disposable test repository, never the user's worktree."""
    subprocess.run(["git", "-C", str(root), "add", "--all"], check=True)
    subprocess.run(["git", "-C", str(root), "-c", "user.name=Gate Fixture",
                    "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture"], check=True)


def plan_for(checks, root):
    sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
    return {"schema_version": 1, "candidate_sha": sha, "docs_only": False,
            "required_checks": [{"id": check["id"], "slot": "core_fast",
                                 "target": check["target"],
                                 **({"suite": check["suite"]} if "suite" in check else {})}
                                for check in checks]}


def test_local_catalog_executes_new_rows_with_uniform_arguments(sandbox):
    root, build, _, calls, env = sandbox
    result = run_gate(root, build, env)
    assert result.returncode == 0, result.stdout + result.stderr
    assert calls.read_text().splitlines() == [
        f"alpha 1 0 1 {build} --suite all", f"beta 1 0 1 {build}"]
    assert "local" in result.stdout.lower()


def test_plan_selects_only_requested_row_and_writes_bound_evidence(sandbox, tmp_path):
    root, build, checks, calls, env = sandbox
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for([checks[1]], root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    result = run_gate(root, build, env)
    assert result.returncode == 0, result.stdout + result.stderr
    assert calls.read_text().splitlines() == [f"beta 1 0 1 {build}"]
    record = json.loads((evidence / "core.beta.json").read_text())
    assert record["check_id"] == "core.beta" and record["result"] == "PASS"
    assert record["candidate_sha"] == plan_for([checks[1]], root)["candidate_sha"]
    assert record["plan_sha256"] == hashlib.sha256(plan.read_bytes()).hexdigest()
    assert record["exit_code"] == 0 and record["duration_seconds"] >= 0
    assert len(record["test_processes"]) == 1
    assert record["test_processes"][0]["binary"].endswith("/test")
    assert record["test_processes"][0]["exit_code"] == 0
    assert (evidence / "core.beta.log").read_text().strip() == "fixture test executed"
    assert not (evidence / "core.alpha.json").exists()


@pytest.mark.parametrize("which", ["plan", "evidence"])
def test_partial_plan_environment_fails_closed(sandbox, tmp_path, which):
    root, build, checks, calls, env = sandbox
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks, root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env["JOBLENS_GATE_PLAN" if which == "plan" else "JOBLENS_GATE_EVIDENCE_DIR"] = str(
        plan if which == "plan" else evidence)
    assert run_gate(root, build, env).returncode != 0
    assert not calls.exists()


@pytest.mark.parametrize("damage", ["missing", "foreign", "no-binary"])
def test_unmatched_build_directory_is_rejected(sandbox, tmp_path, damage):
    root, build, _, calls, env = sandbox
    if damage == "missing":
        build = tmp_path / "absent"
    elif damage == "foreign":
        (build / "CMakeCache.txt").write_text("CMAKE_HOME_DIRECTORY:INTERNAL=/elsewhere\n")
    else:
        (build / "JobLens").unlink()
    assert run_gate(root, build, env).returncode != 0
    assert not calls.exists()


@pytest.mark.parametrize("damage", ["empty", "wrong-target", "duplicate", "unknown"])
def test_invalid_or_empty_plan_never_executes(sandbox, tmp_path, damage):
    root, build, checks, calls, env = sandbox
    data = plan_for(checks[:1], root)
    if damage == "empty":
        data["required_checks"] = []
    elif damage == "wrong-target":
        data["required_checks"][0]["target"] = checks[1]["target"]
    elif damage == "duplicate":
        data["required_checks"].append(dict(data["required_checks"][0]))
    else:
        data["required_checks"][0]["id"] = "core.unknown"
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(data))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    assert run_gate(root, build, env).returncode != 0
    assert not calls.exists()


@pytest.mark.parametrize("failure", ["exit", "empty"])
def test_runner_failure_or_empty_execution_cannot_turn_green(sandbox, tmp_path, failure):
    root, build, checks, calls, env = sandbox
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks, root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    env["GATE_FIXTURE_FAIL" if failure == "exit" else "GATE_FIXTURE_SILENT"] = "beta"
    result = run_gate(root, build, env)
    assert result.returncode != 0, result.stdout + result.stderr
    assert len(calls.read_text().splitlines()) == 2
    record = json.loads((evidence / "core.beta.json").read_text())
    assert record["result"] == "FAIL"
    assert record["exit_code"] == (37 if failure == "exit" else 0)
    assert (evidence / "core.alpha.json").exists()


def test_preparation_timeout_with_output_is_not_test_evidence(sandbox, tmp_path):
    root, build, checks, calls, env = sandbox
    (root / checks[0]["target"]).write_text(
        '#!/usr/bin/env bash\ntimeout 5 stat /dev/null >/dev/null\necho preparation-only\n')
    commit_fixture(root)
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks[:1], root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    result = run_gate(root, build, env)
    assert result.returncode != 0
    assert json.loads((evidence / "core.alpha.json").read_text())["result"] == "FAIL"
    assert "preparation-only" in (evidence / "core.alpha.log").read_text()


def test_runner_cannot_swallow_a_failing_test_process(sandbox, tmp_path):
    root, build, checks, _, env = sandbox
    (root / "tests/integration/fixture_test.c").write_text(
        '#include <stdio.h>\nint main(void) { puts("deliberate failure"); return 37; }\n')
    runner = root / checks[0]["target"]
    runner.write_text(runner.read_text().replace('gate_run_test 5 "$work/test"',
                                                'gate_run_test 5 "$work/test" || true'))
    commit_fixture(root)
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks[:1], root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    result = run_gate(root, build, env)
    assert result.returncode != 0, result.stdout + result.stderr
    record = json.loads((evidence / "core.alpha.json").read_text())
    assert record["result"] == "FAIL" and record["exit_code"] == 0


def test_swallowed_missing_test_after_pass_is_not_ignored(sandbox, tmp_path):
    root, build, checks, _, env = sandbox
    runner = root / checks[0]["target"]
    runner.write_text(runner.read_text() + 'gate_run_test 5 "$work/missing" || true\n')
    commit_fixture(root)
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks[:1], root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    result = run_gate(root, build, env)
    assert result.returncode != 0, result.stdout + result.stderr
    record = json.loads((evidence / "core.alpha.json").read_text())
    assert record["result"] == "FAIL" and record["exit_code"] == 0


def test_plan_candidate_must_equal_checked_out_sha(sandbox, tmp_path):
    root, build, checks, calls, env = sandbox
    plan = tmp_path / "plan.json"
    data = plan_for(checks, root)
    data["candidate_sha"] = "b" * 40
    plan.write_text(json.dumps(data))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    assert run_gate(root, build, env).returncode != 0
    assert not calls.exists()
    assert not list(evidence.glob("*.json"))


@pytest.mark.parametrize("dirty", ["tracked", "staged", "untracked"])
def test_matching_head_with_dirty_worktree_is_not_candidate_evidence(sandbox, tmp_path, dirty):
    root, build, checks, calls, env = sandbox
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks, root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    if dirty == "untracked":
        (root / "new.cpp").write_text("untracked change\n")
    else:
        (root / "tests/integration/fixture_test.c").write_text("changed\n")
        if dirty == "staged":
            subprocess.run(["git", "-C", str(root), "add", "tests/integration/fixture_test.c"], check=True)
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    result = run_gate(root, build, env)
    assert result.returncode != 0, result.stdout + result.stderr
    assert not calls.exists()
    assert not list(evidence.glob("*.json"))


def test_local_mode_allows_dirty_checkout(sandbox):
    root, build, _, calls, env = sandbox
    (root / "untracked.cpp").write_text("local work in progress\n")
    result = run_gate(root, build, env)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "LOCAL mode; not PR evidence" in result.stdout
    assert len(calls.read_text().splitlines()) == 2


def test_fast_net_namespace_outcome_is_structured_not_inferred_from_output(sandbox, tmp_path):
    root, build, checks, _, env = sandbox
    runner = root / checks[0]["target"]
    runner.write_text(runner.read_text() +
                      'gate_record_optional netns NOT_RUN "delegated to required netns gate"\n')
    commit_fixture(root)
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks[:1], root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    result = run_gate(root, build, env)
    assert result.returncode == 0, result.stdout + result.stderr
    record = json.loads((evidence / "core.alpha.json").read_text())
    assert record["optional_tests"] == [{"name": "netns", "result": "NOT_RUN",
                                         "reason": "delegated to required netns gate"}]


def test_optional_result_cannot_replace_required_binary_execution(sandbox, tmp_path):
    root, build, checks, _, env = sandbox
    runner = root / checks[0]["target"]
    runner.write_text('#!/bin/bash\nroot=$(cd "$(dirname "$0")/../.." && pwd)\n'
                      'source "$root/tests/integration/gate_core_test.sh"\n'
                      'gate_record_optional netns NOT_RUN "delegated to required netns gate"\n')
    commit_fixture(root)
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks[:1], root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence))
    result = run_gate(root, build, env)
    assert result.returncode != 0
    assert json.loads((evidence / "core.alpha.json").read_text())["result"] == "FAIL"


@pytest.mark.parametrize("required", [False, True])
def test_real_net_runner_fast_mode_records_not_run_or_keeps_required_namespace(tmp_path, required):
    """Fake compiler and namespace edges, execute the real shell runner/helper."""
    fake = tmp_path / "bin"
    fake.mkdir()
    build = tmp_path / "build"
    build.mkdir()
    fixture_c = tmp_path / "fixture.c"
    fixture_c.write_text('int main(void) { return 0; }\n')
    fixture = tmp_path / "fixture-test"
    subprocess.run(["cc", str(fixture_c), "-o", str(fixture)], check=True)
    calls = tmp_path / "calls"
    results = tmp_path / "results.jsonl"
    programs = {
        "ninja": '#!/bin/bash\nprintf "%s\\n" "c++ -DFIXTURE -o CMakeFiles/JobLens.dir/src/main.cpp.o" '
                 '"fixture-link CMakeFiles/JobLens.dir/src/main.cpp.o -o JobLens -Wl,--as-needed"\n',
        "c++": '#!/bin/bash\nexit 0\n',
        "fixture-link": '#!/bin/bash\nwhile (($#)); do if [[ "$1" == -o ]]; then shift; '
                        'cp "$FIXTURE" "$1"; chmod +x "$1"; exit 0; fi; shift; done\nexit 1\n',
        "unshare": '#!/bin/bash\nprintf "%s\\n" "$*" >> "$CALLS"\nexit 1\n',
    }
    for name, content in programs.items():
        path = fake / name
        path.write_text(content)
        path.chmod(0o755)
    env = dict(os.environ, PATH=f"{fake}:{os.environ['PATH']}", FIXTURE=str(fixture), CALLS=str(calls),
               SKIP_BUILD="1", JOBLENS_SYSCALL_TRACE="0", JOBLENS_GATE_FAST="1",
               JOBLENS_GATE_TEST_RESULTS=str(results), JOBLENS_REQUIRE_NETNS="1" if required else "0")
    result = subprocess.run(["bash", str(ROOT / "tests/integration/run_net_usage_test.sh"), str(build)],
                            env=env, capture_output=True, text=True)
    events = [json.loads(line) for line in results.read_text().splitlines()]
    assert any(row.get("event") == "finish" and row.get("exit_code") == 0 for row in events)
    optional = [row for row in events if row.get("event") == "optional"]
    if required:
        assert result.returncode != 0
        assert calls.exists() and not optional
    else:
        assert result.returncode == 0, result.stdout + result.stderr
        assert not calls.exists()
        assert optional == [{"event": "optional", "name": "netns", "result": "NOT_RUN",
                             "reason": "delegated to required netns gate"}]


@pytest.mark.parametrize("runner", ["writer_retry", "new_io_cache", "power_cache"])
def test_cache_and_retry_runners_skip_rebuild_but_keep_default_build(runner, tmp_path):
    """Run the real runner against a compiler/linker fixture, never a real rebuild."""
    fake = tmp_path / "bin"
    fake.mkdir()
    build = tmp_path / "build"
    build.mkdir()
    calls = tmp_path / "calls"
    scripts = {
        "ninja": '#!/bin/bash\nprintf "%s\\n" "c++ -DFIXTURE -o CMakeFiles/JobLens.dir/src/main.cpp.o" '
                 '"fixture-link CMakeFiles/JobLens.dir/src/main.cpp.o -o JobLens -Wl,--as-needed"\n',
        "cmake": '#!/bin/bash\nprintf "build\\n" >> "$CALLS"\nexit 87\n',
        "c++": '#!/bin/bash\n'
               'while (($#)); do if [[ "$1" == -o ]]; then shift; '
               'printf "#!/bin/bash\\nprintf \\\"test %%s\\\\n\\\" \\\"\\$*\\\" >> \\\"\\$CALLS\\\"\\n" > "$1"; '
               'chmod +x "$1"; exit 0; fi; shift; done\n',
        "clang": '#!/bin/bash\nexit 0\n',
        "fixture-link": '#!/bin/bash\n'
                        'while (($#)); do if [[ "$1" == -o ]]; then shift; '
                        'printf "#!/bin/bash\\nprintf \\\"test %%s\\\\n\\\" \\\"\\$*\\\" >> \\\"\\$CALLS\\\"\\n" > "$1"; '
                        'chmod +x "$1"; exit 0; fi; shift; done\n',
    }
    for name, content in scripts.items():
        path = fake / name
        path.write_text(content)
        path.chmod(0o755)
    env = {k: v for k, v in os.environ.items() if k not in {"SKIP_BUILD", "JOBLENS_GATE_FAST"}}
    env.update(PATH=f"{fake}:{os.environ['PATH']}", CALLS=str(calls), CXX="c++")
    script = ROOT / f"tests/integration/run_{runner}_test.sh"
    normal = subprocess.run(["bash", str(script), str(build)], env=env, capture_output=True, text=True)
    assert normal.returncode == 87, normal.stdout + normal.stderr
    assert "build" in calls.read_text().splitlines()
    calls.write_text("")
    env.update(SKIP_BUILD="1", JOBLENS_GATE_FAST="1")
    fast = subprocess.run(["bash", str(script), str(build)], env=env, capture_output=True, text=True)
    assert fast.returncode == 0, fast.stdout + fast.stderr
    recorded = calls.read_text().splitlines()
    assert "build" not in recorded
    assert any(row.startswith("test ") for row in recorded)
    if runner == "new_io_cache":
        assert recorded[-1].endswith(" --map-fixture")
        calls.write_text("")
        explicit = subprocess.run(["bash", str(script), str(build), "--custom"], env=env,
                                  capture_output=True, text=True)
        assert explicit.returncode == 0, explicit.stdout + explicit.stderr
        assert calls.read_text().splitlines()[-1].endswith(" --custom")


def test_parallel_runner_count_writes_complete_evidence(sandbox, tmp_path):
    root, build, checks, calls, env = sandbox
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(plan_for(checks, root)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env.update(JOBLENS_GATE_PLAN=str(plan), JOBLENS_GATE_EVIDENCE_DIR=str(evidence),
               JOBLENS_GATE_CORE_JOBS="2")
    result = run_gate(root, build, env)
    assert result.returncode == 0, result.stdout + result.stderr
    assert sorted(calls.read_text().splitlines()) == [
        f"alpha 1 0 1 {build} --suite all", f"beta 1 0 1 {build}"]
    for name in ("alpha", "beta"):
        record = json.loads((evidence / f"core.{name}.json").read_text())
        assert record["result"] == "PASS" and len(record["test_processes"]) == 1
        assert (evidence / f"core.{name}.log").read_text().strip() == "fixture test executed"


@pytest.mark.parametrize("value", ["0", "-1", "not-a-number"])
def test_invalid_parallel_runner_count_fails_closed(sandbox, value):
    root, build, _, calls, env = sandbox
    env["JOBLENS_GATE_CORE_JOBS"] = value
    result = run_gate(root, build, env)
    assert result.returncode != 0
    assert not calls.exists()
