"""The fixed workflow graph must fail closed and retain old event routes."""

from pathlib import Path

import yaml

from test_develop_gate import ROOT


def load(path):
    # BaseLoader preserves the Actions 'on' key instead of YAML 1.1 booleans.
    return yaml.load((ROOT / path).read_text(), Loader=yaml.BaseLoader)


def test_develop_workflow_has_unfiltered_single_aggregate_and_all_slots():
    data = load(".github/workflows/develop-gate.yml")
    trigger = data["on"]["pull_request"]
    assert trigger["branches"] == ["develop"] and "paths" not in trigger and "paths-ignore" not in trigger
    jobs = data["jobs"]
    assert set(jobs) == {"scope", "python_fast", "core_fast", "rpm_el9", "kernel", "vm", "gate"}
    assert jobs["gate"]["name"] == "develop-gate"
    assert "always()" in jobs["gate"]["if"]
    assert set(jobs["gate"]["needs"]) == {"scope", "python_fast", "core_fast", "rpm_el9", "kernel", "vm"}
    assert jobs["vm"]["uses"] == "./.github/workflows/integration-test.yml"
    assert set(jobs["vm"]["with"]) == {"candidate_sha", "plan_artifact", "rpm_artifact", "profiles_json"}
    assert any(step.get("with", {}).get("python-version") == "3.13" for step in jobs["python_fast"]["steps"])
    kernel_run = next(step["run"] for step in jobs["kernel"]["steps"] if step.get("name") == "Run real kernel fixtures")
    assert "set -euo pipefail" in kernel_run


def test_integration_preserves_old_events_and_exposes_one_reusable_entry():
    data = load(".github/workflows/integration-test.yml")
    assert data["on"]["pull_request"]["branches"] == ["main"]
    assert data["on"]["push"]["branches"] == ["feat/*"]
    assert "workflow_dispatch" in data["on"]
    assert set(data["on"]["workflow_call"]["inputs"]) == {"candidate_sha", "plan_artifact", "rpm_artifact", "profiles_json"}
    for value in data["on"]["workflow_call"]["inputs"].values():
        assert value["type"] == "string" and value["required"] == "true"
    job = data["jobs"]["gate-vm"]
    assert job["strategy"]["fail-fast"] == "false"
    assert job["strategy"]["max-parallel"] == "2"


def test_reusable_workflow_inherits_pull_request_event_but_selects_gate_job():
    jobs = load(".github/workflows/integration-test.yml")["jobs"]
    # workflow_call inherits caller's pull_request; only explicit call inputs
    # distinguish it from the ordinary PR entry.
    event = "pull_request"
    for candidate, ordinary, gated in (("", True, False), ("a" * 40, False, True)):
        context = {"github.event_name": event, "inputs.candidate_sha": candidate}
        def evaluate(expression):
            left, op, right = expression.split(" ", 2)
            expected = right.strip("'")
            return (context[left] == expected) if op == "==" else (context[left] != expected)
        assert evaluate(jobs["integration-test"]["if"]) is ordinary
        assert evaluate(jobs["gate-vm"]["if"]) is gated


def test_rpm_identity_is_checked_inside_el9_with_readonly_candidate_tree():
    data = load(".github/workflows/develop-gate.yml")
    step = next(step for step in data["jobs"]["rpm_el9"]["steps"] if step.get("name") == "Build and verify one unified RPM")
    script = step["run"]
    docker = script.index("docker run")
    container_start = script.index("almalinux:9 bash -c '", docker)
    container_end = script.index("\n'", container_start)
    container = script[container_start:container_end]
    assert '"$PWD:/checkout:ro"' in script[docker:container_start]
    assert "safe.directory /checkout" in container
    assert "develop_gate.py artifact" in container and "--plan /gate/plan/plan.json" in container
    assert "develop_gate.py artifact" not in script[container_end:]
    assert 'find "$HOME/rpmbuild/RPMS"' in container


def test_python_host_has_leveldb_for_offline_harness():
    data = load(".github/workflows/develop-gate.yml")
    script = next(step["run"] for step in data["jobs"]["python_fast"]["steps"]
                  if step.get("name") == "Run Python checks in EL9 Python 3.9 and modern harness Python")
    assert "libleveldb-dev" in script and "ctypes" in script
