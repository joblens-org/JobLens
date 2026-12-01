"""Host/guest result transport is independent of Vagrant shared-folder writes."""

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from test_develop_gate import ROOT


SCRIPT = ROOT / "scripts/ci/kernel_results.py"
PASS = {"kernel.events": {"exit_code": 0, "test_processes": [{"binary": "/tmp/check/test", "scope": "/tmp/check", "mode": "default", "exit_code": 0}]},
        "kernel.netns": {"exit_code": 0, "test_processes": [{"binary": "/tmp/check/test", "scope": "/tmp/check", "mode": "namespace-race", "exit_code": 0}]}}


@pytest.fixture
def transport(tmp_path):
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"candidate_sha": "a" * 40, "required_checks": [
        {"id": "kernel.events", "slot": "kernel", "capability": "bpf"},
        {"id": "kernel.netns", "slot": "kernel", "capability": "user_netns", "required_test_mode": "namespace-race"}]}))
    binary = tmp_path / "bin"
    binary.mkdir()
    fake = binary / "vagrant"
    fake.write_text(f"#!{sys.executable}\n" + """
import os, sys
if sys.argv[1:3] != ['ssh', 'worker'] or sys.argv[3] != '-c':
    sys.exit(9)
expected = ('python3 /vagrant/source/scripts/ci/kernel_results.py export '
            '--path /tmp/joblens-gate-kernel-results.json')
if sys.argv[4:] != [expected]:
    sys.exit(8)
os.write(1, os.environ['GUEST_RESULT'].encode())
sys.exit(int(os.environ.get('SSH_EXIT', '0')))
""")
    fake.chmod(0o755)
    output = tmp_path / "received.json"
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env = dict(os.environ, PATH=str(binary) + os.pathsep + os.environ["PATH"], PYTHONDONTWRITEBYTECODE="1")
    return plan, output, evidence, env


def invoke(env, *args):
    return subprocess.run([sys.executable, str(SCRIPT), *map(str, args)],
                          capture_output=True, text=True, env=env, timeout=30)


def test_guest_result_is_retrieved_and_only_published_after_explicit_cleanup(transport):
    plan, output, evidence, env = transport
    env["GUEST_RESULT"] = json.dumps(PASS)
    result = invoke(env, "collect", "--plan", plan, "--output", output)
    assert result.returncode == 0, result.stderr
    assert json.loads(output.read_text()) == PASS
    assert not list(evidence.iterdir())  # no PASS before VM cleanup
    result = invoke(env, "publish", "--plan", plan, "--results", output, "--evidence-dir", evidence)
    assert result.returncode == 0, result.stderr
    assert {p.name for p in evidence.iterdir()} == {"kernel.events.json", "kernel.netns.json"}
    netns = json.loads((evidence / "kernel.netns.json").read_text())
    assert netns["test_processes"][0]["mode"] == "namespace-race"


@pytest.mark.parametrize("payload,exitcode", [
    ("", 0), ("not json", 0), ('{"kernel.events":0}', 0),
    ('{"kernel.events":0,"kernel.netns":77}', 0),
    ('{"kernel.events":0,"kernel.netns":true}', 0),
    ('{"kernel.events":0,"kernel.events":0,"kernel.netns":0}', 0),
    ('{"kernel.events":0,"kernel.netns":0,"extra":0}', 0),
    (json.dumps(PASS), 1),
])
def test_bad_or_missing_guest_results_are_never_published(transport, payload, exitcode):
    plan, output, evidence, env = transport
    env.update(GUEST_RESULT=payload, SSH_EXIT=str(exitcode))
    result = invoke(env, "collect", "--plan", plan, "--output", output)
    assert result.returncode != 0
    assert not output.exists() and not list(evidence.iterdir())


def test_guest_export_refuses_symlink_and_nonregular_paths(tmp_path):
    source = tmp_path / "results.json"
    source.write_text('{"kernel.events":0}')
    link = tmp_path / "link"
    link.symlink_to(source)
    result = invoke(os.environ, "export", "--path", source)
    assert result.returncode == 0 and result.stdout == source.read_text()
    assert invoke(os.environ, "export", "--path", link).returncode != 0
    assert invoke(os.environ, "export", "--path", tmp_path).returncode != 0


@pytest.mark.parametrize("damage", ["missing-race", "failed-process", "foreign-binary", "empty-processes", "escape", "root-scope"])
def test_transport_rechecks_real_process_and_namespace_evidence(transport, damage):
    plan, output, _, env = transport
    payload = json.loads(json.dumps(PASS))
    record = payload["kernel.netns"]
    if damage == "missing-race":
        record["test_processes"][0]["mode"] = "default"
    elif damage == "failed-process":
        record["test_processes"][0]["exit_code"] = 77
    elif damage == "foreign-binary":
        record["test_processes"][0]["binary"] = "/usr/bin/true"
    elif damage == "escape":
        record["test_processes"][0]["binary"] = "/tmp/check/../../usr/bin/true"
    elif damage == "root-scope":
        record["test_processes"][0]["scope"] = "/"
    else:
        record["test_processes"] = []
    env["GUEST_RESULT"] = json.dumps(payload)
    assert invoke(env, "collect", "--plan", plan, "--output", output).returncode != 0
    assert not output.exists()


def test_new_user_netns_without_required_mode_accepts_default_driver_result(transport):
    plan, output, _, env = transport
    data = json.loads(plan.read_text())
    data["required_checks"][1].pop("required_test_mode")
    plan.write_text(json.dumps(data))
    payload = json.loads(json.dumps(PASS))
    payload["kernel.netns"]["test_processes"][0]["mode"] = "default"
    env["GUEST_RESULT"] = json.dumps(payload)
    result = invoke(env, "collect", "--plan", plan, "--output", output)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("case", ["success", "missing", "ssh-failed", "destroy-failed"])
def test_vm_session_transfers_before_cleanup_and_only_publishes_after_success(tmp_path, case):
    root = ROOT
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"candidate_sha": "a" * 40, "required_checks": [
        {"id": "kernel.events", "slot": "kernel", "capability": "bpf"},
        {"id": "kernel.netns", "slot": "kernel", "capability": "user_netns", "required_test_mode": "namespace-race"}]}))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    tools = tmp_path / "bin"
    tools.mkdir()
    events = tmp_path / "events"
    state = tmp_path / "state"
    virsh = tools / "virsh"
    virsh.write_text('#!/bin/sh\ncase "$*" in *dumpxml*) printf "<domain type=\\047kvm\\047/>";; '
                     '*"list --name"*) [ ! -f "$STATE" ] || echo worker;; esac\nexit 0\n')
    virsh.chmod(0o755)
    vagrant = tools / "vagrant"
    vagrant.write_text(f"#!{sys.executable}\n" + """
import os, pathlib, sys
args = sys.argv[1:]
events = pathlib.Path(os.environ['EVENTS'])
event = ('ssh export' if args[0] == 'ssh' and 'kernel_results.py export' in args[-1]
         else ' '.join(args[:2]))
with events.open('a') as f: f.write(event + '\\n')
state = pathlib.Path(os.environ['STATE'])
if args[0] == 'up': state.touch()
elif args[0] == 'destroy':
    state.unlink(missing_ok=True)
    if os.environ['CASE'] == 'destroy-failed': sys.exit(1)
elif args[0] == 'ssh' and 'kernel_results.py export' in args[-1]:
    if os.environ['CASE'] == 'ssh-failed': sys.exit(1)
    if os.environ['CASE'] != 'missing': print(os.environ['PAYLOAD'], end='')
""")
    vagrant.chmod(0o755)
    env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"],
               EVENTS=str(events), STATE=str(state), CASE=case, PAYLOAD=json.dumps(PASS),
               PYTHONDONTWRITEBYTECODE="1")
    command = f'source "$1"; kernel_vm_session "$2" "$3" "$4" "$5"'
    session = ROOT / "scripts/ci/kernel_vm_session.sh"
    result = subprocess.run(["bash", "-euo", "pipefail", "-c", command, "_", str(session), str(root),
                             str(plan), str(evidence), str(tmp_path)], cwd=tmp_path, env=env,
                            capture_output=True, text=True, timeout=30)
    assert (result.returncode == 0) is (case == "success"), result.stdout + result.stderr
    lines = events.read_text().splitlines()
    assert lines.index("ssh worker") < lines.index("ssh export") < lines.index("destroy -f")
    assert bool(list(evidence.iterdir())) is (case == "success")
