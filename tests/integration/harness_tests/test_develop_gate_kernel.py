"""The kernel adapter dispatches declared capabilities and never accepts 77."""

import json
import os
import subprocess
import sys

import pytest

from test_develop_gate import ROOT, repo


@pytest.mark.parametrize("rc", [0, 77, 1])
def test_kernel_guest_runs_user_netns_with_required_flags(repo, tmp_path, rc):
    root, _ = repo
    runner = root / "tests/integration/run_kernel_test.sh"
    runner.write_text('#!/bin/sh\nprintf "%s %s\\n" "$JOBLENS_REQUIRE_NETNS" "$JOBLENS_SYSCALL_TRACE" > "$MARKER"\n'
                      'export PATH="$FIXTURE_PATH:$PATH"\ntimeout 5 "$TEST_BINARY"\nexit "$RESULT"\n')
    binary = tmp_path / "fixture-test"
    subprocess.run(["cc", "-x", "c", "-o", str(binary), "-"], input="int main(void) { return 0; }\n", text=True, check=True)
    unshare = tmp_path / "unshare"
    unshare.write_text("#!/bin/sh\nexit 0\n")
    unshare.chmod(0o755)
    import yaml
    catalog_file = root / "tests/gate/catalog.yaml"
    catalog = yaml.safe_load(catalog_file.read_text())
    for row in catalog["checks"]:
        if row["id"] == "kernel.event":
            row["capability"] = "user_netns"
            row["needs_build"] = False
    catalog_file.write_text(yaml.safe_dump(catalog))
    selected = tmp_path / "selected.json"
    selected.write_text(json.dumps(["kernel.event"]))
    output = tmp_path / "result.json"
    marker = tmp_path / "marker"
    env = dict(os.environ, MARKER=str(marker), RESULT=str(rc), TEST_BINARY=str(binary), FIXTURE_PATH=str(tmp_path),
               PATH=str(tmp_path) + os.pathsep + os.environ["PATH"])
    result = subprocess.run([sys.executable, str(ROOT / "scripts/ci/kernel_guest.py"), str(root),
                             str(selected), str(output)], env=env, capture_output=True, text=True)
    assert marker.read_text().strip() == "1 0"
    assert (result.returncode == 0) is (rc == 0)
    assert json.loads(output.read_text())["kernel.event"] == rc


def test_kernel_preparation_success_without_test_process_is_not_passing(repo, tmp_path):
    root, _ = repo
    import yaml
    path = root / "tests/gate/catalog.yaml"
    catalog = yaml.safe_load(path.read_text())
    for row in catalog["checks"]:
        if row["id"] == "kernel.event":
            row.update(capability="user_netns", needs_build=False)
    path.write_text(yaml.safe_dump(catalog))
    (root / "tests/integration/run_kernel_test.sh").write_text("#!/bin/sh\necho preparation-only\n")
    selected = tmp_path / "selected.json"
    selected.write_text('["kernel.event"]')
    unshare = tmp_path / "unshare"
    unshare.write_text("#!/bin/sh\nexit 0\n")
    unshare.chmod(0o755)
    result = subprocess.run([sys.executable, str(ROOT / "scripts/ci/kernel_guest.py"), str(root),
                             str(selected), str(tmp_path / "output.json")], capture_output=True, text=True,
                            env=dict(os.environ, PATH=str(tmp_path) + os.pathsep + os.environ["PATH"]))
    assert result.returncode != 0


def test_timeout_shim_recognizes_unshare_namespace_test_binary(tmp_path):
    binary = tmp_path / "test"
    subprocess.run(["cc", "-x", "c", "-o", str(binary), "-"], input="int main(void) { return 0; }\n", text=True, check=True)
    shim = tmp_path / "timeout"
    subprocess.run(["cc", "-std=c99", "-Wall", "-Werror", str(ROOT / "tests/integration/gate_timeout.c"),
                    "-o", str(shim)], check=True)
    events = tmp_path / "events"
    events.touch()
    env = dict(os.environ, JOBLENS_KERNEL_HANDSHAKE=str(events))
    # The host may disallow namespaces: only the ELF recognition and actual
    # child exit status are tested here, not successful kernel execution.
    result = subprocess.run([str(shim), "5", "unshare", "--user", "--map-root-user", str(binary), "--namespace-race"],
                            env=env, capture_output=True)
    assert events.read_text().splitlines() == ["start", f"finish {result.returncode}"]


def test_kernel_vm_wrapper_prepares_shared_guest_permissions(repo, tmp_path):
    # Real wrapper, stub external VM tools; stop at vagrant up before starting a VM.
    root, base = repo
    from test_develop_gate import candidate, classify
    sha = candidate(repo, "config/config.example.yaml")
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(classify(repo, sha)))
    (root / "scripts/ci").mkdir(parents=True)
    import shutil
    for name in ("develop_gate.py", "gate_catalog.py", "run_kernel_vm.sh"):
        shutil.copyfile(ROOT / "scripts/ci" / name, root / "scripts/ci" / name)
    # Add the copied code to the candidate so the wrapper's clean check holds.
    from test_develop_gate import commit
    new_sha = commit(root, "gate code")
    plan.write_text(json.dumps(classify((root, sha), new_sha)))
    (root / "tests/integration/Vagrantfile.template").write_text("fixture\n")
    # The template also belongs to the candidate.
    final = commit(root, "template")
    plan.write_text(json.dumps(classify((root, new_sha), final)))
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "virsh").write_text("#!/bin/sh\nexit 0\n")
    (tools / "vagrant").write_text("#!/bin/sh\nif [ \"$1\" = up ]; then stat -c '%a %n' . output > \"$MARKER\"; exit 1; fi\nexit 0\n")
    for file in tools.iterdir():
        file.chmod(0o755)
    marker = tmp_path / "permissions"
    fake_timeout = tools / "timeout"
    fake_timeout.write_text('#!/bin/sh\nwhile [ "$1" != "vagrant" ] && [ "$1" != "virsh" ]; do shift; done\nexec "$@"\n')
    fake_timeout.chmod(0o755)
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    env = dict(os.environ, RUNNER_TEMP=str(tmp_path), MARKER=str(marker),
               PATH=str(tools) + os.pathsep + os.environ["PATH"], PYTHONDONTWRITEBYTECODE="1")
    result = subprocess.run(["bash", str(root / "scripts/ci/run_kernel_vm.sh"), str(plan), str(evidence)],
                            cwd=tmp_path, env=env, capture_output=True, text=True)
    assert result.returncode != 0
    assert marker.read_text().splitlines() == ["755 .", "777 output"]
