"""Kernel adapters require the real driver and capability-specific completion."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest
import yaml

from test_develop_gate import ROOT, repo


@pytest.fixture
def kernel_fixture(repo, tmp_path):
    root, _ = repo
    for name in ("gate_core_test.sh", "gate_core_test.py"):
        shutil.copyfile(ROOT / "tests/integration" / name, root / "tests/integration" / name)
    path = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(path.read_text())
    for row in data["checks"]:
        if row["id"] == "kernel.event":
            row.update(capability="user_netns", needs_build=False, required_test_mode="namespace-race")
    path.write_text(yaml.safe_dump(data))
    tools = tmp_path / "tools"
    tools.mkdir()
    unshare = tools / "unshare"
    unshare.write_text("#!/bin/sh\nif [ \"$3\" = --net ]; then exit 0; fi\nshift 2\nexec \"$@\"\n")
    unshare.chmod(0o755)
    selected = tmp_path / "selected.json"
    selected.write_text('["kernel.event"]')
    output = tmp_path / "results.json"
    env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"],
               PYTHONDONTWRITEBYTECODE="1")
    return root, selected, output, env


def execute(fixture):
    root, selected, output, env = fixture
    return subprocess.run([sys.executable, str(ROOT / "scripts/ci/kernel_guest.py"), str(root),
                           str(selected), str(output)], env=env, capture_output=True, text=True, timeout=30)


def write_runner(root, body):
    runner = root / "tests/integration/run_kernel_test.sh"
    runner.write_text('#!/bin/bash\nset -euo pipefail\nroot=$(cd "$(dirname "$0")/../.." && pwd)\n'
                      'source "$root/tests/integration/gate_core_test.sh"\n' + body + '\n')


def compiled_fixture(root):
    source = root / "tests/integration/fixture_test.c"
    source.write_text('int main(int argc, char **argv) { (void)argc; (void)argv; return 0; }\n')


@pytest.mark.parametrize("body", [
    'echo preparation-only',
    'timeout 5 /usr/bin/true',
    'gate_run_test 5 /usr/bin/true',
    'work=$(mktemp -d); cc "$root/tests/integration/fixture_test.c" -o "$work/test"; gate_run_test 5 "$work/test"',
])
def test_preparation_or_ordinary_net_test_cannot_replace_namespace_race(kernel_fixture, body):
    root, _, _, _ = kernel_fixture
    compiled_fixture(root)
    write_runner(root, body)
    result = execute(kernel_fixture)
    assert result.returncode != 0, result.stdout + result.stderr


@pytest.mark.parametrize("rc", [0, 77, 1])
def test_user_netns_requires_explicit_race_handshake_and_propagates_exit(kernel_fixture, rc):
    root, _, output, _ = kernel_fixture
    compiled_fixture(root)
    write_runner(root, '[[ "$JOBLENS_REQUIRE_NETNS" == 1 && "$JOBLENS_SYSCALL_TRACE" == 0 ]]\n'
                      'work=$(mktemp -d)\ncc "$root/tests/integration/fixture_test.c" -o "$work/test"\n'
                      'gate_run_test 5 "$work/test"\n'
                      'JOBLENS_GATE_TEST_MODE=namespace-race gate_run_test 5 "$work/test" --namespace-race\n'
                      f'exit {rc}')
    result = execute(kernel_fixture)
    assert (result.returncode == 0) is (rc == 0), result.stdout + result.stderr
    assert json.loads(output.read_text())["kernel.event"]["exit_code"] == rc


def test_driver_executes_namespace_race_inside_unshare_before_recording(kernel_fixture):
    root, _, output, env = kernel_fixture
    source = root / "tests/integration/fixture_test.c"
    source.write_text('#include <stdlib.h>\n#include <string.h>\nint main(int n,char **v){'
                      'return n==2 && !strcmp(v[1],"--namespace-race") && getenv("INSIDE_UNSHARE") ? 0 : 19;}\n')
    unshare = Path(env["PATH"].split(os.pathsep)[0]) / "unshare"
    unshare.write_text('#!/bin/sh\nif [ "$3" = --net ]; then exit 0; fi\n'
                       'shift 2\nexport INSIDE_UNSHARE=1\nexec "$@"\n')
    write_runner(root, 'work=$(mktemp -d)\ncc "$root/tests/integration/fixture_test.c" -o "$work/test"\n'
                      'JOBLENS_GATE_TEST_MODE=namespace-race gate_run_test 5 "$work/test" --namespace-race')
    result = execute(kernel_fixture)
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(output.read_text())["kernel.event"]["test_processes"][-1]["mode"] == "namespace-race"


@pytest.mark.parametrize("binary", ["/tmp/../usr/bin/true", "link", "outside"])
def test_foreign_test_binary_is_not_executed_or_accepted(kernel_fixture, tmp_path, binary):
    root, _, _, _ = kernel_fixture
    outside = tmp_path / "outside-test"
    subprocess.run(["cc", "-x", "c", "-o", str(outside), "-"],
                   input="int main(void) { return 0; }\n", text=True, check=True)
    target = {"/tmp/../usr/bin/true": "/tmp/../usr/bin/true", "link": "$work/test-link",
              "outside": str(outside)}[binary]
    write_runner(root, 'work=$(mktemp -d)\nln -s /usr/bin/true "$work/test-link"\n'
                      f'JOBLENS_GATE_TEST_MODE=namespace-race gate_run_test 5 "{target}" --namespace-race')
    result = execute(kernel_fixture)
    assert result.returncode != 0, result.stdout + result.stderr


def test_new_user_netns_check_without_special_mode_executes_in_unshare(kernel_fixture):
    root, _, output, env = kernel_fixture
    source = root / "tests/integration/fixture_test.c"
    source.write_text('#include <stdlib.h>\nint main(void){return getenv("INSIDE_UNSHARE") ? 0 : 19;}\n')
    unshare = Path(env["PATH"].split(os.pathsep)[0]) / "unshare"
    unshare.write_text('#!/bin/sh\nif [ "$3" = --net ]; then exit 0; fi\n'
                       'shift 2\nexport INSIDE_UNSHARE=1\nexec "$@"\n')
    # A newly registered user_netns suite is not automatically a namespace-race suite.
    catalog = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(catalog.read_text())
    for row in data["checks"]:
        if row["id"] == "kernel.event":
            row.pop("required_test_mode", None)
    catalog.write_text(yaml.safe_dump(data))
    write_runner(root, 'work=$(mktemp -d)\ncc "$root/tests/integration/fixture_test.c" -o "$work/test"\n'
                      'gate_run_test 5 "$work/test"')
    result = execute(kernel_fixture)
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(output.read_text())["kernel.event"]["test_processes"][0]["mode"] == "default"


def test_driver_accepts_existing_executable_in_declared_private_build_dir(kernel_fixture, tmp_path):
    root, _, output, env = kernel_fixture
    tools = Path(env["PATH"].split(os.pathsep)[0])
    cmake = tools / "cmake"
    cmake.write_text('#!/bin/sh\nif [ "$1" = --preset ]; then '
                     'mkdir -p "$4"; printf "int main(void){return 0;}\\n" | cc -x c -o "$4/test" -; fi\n')
    cmake.chmod(0o755)
    catalog = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(catalog.read_text())
    for row in data["checks"]:
        if row["id"] == "kernel.event":
            row["needs_build"] = True
            row.pop("required_test_mode", None)
    catalog.write_text(yaml.safe_dump(data))
    write_runner(root, 'gate_run_test 5 "$1/test"')
    result = execute(kernel_fixture)
    assert result.returncode == 0, result.stdout + result.stderr
    process = json.loads(output.read_text())["kernel.event"]["test_processes"][0]
    assert "/build/test" in process["binary"]


def test_invalid_driver_call_cannot_be_hidden_by_later_success(kernel_fixture):
    root, _, _, _ = kernel_fixture
    compiled_fixture(root)
    write_runner(root, 'gate_run_test 5 /usr/bin/true || true\n'
                      'work=$(mktemp -d)\ncc "$root/tests/integration/fixture_test.c" -o "$work/test"\n'
                      'JOBLENS_GATE_TEST_MODE=namespace-race gate_run_test 5 "$work/test" --namespace-race')
    result = execute(kernel_fixture)
    assert result.returncode != 0, result.stdout + result.stderr
