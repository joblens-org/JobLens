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
            row.update(capability="user_netns", needs_build=False)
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
