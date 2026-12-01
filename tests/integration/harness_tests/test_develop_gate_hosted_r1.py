"""Offline regressions for the two observed hosted-run environment failures."""

import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys

import pytest
import yaml

from test_develop_gate import ROOT


def workflow_step(job, name):
    data = yaml.load((ROOT / ".github/workflows/develop-gate.yml").read_text(), Loader=yaml.BaseLoader)
    return next(step["run"] for step in data["jobs"][job]["steps"] if step.get("name") == name)


def executable(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\nset -eu\n" + body + "\n")
    path.chmod(0o755)


@pytest.mark.parametrize("job,step_name", [
    ("core_fast", "Build and execute selected native suites"),
    ("rpm_el9", "Build and verify one unified RPM"),
])
def test_el9_container_installs_git_before_candidate_git_operations(tmp_path, job, step_name):
    """A base image without git must get it before either container uses it."""
    script = workflow_step(job, step_name)
    start = script.index("docker run")
    end = script.index("\n'", start) + 2
    tokens = shlex.split(script[start:end])
    assert tokens[-3:-1] == ["bash", "-c"]
    workspace = tmp_path / "workspace"
    gate = tmp_path / "gate"
    workspace.mkdir()
    gate.mkdir()
    tools = tmp_path / "tools"
    installed = tmp_path / "git-installed"
    git_called = tmp_path / "git-called"
    finished = tmp_path / "finished"
    executable(tools / "dnf", 'for arg in "$@"; do case "$arg" in git|git-core) : > "$INSTALLED";; esac; done')
    executable(tools / "git", '[ -f "$INSTALLED" ] || { echo "git: command not found" >&2; exit 127; }\n: > "$GIT_CALLED"')
    executable(tools / "cmake", ":")
    executable(tools / "python3", ': > "$FINISHED"')
    executable(workspace / "scripts/install-deps.sh", ":")
    executable(workspace / "tests/integration/run_gate_core.sh", ': > "$FINISHED"')
    executable(workspace / "scripts/build-unified-rpm.sh",
               'mkdir -p "$HOME/rpmbuild/RPMS/x86_64"\nprintf fixture > "$HOME/rpmbuild/RPMS/x86_64/joblens-1.rpm"')
    executable(workspace / "scripts/verify-unified-rpm.sh", '[ -f "$1" ]')
    (gate / "candidate").mkdir()
    (gate / "rpm-evidence").mkdir()
    container = tokens[-1].replace("/gate/", str(gate) + "/")
    container = container.replace("/workspace", str(workspace)).replace("/checkout", str(workspace))
    env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"],
               INSTALLED=str(installed), GIT_CALLED=str(git_called), FINISHED=str(finished))
    result = subprocess.run(["/bin/bash", "-c", container], cwd=workspace, env=env,
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
    assert git_called.is_file() and finished.is_file()


def test_trigger_wrapper_runs_as_runner_and_leaves_owned_pytest_basetemp(tmp_path):
    """Run the actual generated wrapper with a Docker boundary double, not a VM."""
    script = workflow_step("python_fast", "Run Python checks in EL9 Python 3.9 and modern harness Python")
    line = next(line for line in script.splitlines() if line.startswith("printf ") and 'trigger-python"' in line)
    tools = tmp_path / "tools"
    tools.mkdir()
    trace = tmp_path / "docker.json"
    docker = tools / "docker"
    docker.write_text(f"#!{sys.executable}\n" + """
import json, os, sys
args = sys.argv[1:]
with open(os.environ['TRACE'], 'w') as out:
    json.dump({'args': args, 'pycache': os.environ.get('PYTHONPYCACHEPREFIX')}, out)
index = args.index('/opt/trigger-venv/bin/python')
os.execv(sys.executable, [sys.executable, *args[index + 1:]])
""")
    docker.chmod(0o755)
    env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"], RUNNER_TEMP=str(tmp_path),
               TRACE=str(trace), PYTHONDONTWRITEBYTECODE="1", PYTHONPYCACHEPREFIX=str(tmp_path / "cache"))
    setup = subprocess.run(["/bin/bash", "-c", line], env=env, capture_output=True, text=True)
    assert setup.returncode == 0, setup.stderr
    wrapper = tmp_path / "trigger-python"
    wrapper.chmod(0o755)
    test_file = tmp_path / "test_owned.py"
    test_file.write_text("def test_owned(tmp_path):\n    (tmp_path / 'evidence').write_text('ok')\n")
    basetemp = tmp_path / "jlg" / "t"
    basetemp.parent.mkdir()
    junit = tmp_path / "external.xml"
    result = subprocess.run([str(wrapper), "-m", "pytest", "-q", "-p", "no:cacheprovider",
                             "--basetemp", str(basetemp), "--junitxml", str(junit), str(test_file)],
                            env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
    observed = json.loads(trace.read_text())
    args = observed["args"]
    assert args[:3] == ["exec", "--user", f"{os.getuid()}:{os.getgid()}"]
    assert any(args[i:i + 2] == ["-e", "PYTHONPYCACHEPREFIX"] for i in range(len(args) - 1))
    assert observed["pycache"] == env["PYTHONPYCACHEPREFIX"]
    assert basetemp.stat().st_uid == os.getuid() and basetemp.stat().st_gid == os.getgid()
    assert junit.stat().st_size > 0
    shutil.rmtree(basetemp.parent)
    assert not basetemp.exists()


def test_python_host_installs_real_lua_before_harness():
    script = workflow_step("python_fast", "Run Python checks in EL9 Python 3.9 and modern harness Python")
    install = next(line for line in script.splitlines() if line.startswith("sudo apt-get install"))
    assert "lua5.4" in shlex.split(install)
    assert "command -v lua" in script
