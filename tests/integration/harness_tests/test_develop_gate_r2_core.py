"""Regress hosted EL9 compile flags and root-only FileWriter path safety."""

import os
from pathlib import Path
import subprocess

import pytest

from test_develop_gate import ROOT


@pytest.mark.parametrize("runner,args", [
    ("run_execution_tests.sh", ["--suite", "executor"]),
    ("run_execution_tests.sh", ["--suite", "poller"]),
    ("run_scheduler_tests.sh", []),
    ("run_group_fields_test.sh", []),
])
def test_standalone_compilation_inherits_actual_ninja_defines(tmp_path, runner, args):
    tools = tmp_path / "bin"
    tools.mkdir()
    build = tmp_path / "build"
    build.mkdir()
    ninja = tools / "ninja"
    ninja.write_text('#!/bin/sh\nprintf "%s\\n" '
                     '"c++ -DSPDLOG_FMT_EXTERNAL -DJOBLENS_FIXTURE=7 -c src/main.cpp -o CMakeFiles/JobLens.dir/src/main.cpp.o" '
                     '"c++ CMakeFiles/JobLens.dir/src/main.cpp.o -o JobLens -lfixture"\n')
    ninja.chmod(0o755)
    compiler = tools / "c++"
    compiler.write_text('#!/bin/bash\n'
                        'printf "%s\\n" "$*" >> "$CAPTURE"\n'
                        'seen_a=0; seen_b=0\n'
                        'for arg in "$@"; do [[ "$arg" != -DSPDLOG_FMT_EXTERNAL ]] || seen_a=1; '
                        '[[ "$arg" != -DJOBLENS_FIXTURE=7 ]] || seen_b=1; done\n'
                        '((seen_a && seen_b)) || { echo "missing Ninja defines" >&2; exit 86; }\n'
                        'exit 87\n')
    compiler.chmod(0o755)
    capture = tmp_path / "capture"
    env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"],
               CXX=str(compiler), CAPTURE=str(capture), SKIP_BUILD="1")
    result = subprocess.run(["bash", str(ROOT / "tests/integration" / runner), str(build), *args],
                            env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode == 87, result.stdout + result.stderr
    assert "-DSPDLOG_FMT_EXTERNAL" in capture.read_text()
    assert "-DJOBLENS_FIXTURE=7" in capture.read_text()
