"""Offline checks for bounded dnf retries used by VM provisioning."""

import os
from pathlib import Path
import shutil
import subprocess


ROOT = Path(__file__).resolve().parents[3]
HELPER = ROOT / "tests/integration/provisioning/dnf_retry.sh"


def run_retry(tmp_path, fail_times):
    tools = tmp_path / "tools"
    tools.mkdir()
    log = tmp_path / "attempts"
    dnf = tools / "dnf"
    dnf.write_text(
        "#!/usr/bin/env bash\n"
        f"count=$(wc -l < '{log}' 2>/dev/null || echo 0)\n"
        f"printf '%s\\n' \"$*\" >> '{log}'\n"
        f"if (( count < {fail_times} )); then exit 1; fi\n"
    )
    dnf.chmod(0o755)
    env = dict(os.environ, PATH=f"{tools}:{os.environ['PATH']}",
               DNF_RETRY_ATTEMPTS="3", DNF_RETRY_DELAY="0")
    result = subprocess.run(
        ["bash", "-c", f'source "{HELPER}" && dnf_install_retry epel-release'],
        env=env, capture_output=True, text=True, timeout=15)
    return result, log.read_text().splitlines() if log.exists() else []


def test_transient_failures_retry_until_install_succeeds(tmp_path):
    result, attempts = run_retry(tmp_path, fail_times=2)
    assert result.returncode == 0, result.stderr
    assert len(attempts) == 3 and all("epel-release" in line for line in attempts)
    assert "attempt 2/3" in result.stderr


def test_persistent_failure_fails_closed_after_bounded_attempts(tmp_path):
    result, attempts = run_retry(tmp_path, fail_times=9)
    assert result.returncode != 0
    assert len(attempts) == 3
    assert "attempt 3/3" in result.stderr
