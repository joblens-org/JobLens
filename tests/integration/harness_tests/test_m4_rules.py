"""Offline checks that rule gates fail closed on missing observation or old rows."""

import importlib.util
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


PATH = Path(__file__).resolve().parents[1] / "test_cases/test_08_rule_engine_template.py"


def load_rule_module(monkeypatch):
    fake = SimpleNamespace(JobLensAPI=object, RemoteClient=object, retry_with_backoff=None,
                           submit_condor_job=None, submit_slurm_job=None)
    monkeypatch.setitem(sys.modules, "utils", fake)
    monkeypatch.setitem(sys.modules, "test_cases.utils", fake)
    for name in ("exact_job_record", "list_v2_jobs", "sample_offset", "wait_gate_attached", "wait_gate_job",
                 "wait_gate_samples", "wait_phase", "read_sample_increment"):
        setattr(fake, name, None)
    spec = importlib.util.spec_from_file_location("m4_rules", PATH)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def test_rule_gate_rejects_stale_start_but_accepts_completed_scan_fallback(monkeypatch):
    rules = load_rule_module(monkeypatch)
    status = {"capture_all": False, "auto_discovery_types": ["condor", "slurm"],
              "last_scan_complete": True, "sources": [{"name": "condor", "started": False}],
              "pass_count": 4, "not_admitted_by_rule": 2}
    api = SimpleNamespace(get=lambda path: SimpleNamespace(status_code=200, json=lambda: status, text=""))
    assert rules._discovery_status(api, "condor") == status
    with pytest.raises(AssertionError, match="pre-existing"):
        rules._assert_unregistered([{"scheduler_type": "condor", "JobNativeID": "3.0"}],
                                   {"scheduler_type": "condor", "JobNativeID": "3.0"})
    with pytest.raises(AssertionError, match="pre-existing"):
        rules._assert_unregistered([{"scheduler_type": "slurm", "JobNativeID": "7", "step_id": "batch"}],
                                   {"scheduler_type": "slurm", "JobNativeID": "7", "step_id": "1"})


def test_generated_rule_returns_boolean_and_specific_collector(monkeypatch, tmp_path):
    if not shutil.which("lua"):
        pytest.skip("optional standalone Lua interpreter is unavailable")
    rules = load_rule_module(monkeypatch)
    path = tmp_path / "condor_select.lua"
    path.write_text(rules._rule_for_exact_native_id("31.0", "abc123"))
    # This checks generated Lua syntax/contract only, not JobLens rule loading.
    program = ('local r = dofile(arg[1]); '
               'local yes, collectors = r.condition({JobNativeID="31.0"}); '
               'local no = r.condition({JobNativeID="32.0"}); '
               'assert(yes == true and collectors == "cpumem_collector" and no == false)')
    subprocess.run(["lua", "-", str(path)], input=program, check=True, capture_output=True, text=True)


@pytest.mark.parametrize("configured,ok", [("OverSubscribe=YES:2", True),
                                         ("OverSubscribe=YES:1", False),
                                         ("OverSubscribe=NO", False)])
def test_slurm_partition_preflight_requires_two_explicit_shares(monkeypatch, configured, ok):
    rules = load_rule_module(monkeypatch)
    controller = SimpleNamespace(run=lambda *args, **kwargs: SimpleNamespace(stdout=f"PartitionName=debug {configured} State=UP"))
    if ok:
        rules._require_slurm_pair_partition(controller)
    else:
        with pytest.raises(AssertionError, match="OverSubscribe"):
            rules._require_slurm_pair_partition(controller)


def test_missing_m3_r1_fails_before_submitting_a_rule_job(monkeypatch):
    rules = load_rule_module(monkeypatch)
    sys.modules["utils"].start_gate_workload = lambda controller, worker, scheduler, duration: None
    def forbidden(*args, **kwargs):
        raise AssertionError("must not submit")
    with pytest.raises(RuntimeError, match="M3 R1"):
        rules.test_rule_routes_only_selected_workloads("condor", forbidden, object(), object(), object())


def test_rule_probe_and_heredoc_run_inside_the_sudo_shell(monkeypatch):
    rules = load_rule_module(monkeypatch)
    calls = []
    def sudo(command, **kwargs):
        calls.append(command)
        # Fabric prepends sudo to the command: shell operators outside sh -c
        # would run in the unprivileged remote shell or be treated as binaries.
        if "<<" in command or command.startswith("if "):
            parts = shlex.split(command)
            assert parts[:2] == ["sh", "-c"] and len(parts) == 3
        return SimpleNamespace(stdout="")
    worker = SimpleNamespace(sudo=sudo)
    assert rules._existing_gate_rules(worker) == ""
    # The exact old shell command is rejected for the same reason as Fabric's
    # unprivileged redirection, independent of the new helper's existence.
    with pytest.raises(AssertionError):
        sudo("cat > /root/rule.lua <<'EOF'\nreturn {}\nEOF\n")
    with pytest.raises(AssertionError):
        sudo("if test -d /root; then find /root; fi")
    assert rules._write_selected_rule(worker, "condor", "abc", "return {}") == (
        "/var/JobLens/integration-rules/condor_select_abc.lua")
    assert any("find " in call for call in calls)
    assert any("cat >" in call for call in calls)
