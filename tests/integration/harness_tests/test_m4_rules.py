"""Offline checks that rule gates fail closed on missing observation or old rows."""

import importlib.util
import json
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests

from test_m3_collection_helpers import utils  # noqa: F401


PATH = Path(__file__).resolve().parents[1] / "test_cases/test_08_rule_engine_template.py"


def load_rule_module(monkeypatch, helpers=None):
    if helpers is None:
        helpers = SimpleNamespace(JobLensAPI=object, RemoteClient=object, retry_with_backoff=None,
                                  submit_condor_job=None, submit_slurm_job=None)
        for name in ("exact_job_record", "list_v2_jobs", "sample_offset", "wait_gate_attached", "wait_gate_job",
                     "wait_gate_samples", "wait_phase", "read_sample_increment"):
            setattr(helpers, name, None)
    monkeypatch.setitem(sys.modules, "utils", helpers)
    monkeypatch.setitem(sys.modules, "test_cases.utils", helpers)
    spec = importlib.util.spec_from_file_location("m4_rules", PATH)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def require_lua():
    executable = shutil.which("lua")
    if not executable:
        raise RuntimeError("Lua interpreter required for rule contract tests")
    return executable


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


def test_rule_gate_waits_for_trigger_again_after_loading_rule(utils, monkeypatch):
    rules = load_rule_module(monkeypatch, helpers=utils)
    monkeypatch.setattr(rules.uuid, "uuid4", lambda: SimpleNamespace(hex="abc123"))
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    restarts = 0
    ready_polls = 0
    discovery = {"capture_all": False, "auto_discovery_types": ["slurm"],
                 "last_scan_complete": True, "sources": [{"name": "slurm", "started": True}]}

    class InventoryReached(Exception):
        pass

    class Worker:
        def sudo(self, command, **kwargs):
            nonlocal restarts
            if command == "systemctl start joblens-trigger":
                restarts += 1
            if "--show-cursor" in command:
                return SimpleNamespace(stdout="-- cursor: cursor1\n")
            if "--after-cursor" in command:
                return SimpleNamespace(stdout="Stored rule 'integration-select-abc123'\n"
                                       "integration-abc123:42:true\n")
            if command.startswith("stat "):
                return SimpleNamespace(stdout="0\n")
            return SimpleNamespace(stdout="")

    class API:
        def get(self, path, **kwargs):
            nonlocal ready_polls
            if path == "/joblens/v2/status":
                if restarts == 2:
                    ready_polls += 1
                    if ready_polls == 1:
                        raise requests.ConnectionError("listener not bound") from ConnectionRefusedError()
                    if ready_polls == 2:
                        return SimpleNamespace(status_code=503, json=lambda: {"code": "not_ready"})
                return SimpleNamespace(status_code=200, json=lambda: discovery, text="")
            assert path == "/joblens/v2/jobs"
            if restarts == 2:
                if ready_polls < 3:
                    raise requests.ConnectionError("inventory queried before Trigger readiness")
                raise InventoryReached
            return SimpleNamespace(status_code=200, json=lambda: {"records": [], "next_cursor": None})

    workloads = iter(SimpleNamespace(native_id=job, identity={"JobNativeID": job}) for job in ("42", "43"))
    controller = SimpleNamespace(run=lambda *args, **kwargs: SimpleNamespace(stdout="PartitionName=debug OverSubscribe=YES:2"))
    with pytest.raises(InventoryReached):
        rules.test_rule_routes_only_selected_workloads("slurm", lambda *args, **kwargs: next(workloads),
                                                       controller, Worker(), API())
    assert restarts == 2 and ready_polls == 3


def test_generated_rule_returns_boolean_and_specific_collector(monkeypatch, tmp_path):
    executable = require_lua()
    rules = load_rule_module(monkeypatch)
    path = tmp_path / "condor_select.lua"
    path.write_text(rules._rule_for_exact_native_id("31.0", "abc123"))
    # This checks generated Lua syntax/contract only, not JobLens rule loading.
    program = ('local r = dofile(arg[1]); '
               'local yes, collectors = r.condition({JobNativeID="31.0",clusterName="pool",clusterTag="tag"}); '
               'local no = r.condition({JobNativeID="32.0",clusterName="pool",clusterTag="tag"}); '
               'assert(yes == true and collectors == "cpumem_collector" and no == false)')
    subprocess.run([executable, "-", str(path)], input=program, check=True, capture_output=True, text=True)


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


def test_rejection_window_requires_target_evaluation_without_admission_error(monkeypatch):
    rules = load_rule_module(monkeypatch)
    baseline = {"pass_count": 4, "not_admitted_by_rule": 2, "admission_errors": 0}
    complete = {"pass_count": 5, "not_admitted_by_rule": 3, "admission_errors": 0, "last_scan_complete": True}
    marker = "RuleEngine: [Lua] integration-abc:31.0:false"
    rules._assert_rejection_evidence(marker, "abc", "condor", "31.0", baseline, complete, [], [])
    # A prior target false is irrelevant when this observation window only
    # contains a different identity and a global rejection increment.
    with pytest.raises(AssertionError, match="target"):
        rules._assert_rejection_evidence("RuleEngine: [Lua] integration-abc:32.0:false", "abc", "condor", "31.0", baseline, complete, [], [])
    with pytest.raises(AssertionError, match="admission"):
        rules._assert_rejection_evidence(marker + "\nJobRegistry: admission evaluation failed for '31.0' (bad result)",
                                         "abc", "condor", "31.0", baseline, complete, [], [])
    with pytest.raises(AssertionError, match="admission"):
        rules._assert_rejection_evidence(marker, "abc", "condor", "31.0",
                                         dict(baseline, admission_errors=0),
                                         dict(complete, admission_errors=1), [], [])
    with pytest.raises(AssertionError, match="registered"):
        rules._assert_rejection_evidence(marker + "\nJobRegistry: created job instance 19 for condor '31.0'",
                                         "abc", "condor", "31.0", baseline, complete, [], [])
    with pytest.raises(AssertionError, match="identity"):
        rules._assert_rejection_evidence("RuleEngine: [Lua] integration-abc:31.0:false:wrong:namespace",
                                         "abc", "condor", "31.0", baseline, complete, [], [],
                                         identity={"clusterName": "pool", "clusterTag": "schedd"})


def test_rejection_window_rejects_summary_only_sample(monkeypatch):
    rules = load_rule_module(monkeypatch)
    baseline = {"pass_count": 4, "not_admitted_by_rule": 2, "admission_errors": 0}
    complete = {"pass_count": 5, "not_admitted_by_rule": 3, "admission_errors": 0, "last_scan_complete": True}
    with pytest.raises(AssertionError, match="sample"):
        rules._assert_rejection_evidence("RuleEngine: [Lua] integration-abc:31.0:false", "abc", "condor", "31.0",
                                         baseline, complete, [], [{"_job_id": 19, "summary": {"pid": 0}}],
                                         rejected_job_ids={19})


def test_reconcile_window_requires_new_target_marker_inside_completed_scan(monkeypatch):
    rules = load_rule_module(monkeypatch)
    identity = {"clusterName": "pool", "clusterTag": "schedd"}
    baseline = {"pass_count": 4, "not_admitted_by_rule": 2, "admission_errors": 0}
    complete = {"pass_count": 5, "not_admitted_by_rule": 3, "admission_errors": 0,
                "last_scan_start_ms": 2000, "last_scan_success_ms": 3000, "last_scan_complete": True}
    def line(usec, native="31.0"):
        return json.dumps({"__REALTIME_TIMESTAMP": str(usec),
                           "MESSAGE": f"RuleEngine: [Lua] integration-abc:{native}:false:pool:schedd:"})
    assert not rules._current_scan_contains_target(line(1750000), "abc", "31.0", identity, complete, 1500)
    rules._assert_reconcile_window(line(2500000), "abc", "condor", "31.0", identity, baseline, complete, 1500)
    assert rules._current_scan_contains_target(line(2500000), "abc", "31.0", identity, complete, 1500)
    assert not rules._current_scan_contains_target(line(1700000), "abc", "31.0", identity, complete, 1500)
    assert not rules._current_scan_contains_target(line(3500000), "abc", "31.0", identity, complete, 1500)
    with pytest.raises(AssertionError, match="window"):
        rules._assert_reconcile_window(line(1700000), "abc", "condor", "31.0", identity, baseline, complete, 1500)
    with pytest.raises(AssertionError, match="window"):
        rules._assert_reconcile_window(line(3500000), "abc", "condor", "31.0", identity, baseline, complete, 1500)
    with pytest.raises(AssertionError, match="window"):
        rules._assert_reconcile_window(line(2500000, "32.0"), "abc", "condor", "31.0", identity, baseline, complete, 1500)
    with pytest.raises(AssertionError, match="admission"):
        rules._assert_reconcile_window(line(2500000) + "\n" + json.dumps({
            "__REALTIME_TIMESTAMP": "2600000", "MESSAGE": "JobRegistry: admission evaluation failed for '31.0'"}),
            "abc", "condor", "31.0", identity, baseline, complete, 1500)


def test_early_registered_summary_is_not_hidden_by_later_empty_inventory(monkeypatch):
    rules = load_rule_module(monkeypatch)
    baseline = {"pass_count": 4, "not_admitted_by_rule": 2, "admission_errors": 0}
    complete = {"pass_count": 5, "not_admitted_by_rule": 3, "admission_errors": 0, "last_scan_complete": True}
    full_log = ("JobRegistry: created job instance 19 for condor '31.0'\n"
                "RuleEngine: [Lua] integration-abc:31.0:false:pool:schedd:")
    with pytest.raises(AssertionError, match="sample"):
        rules._assert_rejection_evidence(full_log, "abc", "condor", "31.0", baseline, complete,
                                         [], [{"_job_id": 19, "summary": {"pid": 0}}],
                                         identity={"clusterName": "pool", "clusterTag": "schedd"})


def test_slurm_cross_job_pid_in_accepted_sample_remains_failure(monkeypatch):
    rules = load_rule_module(monkeypatch)
    accepted_sample = {"_job_id": 7, "process_data": [{"pid": 23556, "starttime": 10},
                                                         {"pid": 23765, "starttime": 20}]}
    with pytest.raises(AssertionError, match="rejected process"):
        rules._assert_no_rejected_process_samples([accepted_sample], [{"pid": 23765, "start_ticks": 20}])


@pytest.mark.parametrize("name,job,expected", [
    ("CONDOR_RULE_CODE", {"subtype": "Condor", "sub_attr": {"cluster_id": 3}}, True),
    ("SLURM_RULE_CODE", {"subtype": "Slurm", "sub_attr": {"job_id": 3}}, True),
    ("CONDOR_NATIVE_ID_RULE_CODE", {"JobNativeID": "3.0"}, True),
    ("SANDBOX_LOAD_RULE_CODE", {}, True),
    ("CONDOR_RULE_CODE", {"subtype": "Slurm", "sub_attr": {"cluster_id": 3}}, False),
    ("SLURM_RULE_CODE", {"subtype": "Condor", "sub_attr": {"job_id": 3}}, False),
    ("CONDOR_NATIVE_ID_RULE_CODE", {"JobNativeID": ""}, False),
])
def test_selected_legacy_rule_returns_bool_and_collector_in_sandbox(monkeypatch, tmp_path, name, job, expected):
    executable = require_lua()
    rules = load_rule_module(monkeypatch)
    path = tmp_path / "rule.lua"
    path.write_text(getattr(rules, name))
    # Construct Lua values directly; standard Lua with io/require/load removed
    # matches the relevant restricted surface and exercises actual source text.
    def lua(value):
        if isinstance(value, dict):
            return "{" + ",".join(f"{key}={lua(item)}" for key, item in value.items()) + "}"
        return json.dumps(value)
    program = (f'local r=dofile(arg[1]); io=nil; require=nil; load=nil; '
               f'local yes, collector=r.condition({lua(job)}); '
               f'assert(type(yes)=="boolean" and yes=={str(expected).lower()} and collector=="cpumem_collector")')
    subprocess.run([executable, "-", str(path)], input=program, check=True, text=True, capture_output=True)


def test_legacy_forbidden_io_rule_errors_without_writing(monkeypatch, tmp_path):
    executable = require_lua()
    rules = load_rule_module(monkeypatch)
    path = tmp_path / "rule.lua"
    path.write_text(rules.SANDBOX_WRITE_RULE_CODE)
    program = ('local r=dofile(arg[1]); io=nil; '
               'local ok=pcall(function() r.condition({}) end); assert(not ok)')
    subprocess.run([executable, "-", str(path)], input=program, check=True, text=True, capture_output=True)


def test_missing_lua_is_an_error_not_a_skip(monkeypatch):
    monkeypatch.setattr(shutil, "which", lambda name: None)
    with pytest.raises(RuntimeError, match="Lua interpreter required"):
        require_lua()


def test_legacy_rule_sudo_keeps_compound_operations_inside_shell(monkeypatch):
    rules = load_rule_module(monkeypatch)
    commands = []
    class Worker:
        def sudo(self, command, **kwargs):
            commands.append(command)
    rules._write_rules(Worker(), {"condor_test.lua": "return {}"})
    assert len(commands) == 2
    assert commands[0].startswith("mkdir -p ")
    parts = shlex.split(commands[1])
    assert parts[:2] == ["sh", "-c"] and len(parts) == 3


@pytest.mark.parametrize("first,second", [
    ("CONDOR_OWNER_RULE_CODE", "CONDOR_NATIVE_ID_RULE_CODE"),
    ("SANDBOX_REQUIRE_OS_RULE_CODE", "SANDBOX_LOAD_RULE_CODE"),
])
def test_first_rule_rejects_after_observation_and_second_accepts(monkeypatch, tmp_path, first, second):
    executable = require_lua()
    rules = load_rule_module(monkeypatch)
    paths = []
    for name in (first, second):
        path = tmp_path / (name + ".lua")
        path.write_text(getattr(rules, name))
        paths.append(path)
    program = ('local a=dofile(arg[1]); local b=dofile(arg[2]); io=nil; require=nil; load=nil; '
               'local j={subtype="Condor",sub_attr={owner="alice"},JobNativeID="31.0"}; '
               'local ok, v=pcall(a.condition,j); assert(ok and v==false); '
               'local ok2, v2, c=pcall(b.condition,j); assert(ok2 and v2==true and c=="cpumem_collector")')
    subprocess.run([executable, "-", *(str(p) for p in paths)], input=program,
                   check=True, text=True, capture_output=True)
