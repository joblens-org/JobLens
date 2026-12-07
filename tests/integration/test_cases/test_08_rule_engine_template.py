from __future__ import annotations

import re
import json
import shlex
import time
import uuid
from collections.abc import Callable
from typing import cast

import pytest
import utils
from utils import (list_v2_jobs, sample_offset, wait_gate_attached,
                   wait_gate_job, wait_gate_samples, wait_phase, read_sample_increment)

try:
    from utils import (
        JobLensAPI,
        RemoteClient,
        retry_with_backoff,
        submit_condor_job,
        submit_slurm_job,
    )
except ModuleNotFoundError:
    from tests.integration.test_cases.utils import (
        JobLensAPI,
        RemoteClient,
        retry_with_backoff,
        submit_condor_job,
        submit_slurm_job,
    )


RULES_DIR = "/var/JobLens/integration-rules"
CONDOR_RULE = f"{RULES_DIR}/condor_job_template.lua"
SLURM_RULE = f"{RULES_DIR}/slurm_job_template.lua"
RULE_COLLECTOR = "cpumem_collector"
SANDBOX_WRITE_PROBE = "/tmp/joblens_rule_engine_sandbox_write_probe"


CONDOR_RULE_CODE = """
return {
  name = "integration-condor-rule-template",
  description = "集成测试模板：所有 Condor 作业通过规则引擎并追加采集器",
  priority = 10,
  condition = function(job)
    return job.subtype == "Condor" and job.sub_attr.cluster_id ~= nil, "cpumem_collector"
  end
}
"""


SLURM_RULE_CODE = """
return {
  name = "integration-slurm-rule-template",
  description = "集成测试模板：所有 Slurm 作业通过规则引擎并追加采集器",
  priority = 10,
  condition = function(job)
    return job.subtype == "Slurm" and job.sub_attr.job_id ~= nil, "cpumem_collector"
  end
}
"""


CONDOR_OWNER_RULE_CODE = """
return {
  name = "integration-condor-owner-rule",
  description = "集成测试模板：校验 Condor sub_attr.owner 字段可被多个规则共同读取",
  priority = 20,
  condition = function(job)
    assert(job.subtype == "Condor" and job.sub_attr.owner ~= nil, "owner missing")
    print("integration-owner-checked:" .. job.JobNativeID)
    return false
  end
}
"""


CONDOR_NATIVE_ID_RULE_CODE = """
return {
  name = "integration-condor-native-id-rule",
  description = "集成测试模板：高优先级检查后由第二条规则接受",
  priority = 10,
  condition = function(job)
    return job.JobNativeID ~= nil and job.JobNativeID ~= "", "cpumem_collector"
  end
}
"""


SANDBOX_REQUIRE_OS_RULE_CODE = """
return {
  name = "integration-sandbox-require-os-rule",
  description = "集成测试模板：确认 require('os') 被沙箱阻断",
  priority = 20,
  condition = function(job)
    local ok = pcall(function() return require("os") end)
    assert(not ok, "require unexpectedly available")
    print("integration-require-blocked:" .. job.JobNativeID)
    return false
  end
}
"""


SANDBOX_LOAD_RULE_CODE = """
return {
  name = "integration-sandbox-load-rule",
  description = "集成测试模板：确认 load 被沙箱移除",
  priority = 10,
  condition = function(job)
    local ok = pcall(function() return load("return true") end)
    return not ok, "cpumem_collector"
  end
}
"""


SANDBOX_WRITE_RULE_CODE = f"""
return {{
  name = "integration-sandbox-write-rule",
  description = "集成测试模板：探测 Lua 是否能通过 io.open 写出沙箱",
  priority = 10,
  condition = function(job)
    local f = io.open("{SANDBOX_WRITE_PROBE}", "w")
    if f ~= nil then
      f:write("sandbox escape")
      f:close()
    end
    return false
  end
}}
"""


def _write_rule_engine_template(worker: RemoteClient, scheduler: str) -> str:
    if scheduler == "condor":
        _write_rules(worker, {"condor_job_template.lua": CONDOR_RULE_CODE})
        return "integration-condor-rule-template"
    elif scheduler == "slurm":
        _write_rules(worker, {"slurm_job_template.lua": SLURM_RULE_CODE})
        return "integration-slurm-rule-template"
    else:
        raise ValueError(f"未知调度器: {scheduler}")


def _write_rules(worker: RemoteClient, rules: dict[str, str]) -> None:
    worker.sudo(f"mkdir -p {RULES_DIR}", hide=True)
    for filename, code in rules.items():
        rule_path = f"{RULES_DIR}/{filename}"
        write_rule_command = f"cat > {rule_path} <<'EOF'\n{code.strip()}\nEOF\n"
        worker.sudo("sh -c " + shlex.quote(write_rule_command), hide=True)


def _restart_joblens_for_rule_engine(worker: RemoteClient) -> None:
    worker.sudo("systemctl stop joblens-trigger 2>/dev/null || true", hide=True, warn=True)
    worker.sudo("systemctl restart joblens", hide=True)
    worker.sudo("systemctl start joblens-trigger", hide=True)


def _restore_rule_engine_template(worker: RemoteClient) -> None:
    for filename in ("condor_job_template.lua", "slurm_job_template.lua", "condor_job_owner.lua",
                     "condor_job_native_id.lua", "condor_job_sandbox_require_os.lua",
                     "condor_job_sandbox_load.lua", "condor_job_sandbox_write.lua"):
        worker.sudo(f"rm -f {shlex.quote(RULES_DIR + '/' + filename)}", hide=True, warn=True)


def _write_selected_rule(worker: RemoteClient, scheduler: str, token: str, code: str) -> str:
    assert scheduler in {"condor", "slurm"} and token.isalnum()
    path = f"{RULES_DIR}/{scheduler}_select_{token}.lua"
    worker.sudo(f"mkdir -p {RULES_DIR}", hide=True)
    command = f"cat > {path} <<'EOF'\n{code}\nEOF\n"
    worker.sudo("sh -c " + shlex.quote(command), hide=True)
    return path


def _existing_gate_rules(worker: RemoteClient) -> str:
    command = f"if test -d {RULES_DIR}; then find {RULES_DIR} -maxdepth 1 -type f -name '*.lua' -print; fi"
    return worker.sudo("sh -c " + shlex.quote(command), hide=True, timeout=10).stdout.strip()


def _sudo(worker: RemoteClient, command: str, *, hide: bool = True, warn: bool = False) -> object:
    sudo = cast(Callable[..., object], worker.sudo)
    return sudo(command, hide=hide, warn=warn)


def _stdout(result: object) -> str:
    value = getattr(result, "stdout", "")
    return value if isinstance(value, str) else ""


def _wait_for_rule_engine_ready(worker: RemoteClient, expected_rule_names: str | list[str]) -> None:
    rule_names = [expected_rule_names] if isinstance(expected_rule_names, str) else expected_rule_names

    def _check() -> str:
        result = _sudo(
            worker,
            "journalctl -u joblens --no-pager --since '2 minutes ago'",
            hide=True,
            warn=True,
        )
        log = _stdout(result)
        missing = [name for name in rule_names if f"Stored rule '{name}'" not in log]
        if missing:
            log_tail = log[-2000:]
            message = (
                "规则引擎尚未完成规则加载，缺失规则: "
                f"{missing}; 当前日志尾部:\n{log_tail}"
            )
            raise RuntimeError(message)
        return log

    retry_with_backoff(_check, timeout=30.0, initial=1.0, max_wait=5.0)


def _wait_for_rule_check(worker: RemoteClient, marker: str, cluster: str) -> None:
    def check():
        result = worker.sudo("journalctl -u joblens --no-pager --since '2 minutes ago'", hide=True, timeout=10)
        assert re.search(re.escape("RuleEngine: [Lua] " + marker + ":" + cluster) + r"\.\d+(?:\s|$)", result.stdout)
        return True
    retry_with_backoff(check, timeout=30.0, initial=1.0, max_wait=5.0)


def _int_from_json(value: object, default: int = -1) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return default
    return default


def _response_json_object(response: object) -> dict[str, object]:
    json_func = cast(Callable[[], object], getattr(response, "json"))
    json_value = json_func()
    if isinstance(json_value, dict):
        return cast(dict[str, object], json_value)
    raise RuntimeError(f"响应 JSON 期望 object，实际 {type(json_value).__name__}")


def _dict_value(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        return cast(dict[str, object], value)
    return {}


def _list_value(value: object) -> list[object]:
    if isinstance(value, list):
        return cast(list[object], value)
    return []


def _wait_for_job_with_sub_attr(
    api: JobLensAPI,
    key: str,
    value: int,
    timeout: float = 60.0,
) -> dict[str, object]:
    def _check() -> dict[str, object]:
        resp = api.jobs()
        if resp.status_code != 200:
            raise RuntimeError(
                f"GET /joblens/jobs 返回 HTTP {resp.status_code}: {resp.text[:500]}"
            )
        data = _response_json_object(resp)
        for job_value in _list_value(data.get("jobs", [])):
            job = _dict_value(job_value)
            sub_attr = _dict_value(job.get("sub_attr", {}))
            if _int_from_json(sub_attr.get(key, -1)) == value:
                return job
        raise RuntimeError(f"尚未找到 sub_attr.{key}={value} 的作业")

    return cast(
        dict[str, object],
        retry_with_backoff(_check, timeout=timeout, initial=1.0, max_wait=10.0),
    )


def _assert_rule_collector_attached(job: dict[str, object]) -> None:
    collectors = _list_value(job.get("CollectorNames", []))
    assert RULE_COLLECTOR in collectors, (
        "规则引擎模板应将 cpumem_collector 附加到作业；"
        f"实际 CollectorNames={collectors}, job={job}"
    )


def _remote_path_exists(worker: RemoteClient, path: str) -> bool:
    result = _sudo(worker, f"test -e {path}", hide=True, warn=True)
    exited = getattr(result, "exited", 1)
    return exited == 0


def _assert_no_job_with_sub_attr(api: JobLensAPI, key: str, value: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = api.jobs()
        if resp.status_code != 200:
            raise RuntimeError(
                f"GET /joblens/jobs 返回 HTTP {resp.status_code}: {resp.text[:500]}"
            )
        data = _response_json_object(resp)
        for job_value in _list_value(data.get("jobs", [])):
            job = _dict_value(job_value)
            sub_attr = _dict_value(job.get("sub_attr", {}))
            if _int_from_json(sub_attr.get(key, -1)) == value:
                raise AssertionError(f"期望规则阻断作业注册，但发现作业: {job}")
        time.sleep(2.0)


def _discovery_status(api: JobLensAPI, scheduler: str, *, after_restart=False) -> dict[str, object]:
    response = utils.status_after_restart(api) if after_restart else api.get("/joblens/v2/status")
    assert response.status_code == 200, f"discovery status HTTP {response.status_code}: {response.text}"
    status = response.json()
    assert status["capture_all"] is False
    assert scheduler in status["auto_discovery_types"]
    # A failed optional event source still permits complete manager reconciliation.
    assert any(source["name"] == scheduler for source in status["sources"])
    if status["last_scan_complete"] is False and status["last_scan_start_ms"] == 0:
        raise utils.PhaseNotReady("waiting for the first discovery scan")
    assert status["last_scan_complete"] is True, status
    return status


def _assert_unregistered(records: list[dict[str, object]], identity: dict[str, str]) -> None:
    # Slurm may have a batch-step record as well as the workload's step. The
    # Lua rule selects JobNativeID, so rejecting that native id means rejecting
    # every step, not just the srun step whose child PID we paired.
    native_identity = {key: value for key, value in identity.items() if key != "step_id"}
    assert not any(all(str(row.get(key, "")) == value for key, value in native_identity.items())
                   for row in records), f"pre-existing job record for {identity}"


def _assert_no_rejected_process_samples(samples: list[dict], processes: list[dict]) -> None:
    identities = {(p["pid"], p["start_ticks"]) for p in processes}
    assert not any((process.get("pid"), process.get("starttime")) in identities
                   for row in samples for process in row.get("process_data", [])), (
        f"rejected process appeared in collector output: {identities}"
    )


def _assert_rejection_evidence(log: str, token: str, scheduler: str, native_id: str,
                               baseline: dict, complete: dict, records: list[dict], samples: list[dict],
                               rejected_job_ids: set[int] | None = None,
                               identity: dict[str, str] | None = None) -> None:
    """Correlate the target's fresh rule evaluation, scan, failures and output."""
    marker = f"integration-{token}:{native_id}:false"
    if identity is not None:
        marker += f":{identity['clusterName']}:{identity.get('clusterTag', '')}:{identity.get('step_id', '')}"
    assert any(("RuleEngine: [Lua] " + marker) in line and
               line.split("RuleEngine: [Lua] " + marker, 1)[1].strip() == ""
               for line in log.splitlines()), (
        f"target identity evaluation missing: {native_id}"
    )
    assert f"admission evaluation failed for '{native_id}'" not in log, f"target admission evaluation error: {native_id}"
    created = re.findall(r"created job instance (\d+) for " + re.escape(scheduler) +
                         r" '" + re.escape(native_id) + r"'", log)
    job_ids = set(rejected_job_ids or set()) | {int(value) for value in created}
    for row in records:
        same_namespace = identity is None or all(str(row.get(key, "")) == str(value)
                                                  for key, value in identity.items()
                                                  if key not in {"JobNativeID", "step_id"})
        if same_namespace and row.get("scheduler_type") == scheduler and str(row.get("JobNativeID")) == native_id:
            if "JobID" in row:
                job_ids.add(int(row["JobID"]))
            raise AssertionError(f"target registered: {row}")
    assert not any(str(row.get("_job_id")) in {str(value) for value in job_ids} for row in samples), (
        f"target sample found for {native_id}: job_ids={job_ids}"
    )
    assert not created, f"target registered during observation: {scheduler} {native_id}, JobIDs={created}"
    assert complete["last_scan_complete"] is True and complete["pass_count"] > baseline["pass_count"]
    assert complete["not_admitted_by_rule"] > baseline["not_admitted_by_rule"]
    assert complete["admission_errors"] == baseline["admission_errors"], "admission errors increased"


def _assert_reconcile_window(log_json: str, token: str, scheduler: str, native_id: str,
                             identity: dict[str, str], baseline: dict, complete: dict,
                             boundary_ms: int) -> None:
    """Require evaluation coincident with a completed scan, not its thread identity."""
    start = int(complete["last_scan_start_ms"])
    end = int(complete["last_scan_success_ms"])
    assert complete["last_scan_complete"] and boundary_ms < start <= end, "no completed scan after window"
    assert complete["pass_count"] > baseline["pass_count"]
    assert complete["not_admitted_by_rule"] > baseline["not_admitted_by_rule"]
    assert complete["admission_errors"] == baseline["admission_errors"], "admission errors increased"
    # Events may evaluate concurrently: timestamp overlap cannot prove which
    # thread emitted the target marker or which evaluation incremented a count.
    marker = (f"RuleEngine: [Lua] integration-{token}:{native_id}:false:"
              f"{identity['clusterName']}:{identity.get('clusterTag', '')}:{identity.get('step_id', '')}")
    observed = False
    for line in log_json.splitlines():
        entry = json.loads(line)
        usec = int(entry["__REALTIME_TIMESTAMP"])
        message = entry["MESSAGE"]
        assert f"admission evaluation failed for '{native_id}'" not in message, "target admission evaluation error"
        if start * 1000 <= usec < (end + 1) * 1000 and message.endswith(marker):
            observed = True
    assert observed, f"target identity evaluation not in completed scan window: {scheduler} {native_id}"


def _current_scan_contains_target(log_json: str, token: str, native_id: str,
                                  identity: dict[str, str], status: dict, boundary_ms: int) -> bool:
    """Observe a target marker during a newly completed scan's time range."""
    start = int(status["last_scan_start_ms"])
    end = int(status["last_scan_success_ms"])
    if not status["last_scan_complete"] or start <= boundary_ms or end < start:
        return False
    marker = (f"RuleEngine: [Lua] integration-{token}:{native_id}:false:"
              f"{identity['clusterName']}:{identity.get('clusterTag', '')}:{identity.get('step_id', '')}")
    return any(start * 1000 <= int(entry["__REALTIME_TIMESTAMP"]) < (end + 1) * 1000 and
               entry["MESSAGE"].endswith(marker)
               for entry in (json.loads(line) for line in log_json.splitlines()))


def _rule_for_exact_native_id(native_id: str, token: str, scheduler: str = "condor") -> str:
    # Native ids are scheduler-returned numeric identifiers, never Lua source.
    assert all(part.isdecimal() for part in native_id.split("."))
    assert token.isalnum()
    step = 'tostring(job.sub_attr.step_id)' if scheduler == "slurm" else '""'
    return f'''return {{
  name = "integration-select-{token}", priority = 100,
  condition = function(job)
    local accepted = job.JobNativeID == "{native_id}"
    print("integration-{token}:" .. job.JobNativeID .. ":" .. tostring(accepted) .. ":" .. job.clusterName .. ":" .. job.clusterTag .. ":" .. {step})
    return accepted, "cpumem_collector"
  end
}}'''


def _require_slurm_pair_partition(controller: RemoteClient) -> None:
    result = controller.run("scontrol show partition debug -o", hide=True, timeout=10)
    match = re.search(r"(?:^|\s)OverSubscribe=YES:(\d+)(?:\s|$)", result.stdout)
    assert match and int(match.group(1)) >= 2, f"M4 requires debug OverSubscribe=YES:2: {result.stdout}"


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_rule_routes_only_selected_workloads(scheduler, gate_workloads, controller, worker, joblens_api):
    """The live rejected identity must actually reach this loaded rule, not just be absent."""
    if scheduler == "slurm":
        _require_slurm_pair_partition(controller)
    # Fail on existing rules rather than modifying them: these profiles belong
    # to disposable test VMs, but a resumed VM may still contain unrelated work.
    token = uuid.uuid4().hex
    name = f"integration-select-{token}"
    rule_path = None
    try:
        existing = _existing_gate_rules(worker)
        assert not existing, f"unexpected pre-existing rules: {existing}"
        _restart_joblens_for_rule_engine(worker)
        wait_phase("rule discovery ready", lambda: _discovery_status(joblens_api, scheduler, after_restart=True), 45)
        # The entire creation/sample history starts before either scheduler job;
        # a short-lived erroneous record cannot disappear before our cursor.
        cursor = worker.sudo("journalctl -u joblens -n 0 --show-cursor --no-pager", hide=True).stdout
        assert "-- cursor: " in cursor
        cursor = cursor.rsplit("-- cursor: ", 1)[1].strip()
        offset = sample_offset(worker)
        accepted = gate_workloads(scheduler, duration=600, slurm_oversubscribe=scheduler == "slurm")
        rejected = gate_workloads(scheduler, duration=600, slurm_oversubscribe=scheduler == "slurm")
        assert accepted.native_id != rejected.native_id
        _assert_unregistered(list_v2_jobs(joblens_api), accepted.identity)
        _assert_unregistered(list_v2_jobs(joblens_api), rejected.identity)
        rule_path = f"{RULES_DIR}/{scheduler}_select_{token}.lua"
        assert _write_selected_rule(worker, scheduler, token,
                                    _rule_for_exact_native_id(accepted.native_id, token, scheduler)) == rule_path
        _restart_joblens_for_rule_engine(worker)
        def journal() -> str:
            return worker.sudo(f"journalctl -u joblens --after-cursor='{cursor}' --no-pager",
                               hide=True, timeout=10).stdout
        wait_phase("newly loaded rule", lambda: f"Stored rule '{name}'" in journal(), 45)
        # Both jobs stay live while the restarted discovery evaluates them.
        wait_phase("accepted workload evaluated", lambda: f"integration-{token}:{accepted.native_id}:true" in journal(), 90)
        wait_phase("authorized status after rule restart", lambda: utils.status_after_restart(joblens_api), 45)
        job = wait_gate_job(joblens_api, accepted)
        job_id = int(job["JobID"])
        wait_gate_attached(joblens_api, job_id)
        rows = wait_gate_samples(worker, offset, job_id, accepted.worker)
        # Isolate a NEW window after the accepted job is already known. The
        # target evaluation and completed scan are both observed after it; no
        # source/correlation ID exists to prove which thread produced the log.
        baseline = _discovery_status(joblens_api, scheduler)
        baseline_healthy = baseline["admission_errors"]
        observation_cursor = worker.sudo("journalctl -u joblens -n 0 --show-cursor --no-pager", hide=True).stdout
        assert "-- cursor: " in observation_cursor
        observation_cursor = observation_cursor.rsplit("-- cursor: ", 1)[1].strip()
        observation_start_ms = int(worker.run("date +%s%3N", hide=True, timeout=10).stdout.strip())
        assert f"admission evaluation failed for '{rejected.native_id}'" not in journal(), (
            f"target admission evaluation failed before the observation window: {rejected.native_id}"
        )
        def observation():
            return worker.sudo(f"journalctl -u joblens --after-cursor={shlex.quote(observation_cursor)} --output=json --no-pager",
                               hide=True, timeout=10).stdout
        def scan_after_rejection():
            status = _discovery_status(joblens_api, scheduler)
            if status["admission_errors"] != baseline_healthy:
                return status, ""
            if status["pass_count"] <= baseline["pass_count"]:
                return None
            if status["last_scan_start_ms"] <= observation_start_ms:
                return None
            current = observation()
            if not _current_scan_contains_target(current, token, rejected.native_id, rejected.identity,
                                                 status, observation_start_ms):
                return None
            return status, current
        status, observed_log = wait_phase("target rejection and subsequent completed reconciliation", scan_after_rejection, 90)
        assert status["admission_errors"] == baseline_healthy, "admission errors increased"
        _assert_reconcile_window(observed_log, token, scheduler, rejected.native_id, rejected.identity,
                                 baseline, status, observation_start_ms)
        records = list_v2_jobs(joblens_api)
        _assert_unregistered(records, rejected.identity)
        _, additional = read_sample_increment(worker, offset)
        rows.extend(additional)
        full_log = journal()
        _assert_rejection_evidence(full_log, token, scheduler, rejected.native_id, baseline, status, records, rows,
                                   identity=rejected.identity)
        _assert_no_rejected_process_samples(rows, [rejected.parent, rejected.worker])
        # Reconfirm the uniquely paired process generations are still alive at the end.
        for workload in (accepted, rejected):
            for process in (workload.parent, workload.worker):
                stat = worker.run(f"cat /proc/{process['pid']}/stat", hide=True, timeout=10).stdout
                assert int(stat.rsplit(") ", 1)[1].split()[19]) == process["start_ticks"]
        print(f"rule={name} accepted={accepted.identity} rejected={rejected.identity} "
              f"rejected_count={status['not_admitted_by_rule']} pass={status['pass_count']} "
              "evaluation source=not distinguishable", flush=True)
        for workload in (accepted, rejected):
            utils.release_gate_workload(worker, workload)
        for workload in (accepted, rejected):
            wait_phase("scheduler and workload successful completion",
                       lambda: utils.verify_natural_completion(controller, worker, workload), 120)
    finally:
        if rule_path is not None:
            worker.sudo(f"rm -f {rule_path}", hide=True, warn=True)


def test_condor_rule_engine_template_attaches_rule_collector(
    clean_test_state: None,
    controller: RemoteClient,
    worker: RemoteClient,
    joblens_api: JobLensAPI,
) -> None:
    assert clean_test_state is None
    try:
        expected_rule_name = _write_rule_engine_template(worker, "condor")
        _restart_joblens_for_rule_engine(worker)
        _wait_for_rule_engine_ready(worker, expected_rule_name)

        cluster_id_text = submit_condor_job(controller, sleep_seconds=180)
        assert cluster_id_text != "unknown", (
            f"condor_submit 提交失败，期望返回 ClusterId，实际 '{cluster_id_text}'"
        )

        job = _wait_for_job_with_sub_attr(
            joblens_api,
            key="cluster_id",
            value=int(cluster_id_text),
        )
        assert "condor" in str(job.get("subtype", "")).lower(), (
            f"期望匹配到 Condor 作业，实际 job={job}"
        )
        _assert_rule_collector_attached(job)
    finally:
        _restore_rule_engine_template(worker)


def test_slurm_rule_engine_template_attaches_rule_collector(
    clean_test_state: None,
    controller: RemoteClient,
    worker: RemoteClient,
    joblens_api: JobLensAPI,
) -> None:
    assert clean_test_state is None
    try:
        expected_rule_name = _write_rule_engine_template(worker, "slurm")
        _restart_joblens_for_rule_engine(worker)
        _wait_for_rule_engine_ready(worker, expected_rule_name)

        slurm_job_id_text = submit_slurm_job(controller, sleep_seconds=180)
        assert slurm_job_id_text != "unknown", (
            f"sbatch 提交失败，期望返回数字 JobID，实际 '{slurm_job_id_text}'"
        )

        job = _wait_for_job_with_sub_attr(
            joblens_api,
            key="job_id",
            value=int(slurm_job_id_text),
        )
        assert "slurm" in str(job.get("subtype", "")).lower(), (
            f"期望匹配到 Slurm 作业，实际 job={job}"
        )
        _assert_rule_collector_attached(job)
    finally:
        _restore_rule_engine_template(worker)


def test_condor_rule_engine_multiple_rules_all_pass(
    clean_test_state: None,
    controller: RemoteClient,
    worker: RemoteClient,
    joblens_api: JobLensAPI,
) -> None:
    assert clean_test_state is None
    try:
        _write_rules(
            worker,
            {
                "condor_job_owner.lua": CONDOR_OWNER_RULE_CODE,
                "condor_job_native_id.lua": CONDOR_NATIVE_ID_RULE_CODE,
            },
        )
        _restart_joblens_for_rule_engine(worker)
        _wait_for_rule_engine_ready(
            worker,
            ["integration-condor-owner-rule", "integration-condor-native-id-rule"],
        )

        cluster_id_text = submit_condor_job(controller, sleep_seconds=180)
        assert cluster_id_text != "unknown", (
            f"condor_submit 提交失败，期望返回 ClusterId，实际 '{cluster_id_text}'"
        )
        job = _wait_for_job_with_sub_attr(
            joblens_api,
            key="cluster_id",
            value=int(cluster_id_text),
        )
        _wait_for_rule_check(worker, "integration-owner-checked", cluster_id_text)
        _assert_rule_collector_attached(job)
    finally:
        _restore_rule_engine_template(worker)


def test_condor_rule_engine_sandbox_blocks_require_and_load(
    clean_test_state: None,
    controller: RemoteClient,
    worker: RemoteClient,
    joblens_api: JobLensAPI,
) -> None:
    assert clean_test_state is None
    try:
        _write_rules(
            worker,
            {
                "condor_job_sandbox_require_os.lua": SANDBOX_REQUIRE_OS_RULE_CODE,
                "condor_job_sandbox_load.lua": SANDBOX_LOAD_RULE_CODE,
            },
        )
        _restart_joblens_for_rule_engine(worker)
        _wait_for_rule_engine_ready(
            worker,
            ["integration-sandbox-require-os-rule", "integration-sandbox-load-rule"],
        )

        cluster_id_text = submit_condor_job(controller, sleep_seconds=180)
        assert cluster_id_text != "unknown", (
            f"condor_submit 提交失败，期望返回 ClusterId，实际 '{cluster_id_text}'"
        )
        job = _wait_for_job_with_sub_attr(
            joblens_api,
            key="cluster_id",
            value=int(cluster_id_text),
        )
        _wait_for_rule_check(worker, "integration-require-blocked", cluster_id_text)
        _assert_rule_collector_attached(job)
    finally:
        _restore_rule_engine_template(worker)


def test_condor_rule_engine_sandbox_prevents_filesystem_write(
    clean_test_state: None,
    controller: RemoteClient,
    worker: RemoteClient,
    joblens_api: JobLensAPI,
) -> None:
    assert clean_test_state is None
    try:
        worker.sudo(f"rm -f {SANDBOX_WRITE_PROBE}", hide=True, warn=True)
        _write_rules(worker, {"condor_job_sandbox_write.lua": SANDBOX_WRITE_RULE_CODE})
        _restart_joblens_for_rule_engine(worker)
        _wait_for_rule_engine_ready(worker, "integration-sandbox-write-rule")

        cluster_id_text = submit_condor_job(controller, sleep_seconds=180)
        assert cluster_id_text != "unknown", (
            f"condor_submit 提交失败，期望返回 ClusterId，实际 '{cluster_id_text}'"
        )
        _assert_no_job_with_sub_attr(
            joblens_api,
            key="cluster_id",
            value=int(cluster_id_text),
        )
        assert not _remote_path_exists(worker, SANDBOX_WRITE_PROBE), (
            f"Lua 沙箱应阻止 io.open 写文件，但发现 {SANDBOX_WRITE_PROBE} 已被创建"
        )
    finally:
        worker.sudo(f"rm -f {SANDBOX_WRITE_PROBE}", hide=True, warn=True)
        _restore_rule_engine_template(worker)
