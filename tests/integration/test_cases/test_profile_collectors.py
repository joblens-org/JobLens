"""Truth-based acceptance of the candidate's built-in profile collectors."""

import io
import json
import os
import re
import shlex
import subprocess
import uuid
from collections import Counter
from contextlib import ExitStack

import pytest
import utils


POINT = "profile_syscalls"
FUNCTION = "profile_function"
SPAN = "profile_span"
FILE_IO = "profile_io"
COLLECTORS = (POINT, FUNCTION, SPAN, FILE_IO)
SCHEMAS = {POINT: "point_count/v1", FUNCTION: "point_count/v1", SPAN: "span_wall/v1",
           FILE_IO: "file_io_sample/v1"}
NEW_IO = "new_io_usage"
WORKLOAD = "profile_observation_workload"
IO_SUMMARY_MS = 5000


def _remote(client, command, **kwargs):
    return client.run(command, hide=True, timeout=10, **kwargs)


def _root(worker, script, **kwargs):
    return utils.sudo_shell(worker, script, hide=True, timeout=10, **kwargs)


def _json_file(worker, path):
    result = _root(worker, f"cat {shlex.quote(path)}", warn=True)
    return json.loads(result.stdout) if result.ok else None


def _identity(ready):
    return {"pid": int(ready["pid"]), "start_ticks": int(ready["start_ticks"])}


def _alive(worker, process):
    result = _root(worker, f"cat /proc/{process['pid']}/stat", warn=True)
    return result.ok and int(result.stdout.rsplit(") ", 1)[1].split()[19]) == process["start_ticks"]


class Workload:
    def __init__(self, worker, directory, role):
        self.worker = worker
        self.directory = directory
        self.role = role
        self.seq = 0
        self.ready = None

    def read_ready(self):
        data = _json_file(self.worker, self.directory + "/ready.json")
        assert data and data["role"] == self.role
        assert _alive(self.worker, _identity(data)), f"fixture not alive: {data}"
        self.ready = data
        return data

    def command(self, name):
        self.seq += 1
        path = self.directory + "/command"
        _root(self.worker, f"printf '%s\\n' '{self.seq} {name}' > {path}.next && mv -f {path}.next {path}")
        return self.seq

    def ack(self, name):
        return utils.wait_phase(f"{self.role} {name} ack {self.seq}", lambda: self._ack(name), 20)

    def _ack(self, name):
        data = _json_file(self.worker, f"{self.directory}/ack.{self.seq}.json")
        assert data and data["seq"] == self.seq and data["operation"] == name
        assert data["role"] == self.role and _identity(data) == _identity(self.ready)
        assert int(data["end_ns"]) >= int(data["begin_ns"]) > int(self.ready["ready_ns"])
        return data

    def run(self, name):
        self.command(name)
        return self.ack(name)

    def release_span(self):
        _root(self.worker, f"touch {self.directory}/release.{self.seq}")


def _submit(controller, base, binary, workload, scheduler, cleanup):
    # The common gate helper only accepts its two Python workloads. Reuse its
    # scheduler ownership/deadline conventions rather than swapping those files.
    if scheduler == "condor":
        path = base + ".sub"
        description = (f"executable = {binary}\narguments = {workload.directory} target 600\n"
                       f"output = {base}.out\nerror = {base}.err\nlog = {base}.log\n"
                       "should_transfer_files = YES\ntransfer_executable = False\nrequest_cpus = 1\n")
        requirements = os.environ.get("JOBLENS_TEST_CONDOR_REQUIREMENTS", "").strip()
        if requirements:
            description += f"requirements = {requirements}\n"
        description += "queue 1\n"
        submit = utils._scheduler_user(f"condor_submit -terse {path}")
        suffixes = (".sub", ".out", ".err", ".log")
        owned = utils.OWNED_CONDOR_JOBS
    else:
        path = base + ".sbatch"
        description = ("#!/bin/bash\nset -e\nsrun --ntasks=1 /bin/true\n"
                       f"exec srun --ntasks=1 {binary} {workload.directory} target 600\n")
        submit = f"sbatch --parsable --output={base}.out {path}"
        suffixes = (".sbatch", ".out")
        owned = utils.OWNED_SLURM_JOBS

    paths = " ".join(base + suffix for suffix in suffixes)
    cleanup.callback(controller.sudo, "rm -f -- " + paths, hide=True, timeout=10)
    _remote(controller, f"cat > {path}", in_stream=io.StringIO(description))
    pending = utils._pending_submission(scheduler)
    result = controller.run(submit, hide=True, timeout=20)
    if scheduler == "condor":
        match = re.fullmatch(r"([1-9]\d*\.0)(?:\s+-\s+\1)?", result.stdout.strip())
    else:
        match = re.fullmatch(r"([1-9]\d*)(?:;[^\s;]+)?", result.stdout.strip())
    assert match, f"{scheduler} submit outcome unconfirmed: {result.stdout!r}"
    native = match[1]
    owned.add(native)
    utils.PENDING_SUBMISSIONS.remove(pending)

    def remove_owned_job():
        if scheduler == "condor":
            _remote(controller, utils._scheduler_user(f"condor_rm {native}"), warn=True)
            query = f"condor_q {native} -autoformat ClusterId"
        else:
            _remote(controller, f"scancel {native}", warn=True)
            query = f"squeue -h -j {native}"
        utils.wait_phase(f"cleanup {scheduler} {native}",
                         lambda: not _remote(controller, query).stdout.strip(), 30)
        owned.discard(native)

    cleanup.callback(remove_owned_job)
    return native


def _pair(controller, worker, scheduler, native, workload):
    ready = workload.read_ready()
    process = _identity(ready)
    assert _remote(worker, "hostname -s").stdout.strip() == utils.WORKER_HOST
    if scheduler == "condor":
        rows = json.loads(_remote(controller, f"condor_q {native} -json").stdout)
        assert len(rows) == 1 and rows[0]["JobStatus"] == 2, f"Condor {native} not running"
        ad = rows[0]
        assert f"{ad['ClusterId']}.{ad['ProcId']}" == native
        assert ad["GlobalJobId"].split("#")[1] == native
        slot, host = ad["RemoteHost"].split("@", 1)
        assert host.split(".", 1)[0] == utils.WORKER_HOST
        starter = utils.condor_starter_for_slot(_remote(worker, "ps -eo pid=,ppid=,comm=,args=").stdout, slot)
        tree = dict(tuple(map(int, line.split())) for line in _remote(worker, "ps -eo pid=,ppid=").stdout.splitlines())
        ancestor = process["pid"]
        seen = set()
        while ancestor not in seen and ancestor > 1 and ancestor != starter:
            seen.add(ancestor)
            ancestor = tree.get(ancestor, 0)
        assert ancestor == starter, f"payload PID {process['pid']} is not under Condor starter {starter}"
        pool = _remote(worker, "condor_config_val COLLECTOR_HOST").stdout.strip()
        identity = {"scheduler_type": "condor", "clusterName": re.sub(r":\d+$", "", pool),
                    "clusterTag": ad["GlobalJobId"].split("#", 1)[0], "JobNativeID": native}
    else:
        step = str(ready["slurm_step"])
        assert str(ready["slurm_job"]) == native and step.isdecimal() and int(step) > 0
        assert _remote(controller, f"squeue -h -j {native} -o '%T'").stdout.strip() == "RUNNING"
        assert utils.WORKER_HOST in _remote(controller, f"squeue -h -j {native} -o '%N'").stdout.split()
        assert f"{native}.{step}" in _remote(controller, f"squeue --steps -h -j {native} -o '%i'").stdout.split()
        rows = _remote(worker, f"scontrol listpids {native}").stdout.splitlines()
        assert any(row.split()[:3] == [str(process["pid"]), native, step] for row in rows)
        assert ready["slurm_cluster"]
        identity = {"scheduler_type": "slurm", "clusterName": ready["slurm_cluster"],
                    "JobNativeID": native, "step_id": step}
        slot = ""
    return utils.GateWorkload(scheduler, native, workload.directory + "/ready.json",
                              identity, process, process, slot)


def _start_neighbour(worker, binary, workload, target, cleanup):
    # Launch the very same executable with the job's uid but outside its
    # scheduler tree. Own/reap this one process even on a failed assertion.
    uid, gid = int(target["uid"]), int(target["gid"])
    path = workload.directory + "/launcher.pid"

    def stop():
        if workload.ready is None:
            data = _json_file(worker, workload.directory + "/ready.json")
        else:
            data = workload.ready
        # If launch failed before ready, the PID file identifies the intended
        # run by exact argv, not by a process name or UID alone.
        if data is None:
            result = _root(worker, f"cat {path}", warn=True)
            if not result.ok:
                return
            pid = int(result.stdout)
            argv = _root(worker, f"tr '\\000' '\\n' </proc/{pid}/cmdline", warn=True)
            if not argv.ok or workload.directory not in argv.stdout.splitlines():
                return
            stat = _root(worker, f"cat /proc/{pid}/stat", warn=True)
            if not stat.ok:
                return
            data = {"pid": pid, "start_ticks": int(stat.stdout.rsplit(") ", 1)[1].split()[19])}
        process = _identity(data)
        # Open the process handle before verifying start ticks. Even if the
        # neighbour exits between verification and signal, its PID is not reused
        # by the signal target.
        program = """import os, signal, sys
pid, ticks = map(int, sys.argv[1:])
try:
    fd = os.pidfd_open(pid)
except ProcessLookupError:
    sys.exit(0)
try:
    stat = open(f'/proc/{pid}/stat').read().rsplit(') ', 1)[1].split()
    if int(stat[19]) == ticks:
        signal.pidfd_send_signal(fd, signal.SIGTERM)
except (FileNotFoundError, ProcessLookupError):
    pass
finally:
    os.close(fd)
"""
        _root(worker, f"python3 -c {shlex.quote(program)} {process['pid']} {process['start_ticks']}")
        utils.wait_phase("neighbour exited", lambda: not _alive(worker, process), 15)

    cleanup.callback(stop)
    _root(worker, f"nohup setpriv --reuid {uid} --regid {gid} --clear-groups -- "
          f"{binary} {workload.directory} neighbour 600 >{workload.directory}/stderr 2>&1 </dev/null & "
          f"echo $! > {path}")
    ready = utils.wait_phase("same-UID neighbour ready", workload.read_ready, 20)
    assert ready["uid"] == target["uid"] and ready["pid"] != target["pid"]
    assert (ready["exe_dev"], ready["exe_ino"]) == (target["exe_dev"], target["exe_ino"])
    return ready


class ProfileLog:
    """Consume complete lines after a byte cursor; NewIO shares the text file."""

    def __init__(self, worker):
        self.worker = worker
        self.offset = utils.sample_offset(worker)
        self.records = []

    def read(self):
        program = ("import json,sys; f=open(sys.argv[1],'rb'); size=f.seek(0,2); "
                   "offset=int(sys.argv[2]); f.seek(offset); "
                   "print(json.dumps([size, f.read(size-offset).decode()]))")
        path = shlex.quote(utils.JOBLENS_OUTPUT_LOG)
        result = _root(self.worker, f"python3 -c {shlex.quote(program)} {path} {self.offset}")
        size, data = json.loads(result.stdout)
        assert size >= self.offset and len(data.encode()) == size - self.offset, "incomplete profile output read"
        complete = data[:data.rfind("\n") + 1]
        self.offset += len(complete.encode())
        for line in complete.splitlines():
            if line.lstrip().startswith("{"):
                row = json.loads(line)
                if row.get("collector") in COLLECTORS or row.get("schema") in SCHEMAS.values():
                    self.records.append(row)
        return self.records


def _member(member):
    return int(member["tgid"]), int(member["start_ticks"])


def _summary(rows, collector):
    return [row for row in rows if row["collector"] == collector and row["kind"] == "summary"]


def _window_ends(rows, *collectors):
    return {collector: max(int(row["observed_end_ns"]) for row in _summary(rows, collector))
            for collector in collectors}


def _point_hits(rows, collector, target):
    total = 0
    for row in _summary(rows, collector):
        assert row["group_by"] == "member" and row["delivery"] == "unsampled"
        assert row["target"]["name"] == ("getrusage" if collector == POINT else "profile_count_point")
        assert any(_member(group["member"]) == target for group in row["groups"]), (
            f"no verified target member in point report: {row}"
        )
        for group in row["groups"]:
            hits = int(group["hits"])
            assert hits >= 0
            if hits:
                assert _member(group["member"]) == target, f"foreign positive point count: {row}"
                total += hits
    return total


def _check_io(rows, truth):
    samples = [row for row in rows if row["collector"] == FILE_IO and row["kind"] == "sample"]
    calls = truth["calls"]
    assert len(samples) == len(calls), f"expected {len(calls)} exact samples, got {len(samples)}"
    assert len({row["call_id"] for row in samples}) == len(calls)
    accounted = set()
    for call in calls:
        matches = [row for row in samples if int(call["begin_ns"]) <= int(row["begin_ns"])
                   <= int(row["end_ns"]) <= int(call["end_ns"])]
        assert len(matches) == 1, f"sample not uniquely timed inside fixture call: {call}, {matches}"
        row = matches[0]
        accounted.add(row["call_id"])
        assert row["op"] == call["op"] and row["fd"] == call["fd"]
        assert int(row["requested_bytes"]) == call["requested_bytes"]
        assert int(row["requested_offset"]) == call["requested_offset"]
        assert int(row["ret"]) == call["ret"]
        assert row["errno"] == call["errno"]
        assert _member(row["member"]) == (truth["pid"], int(truth["start_ticks"]))
        assert "random" in row["reasons"]
        assert row["file_ref"] is None and row["identity_quality"] == "fd_only", row
        assert row["append_flag_observed"] is None and int(row["transferred_bytes"]) == max(0, call["ret"]), row
    assert len(accounted) == len(samples)
    summaries = _summary(rows, FILE_IO)
    assert sum(int(row["sampling"]["unique_enqueued"]) for row in summaries) == len(calls)
    assert all(row["sampling"]["sample_every"] == 1 and int(row["sampling"]["unique_ring_dropped"]) == 0
               and row["quality"]["counter_conservation"] for row in summaries)
    for op in ("pread64", "pwrite64"):
        expected = [call for call in calls if call["op"] == op]
        operations = [entry for row in summaries for entry in row["ops"] if entry["op"] == op]
        assert sum(int(entry["matched"]) for entry in operations) == len(expected)
        expected_results = Counter("errno" if call["errno"] is not None else
                                   "zero" if call["ret"] == 0 else
                                   "short_positive" if call["ret"] < call["requested_bytes"] else "full_positive"
                                   for call in expected)
        results, sizes = Counter(), Counter()
        for operation in operations:
            results.update({name: int(count) for name, count in operation["results"].items()})
            assert operation["request_hist"]["unit"] == "byte"
            sizes.update({bucket: int(count) for bucket, count in operation["request_hist"]["bins"]})
        assert +results == expected_results
        assert sizes == Counter(call["requested_bytes"].bit_length() for call in expected)
    # A sample preceding the seal of its own window is evidence of ring-ready
    # delivery, not a case that only ever delivers on the summary timer.
    published = set()
    before_seal = False
    for row in rows:
        key = row["capture_id"], row["window_seq"]
        if row["kind"] == "summary":
            published.add(key)
        elif key not in published:
            before_seal = True
    assert before_seal, "all I/O samples arrived after their summary; ring-only delivery unproven"


def _observed(log, job_id, neighbour):
    observed = []
    windows = set()
    for row in log.read():
        assert int(row["job_id"]) == job_id, f"profile record for unselected/foreign job: {row}"
        collector = row["collector"]
        assert row["schema"] == SCHEMAS[collector]
        assert row["kind"] in {"summary", "sample", "status"}, row
        if row["kind"] == "status":
            assert row["coverage_state"] != "observed", row
            assert not row.get("groups"), f"not-observed diagnostic reported hits: {row}"
            continue
        members = [group["member"] for group in row.get("groups", []) if "member" in group]
        members.extend(row.get("members", []))
        if row.get("member"):
            members.append(row["member"])
        assert neighbour not in {_member(member) for member in members}, f"same-UID neighbour attributed: {row}"
        if row["coverage_state"] == "observed":
            assert row["capture_id"]
            assert row["backend"] == {POINT: "syscall_tracepoint", FUNCTION: "uprobe",
                                      SPAN: "uprobe_uretprobe", FILE_IO: "syscall_fd_only"}[collector], row
            assert int(row["observed_begin_ns"]) < int(row["observed_end_ns"]), row
            assert not row.get("quality", {}).get("partial", False), row
            if row["kind"] == "summary":
                key = (collector, row["capture_id"], int(row["window_seq"]))
                assert key not in windows, f"duplicate observation window: {key}"
                windows.add(key)
            observed.append(row)
    return observed


def _phase_rows(log, job_id, neighbour, starts, boundary, capture_ids):
    rows = _observed(log, job_id, neighbour)
    selected = [row for row in rows if row["collector"] in starts and
                int(row["observed_end_ns"]) > starts[row["collector"]]]
    for name, start in starts.items():
        windows = sorted(_summary(selected, name), key=lambda row: int(row["observed_begin_ns"]))
        edge = start
        for row in windows:
            assert row["capture_id"] == capture_ids[name], f"{name} rebound during a controlled phase"
            begin = int(row["observed_begin_ns"])
            assert begin == edge, f"{name} observation gap/overlap: {edge} -> {begin}"
            edge = int(row["observed_end_ns"])
        assert edge >= boundary, f"{name} has no complete window through truth end {boundary}; frontier={edge}"
    return selected


def _core_resources(worker, *, verify_candidate=False):
    # Gate already checks candidate package identity. Verify that the actual
    # executing ELF, not just the installed package NEVRA, matches its manifest.
    pid = int(_root(worker, "systemctl show joblens.service -p MainPID --value").stdout)
    assert pid > 0
    if verify_candidate:
        digest = os.environ.get("JOBLENS_GATE_RPM_SHA256")
        if digest:
            program = (f"set -- /vagrant/rpms/joblens-[0-9]*.rpm; test \"$#\" -eq 1 && sha256sum \"$1\" && "
                       f"rpm -qp --qf '[%{{FILENAMES}} %{{FILEDIGESTS}}\\n]' \"$1\" && "
                       f"sha256sum /proc/{pid}/exe && readlink /proc/{pid}/exe")
            lines = _root(worker, program).stdout.splitlines()
            assert lines[0].split()[0] == digest.lower(), "guest input is not the gate candidate RPM"
            assert f"{lines[-1]} {lines[-2].split()[0]}" in lines[1:-2], "active Core ELF differs from candidate"
            print(f"profile candidate rpm_sha256={digest} core_pid={pid} core_sha256={lines[-2].split()[0]}",
                  flush=True)
    script = '''import json, os, sys
p = '/proc/' + sys.argv[1]
start = open(p + '/stat').read().rsplit(') ', 1)[1].split()[19]
resources = []
for fd in os.listdir(p + '/fd'):
    try:
        name = os.readlink(p + '/fd/' + fd)
        info = open(p + '/fdinfo/' + fd).read().splitlines()
    except FileNotFoundError:
        continue
    ids = [line for line in info if line.startswith(('link_id:', 'prog_id:', 'map_id:'))]
    if ids:
        resources.append(name + ' ' + ' '.join(sorted(ids)))
    elif name == 'anon_inode:[perf_event]':
        resources.append(name + ' ' + fd)
print(json.dumps([start, sorted(resources)]))
'''
    start, resources = json.loads(_root(worker, f"python3 -c {shlex.quote(script)} {pid}").stdout)
    return (pid, int(start)), set(resources)


def _applied(api, resource, collectors):
    status = utils._checked_json(api.get(resource), "profile collection status")
    assert set(status["desired_collectors"]) == set(status["applied_collectors"]) == set(collectors), status
    assert not status.get("draining") and not status.get("errors"), status
    return status


def _select(api, resource, job_id, collectors, revision):
    result = utils._checked_json(api.put_json(resource, {"collectors": list(collectors), "expected_revision": revision}),
                                 "profile selection request")
    assert result["status"] == "accepted" and len(result["targets"]) == 1, result
    assert int(result["targets"][0]["JobID"]) == job_id, result
    assert set(result["targets"][0]["desired_collectors"]) == set(collectors), result
    return utils.wait_phase(f"applied collection for job {job_id}: {collectors}",
                            lambda: _applied(api, resource, collectors), 45)


def _worker_now_ns(worker):
    return int(_root(worker, "python3 -c 'import time; print(time.monotonic_ns())'").stdout)


def _build_fixture(source, binary):
    # No compiler install on the guest. Prefer a static workload; on an EL9
    # host without glibc-static, allow only an EL9-compatible dynamic ELF.
    command = ["cc", "-std=c11", "-O2", "-Wall", "-Wextra", "-Werror", "-pthread", "-Wl,--build-id",
               str(source), "-o", str(binary)]
    static = subprocess.run([*command, "-static"], capture_output=True, text=True, timeout=30)
    if static.returncode:
        subprocess.run(command, check=True, timeout=30)
        version_info = subprocess.check_output(["readelf", "--version-info", str(binary)], text=True, timeout=5)
        versions = re.findall(r"Name: GLIBC_([0-9.]+)\b", version_info)
        assert versions and all(tuple(map(int, version.split("."))) <= (2, 34) for version in versions), (
            f"workload requires static libc or an EL9-compatible compiler; dynamic versions={versions}; "
            f"static link error={static.stderr}"
        )


@pytest.mark.parametrize("scheduler", ["condor", "slurm"], ids=["condor", "slurm"])
def test_profile_collectors(scheduler, controller, worker, joblens_api, integration_root, tmp_path):
    fixture = tmp_path / WORKLOAD
    _build_fixture(integration_root / "test_jobs" / (WORKLOAD + ".c"), fixture)
    core, _ = _core_resources(worker, verify_candidate=True)
    token = uuid.uuid4().hex
    root = f"/var/lib/joblens-gate/profile-{token}"
    uploaded = f"/tmp/joblens-profile-{token}.elf"
    binary = f"{root}/{WORKLOAD}"
    target = Workload(worker, root + "/target", "target")
    neighbour = Workload(worker, root + "/neighbour", "neighbour")
    with ExitStack() as cleanup:
        # Register before remote side effects, since an SSH reply may be lost.
        cleanup.callback(_root, worker, f"rm -rf -- {root}; rm -f -- {uploaded}; test ! -e {root} && test ! -e {uploaded}")
        worker.put(str(fixture), uploaded)
        _root(worker, f"mkdir -p -m 0755 /var/lib/joblens-gate && install -d -m 0755 {root} && "
              f"install -d -m 1777 {target.directory} {neighbour.directory} && install -m 0755 {uploaded} {binary}")
        log = ProfileLog(worker)
        native = _submit(controller, f"/tmp/joblens-profile-{token}", binary, target, scheduler, cleanup)
        job = utils.wait_phase(f"{native} scheduler/PID pairing", lambda: _pair(
            controller, worker, scheduler, native, target), 120)
        neighbour_ready = _start_neighbour(worker, binary, neighbour, target.ready, cleanup)
        member = (job.worker["pid"], job.worker["start_ticks"])
        foreign = (neighbour_ready["pid"], neighbour_ready["start_ticks"])
        linked = utils.wait_gate_job(joblens_api, job)
        job_id = int(linked["JobID"])
        resource = f"/joblens/v2/jobs/{job_id}/collection"

        def check_membership():
            detail = utils._checked_json(joblens_api.get(f"/joblens/v2/jobs/{job_id}"), "profile job detail")
            identities = {(int(row["pid"]), int(row["start_ticks"])) for row in detail["pid_identities"]}
            assert member in identities and foreign not in identities, detail
            return True

        utils.wait_phase("target membership actually registered, neighbour excluded", check_membership, 45)
        # The unscheduled neighbour must not be a member of any tracked job.
        for tracked in utils.list_v2_jobs(joblens_api):
            assert not any((int(row["pid"]), int(row["start_ticks"])) == foreign
                           for row in tracked.get("pid_identities", [])), tracked
        baseline = utils.wait_phase("unchanged NewIO-only auto selection", lambda: _applied(
            joblens_api, resource, (NEW_IO,)), 45)
        baseline_core, before_resources = _core_resources(worker)
        assert baseline_core == core
        assert not log.read(), "profile records emitted before explicitly selecting profile instances"
        _select(joblens_api, resource, job_id, (NEW_IO, *COLLECTORS), baseline["revision"])
        selected_ns = _worker_now_ns(worker)

        def live_zero():
            rows = _observed(log, job_id, foreign)
            for name in COLLECTORS:
                assert any(int(row["observed_begin_ns"]) >= selected_ns for row in _summary(rows, name)), (
                    f"{name} never produced a valid window after selection; last records={log.records[-8:]}"
                )
            assert _point_hits(rows, POINT, member) == _point_hits(rows, FUNCTION, member) == 0
            assert all(int(row["completed"]) == 0 and row["min_ns"] is None and row["max_ns"] is None
                       for row in _summary(rows, SPAN)), "not an empty span window"
            assert all(int(op["matched"]) == 0 for row in _summary(rows, FILE_IO) for op in row["ops"])
            return rows

        rows = utils.wait_phase("live zero-valued profile windows, not merely applied selection", live_zero, 45)
        capture_ids = {name: _summary(rows, name)[-1]["capture_id"] for name in COLLECTORS}
        active_core, active_resources = _core_resources(worker)
        assert active_core == core
        added = active_resources - before_resources
        assert added, "successful profile windows without additional live Core BPF/perf resources"

        def both(operation):
            target.command(operation)
            neighbour.command(operation)
            return target.ack(operation), neighbour.ack(operation)

        def through(starts, results):
            boundary = max(int(ack["end_ns"]) for ack in results)
            return utils.wait_phase(f"completed observed profile windows through {boundary}", lambda: _phase_rows(
                log, job_id, foreign, starts, boundary, capture_ids), 45)

        point_truth = both("syscalls")
        assert tuple(ack["calls"] for ack in point_truth) == (200, 300)
        point_rows = through(_window_ends(rows, POINT), point_truth)
        assert _point_hits(point_rows, POINT, member) == 200

        function_start = _window_ends(_observed(log, job_id, foreign), FUNCTION)
        function_truth = both("function")
        for ack, fixture_ready in zip(function_truth, (target.ready, neighbour_ready)):
            threads = ack["threads"]
            assert ack["calls"] == 31 and [(row["kind"], row["calls"]) for row in threads] == [
                ("existing", 11), ("new", 13), ("main", 7)]
            assert len({row["tid"] for row in threads}) == 3
            assert threads[0]["tid"] == fixture_ready["existing_tid"] and threads[2]["tid"] == fixture_ready["pid"]
        function_rows = through(function_start, function_truth)
        assert _point_hits(function_rows, FUNCTION, member) == 31

        span_start = _window_ends(_observed(log, job_id, foreign), SPAN)
        target.command("span")
        neighbour.command("span")
        begin_inside = []
        for process in (target, neighbour):
            marker = utils.wait_phase(f"{process.role} inside measured function", lambda: _json_file(
                worker, f"{process.directory}/active.{process.seq}.json"), 15)
            assert marker["pid"] == process.ready["pid"]
            begin_inside.append(int(marker["inside_ns"]))
        blocked = utils.wait_phase("span crosses a real report boundary while blocked", lambda: _phase_rows(
            log, job_id, foreign, span_start, max(begin_inside) + 5_000_000, capture_ids), 15)
        assert not any(int(row["completed"]) for row in blocked), blocked
        blocked_through = _window_ends(blocked, SPAN)[SPAN]
        target.release_span()
        neighbour.release_span()
        span_truth = target.ack("span"), neighbour.ack("span")
        span_observed = through(span_start, span_truth)
        span_rows = _summary(span_observed, SPAN)
        assert all(row["hist"]["unit"] == "ns" and sum(int(count) for _, count in row["hist"]["bins"]) ==
                   int(row["completed"]) for row in span_rows)
        assert [sum(int(row[measure]) for row in span_rows) for measure in ("begins", "ends", "completed")] == [1, 1, 1]
        completion, = [row for row in span_rows if int(row["completed"])]
        duration = int(completion["sum_ns"])
        assert duration == int(completion["min_ns"]) == int(completion["max_ns"])
        assert completion["hist"]["bins"] == [[duration.bit_length(), "1"]]
        assert blocked_through - begin_inside[0] <= duration <= (
            int(span_truth[0]["span_end_ns"]) - int(span_truth[0]["span_begin_ns"]))

        tail, = [row for row in span_observed if row["kind"] == "sample"]
        assert tail["capture_id"] == completion["capture_id"] and tail["window_seq"] == completion["window_seq"]
        assert _member(tail["member"]) == member and tail["thread_id"] == target.ready["pid"]
        assert int(tail["elapsed_ns"]) == int(tail["end_ns"]) - int(tail["begin_ns"]) == duration
        assert int(span_truth[0]["span_begin_ns"]) <= int(tail["begin_ns"]) <= begin_inside[0]
        assert blocked_through <= int(tail["end_ns"]) <= int(span_truth[0]["span_end_ns"])

        io_edge = _worker_now_ns(worker)
        io_start = utils.wait_phase("fresh empty I/O timer edge before sampling", lambda: _window_ends(_phase_rows(
            log, job_id, foreign, _window_ends(rows, FILE_IO), io_edge, capture_ids), FILE_IO), 20)
        io_truth = both("io")
        assert all(ack["append_contents"] == "ABCZ" for ack in io_truth)
        # The ring can deliver before or after the timer handling that closes
        # the window. Wait for the exact data, never a guessed I/O sleep.
        def exact_io():
            observed = _phase_rows(log, job_id, foreign, io_start,
                                   max(int(truth["end_ns"]) for truth in io_truth), capture_ids)
            _check_io(observed, io_truth[0])
            return observed

        io_rows = utils.wait_phase("production ring samples and summary denominators", exact_io, 30)
        print(json.dumps({"profile_native": job.identity, "job_id": job_id, "target": target.ready,
                          "neighbour": neighbour_ready, "truth": [point_truth, function_truth, span_truth, io_truth],
                          "observations": point_rows + function_rows + span_observed + io_rows}, sort_keys=True), flush=True)

        status = _applied(joblens_api, resource, (NEW_IO, *COLLECTORS))
        _select(joblens_api, resource, job_id, (NEW_IO,), status["revision"])

        def detached():
            post_core, resources = _core_resources(worker)
            assert post_core == core, "Core restarted; process exit is not collector detach evidence"
            assert not (resources - before_resources), f"additional BPF/perf FDs after detach: {resources - before_resources}"
            return True

        utils.wait_phase("profile BPF links/maps/perf FDs released on live Core", detached, 30)
        utils.wait_writer_idle(worker)
        post = ProfileLog(worker)
        detached_truth = target.run("syscalls")
        assert detached_truth["calls"] == 200 and _alive(worker, job.worker)
        check_membership()
        # Still a live job under NewIO. Cross the longest configured report
        # interval on the worker clock and reject any post-detach profile row.
        horizon = int(detached_truth["end_ns"]) + (IO_SUMMARY_MS + 1000) * 1_000_000
        utils.wait_phase("post-detach reporting horizon", lambda: _worker_now_ns(worker) > horizon, 15)
        utils.wait_writer_idle(worker)
        assert not post.read(), f"profile output continued after detach: {post.records}"
        detached()
        target.run("finish")
        neighbour.run("finish")
        utils.wait_phase("same-UID neighbour exited", lambda: not _alive(worker, _identity(neighbour_ready)), 15)
        utils.wait_phase("real scheduler job finished successfully", lambda: utils.verify_natural_completion(
            controller, worker, job), 60)

        def drained():
            response = joblens_api.get(resource)
            if response.status_code == 404:
                return True
            status = utils._checked_json(response, "retired profile job collection")
            return not status["applied_collectors"] and not status.get("draining")

        utils.wait_phase("scheduler exit drained the remaining NewIO collector", drained, 30)
        utils.wait_writer_idle(worker)
        assert not post.read(), "profile output returned after job exit"
        print(f"profile cleanup verified job={job_id} resources_released={sorted(added)}", flush=True)
