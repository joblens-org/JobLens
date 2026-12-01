#!/usr/bin/env python3
"""Disposable guest-only install and real legacy-store upgrade exercises.

All API calls use guest loopback. No credentials or configuration contents are
printed; the old configuration backup and database remain inside the VM.
"""

import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from upgrade_leveldb import Store, snapshot

DB = Path("/var/JobLens/job.db")
CONFIG = Path("/etc/JobLens/config.yaml")
OUTPUT = Path("/var/log/joblens/output.log")
STATE = Path("/var/tmp/joblens-upgrade-gate")
MANUAL_CONFIG = Path("/vagrant/presets/configs/joblens_core_manual_trigger.yaml")


class PackageDigestError(ValueError):
    """The supplied package bytes did not match the trusted digest."""


def run(*args, timeout=180):
    return subprocess.run(args, check=True, timeout=timeout, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE)


def verified_package(path, expected):
    if not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ValueError("invalid RPM SHA256")
    with open(path, "rb") as package:
        digest = hashlib.file_digest(package, "sha256").hexdigest() if hasattr(hashlib, "file_digest") else None
        if digest is None:
            sha = hashlib.sha256()
            for block in iter(lambda: package.read(1024 * 1024), b""):
                sha.update(block)
            digest = sha.hexdigest()
    if digest != expected:
        raise PackageDigestError("RPM SHA256 mismatch")


def legacy_package_identity(package, tag):
    match = re.fullmatch(r"ver-([0-9]+\.[0-9]+\.[0-9]+)", tag)
    if not match:
        raise ValueError("invalid historical tag")
    identity = run("rpm", "-qp", "--qf", "%{NAME}-%{VERSION}-%{RELEASE}.%{ARCH}", package).stdout.decode()
    if not re.fullmatch(rf"joblens-{re.escape(match.group(1))}-[A-Za-z0-9_.+~]+\.el9\.x86_64", identity):
        raise ValueError("historical RPM NEVRA does not match selected tag")
    print("historical_package_nevra=" + identity, flush=True)


def rpm_content(package, name):
    archive = subprocess.Popen(["rpm2cpio", package], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        extracted = subprocess.run(["cpio", "--quiet", "-i", "--to-stdout", "./" + name.lstrip("/")],
                                   stdin=archive.stdout, capture_output=True, timeout=60, check=True)
        archive.stdout.close()
        _, error = archive.communicate(timeout=60)
        if archive.returncode or not extracted.stdout:
            raise ValueError("RPM extraction failed")
        return extracted.stdout
    finally:
        if archive.poll() is None:
            archive.kill()
            archive.wait()


def service(action, *units):
    run("systemctl", action, *units, timeout=60)


def ready_service():
    service("start", "joblens.service")
    service("start", "joblens-trigger.service")


def install_transition(action, package):
    """Prevent RPM scriptlets from starting services against the wrong DB."""
    units = ("joblens.service", "joblens-trigger.service")
    service("mask", *units)
    try:
        run("dnf", action, "-y", package, timeout=240)
    finally:
        service("unmask", *units)


def ensure_test_token(path=Path("/etc/JobLens/secrets.env")):
    """Install a VM-local credential when the old release did not create one."""
    if path.exists():
        return
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w") as output:
        output.write("JOBLENS_TRIGGER_TOKEN=" + secrets.token_hex(24) + "\nJOBLENS_TRIGGER_AUTH=on\n")


def install_old_fixture(package, digest, tag):
    verified_package(package, digest)
    legacy_package_identity(package, tag)
    install_transition("install", package)
    verify_nevra(package)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    ensure_test_token()
    ready_service()
    wait_old_ready()
    verify_running_elf(package)


def token():
    path = Path("/etc/JobLens/secrets.env")
    if not path.exists():
        return ""
    matches = re.findall(r"(?m)^JOBLENS_TRIGGER_TOKEN=([0-9a-fA-F]{48}|[0-9a-fA-F]{64})$", path.read_text())
    if len(matches) != 1:
        raise ValueError("invalid guest token")
    return matches[0]


def api(path, payload=None, method=None):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"}
    credential = token()
    if credential:
        headers["Authorization"] = "Bearer " + credential
    request = urllib.request.Request("http://127.0.0.1:7592" + path, data=data,
                                     headers=headers, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=5) as response:
        return json.load(response)


def wait(label, function, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = function()
            if value:
                return value
        except (OSError, ValueError, KeyError, AssertionError) as exc:
            last = type(exc).__name__
        time.sleep(1)
    raise RuntimeError(f"{label} not ready ({last or 'predicate false'})")


def wait_old_ready():
    def check():
        result = api("/joblens/jobs/count")
        return result.get("status") == "ok" and isinstance(result.get("job_count"), int)
    wait("legacy count RPC", check)


def wait_current_ready():
    def check():
        value = api("/joblens/v2/status")
        store = value["store"]
        return store["running"] is True and store["migration_complete"] is True and store["persistence"]["schema_version"] == 5
    wait("candidate store-backed status", check)


def verify_running_elf(package):
    expected = hashlib.sha256(rpm_content(package, "/usr/bin/JobLens")).hexdigest()
    pid = run("systemctl", "show", "--property=MainPID", "--value", "joblens.service").stdout.decode().strip()
    if not re.fullmatch(r"[1-9][0-9]*", pid):
        raise ValueError("Core MainPID missing")
    with open(f"/proc/{pid}/exe", "rb") as binary:
        actual = hashlib.sha256(binary.read()).hexdigest()
    if actual != expected:
        raise ValueError("running Core differs from package ELF")
    print(f"running_core_pid={pid} elf_sha256={actual}", flush=True)


def verify_nevra(package):
    fmt = "%{NAME}-%{EPOCHNUM}:%{VERSION}-%{RELEASE}.%{ARCH}"
    packaged = run("rpm", "-qp", "--qf", fmt, package).stdout.decode()
    installed = run("rpm", "-q", "--qf", fmt, "joblens").stdout.decode()
    if packaged != installed or not packaged.startswith("joblens-"):
        raise ValueError("installed RPM NEVRA mismatch")
    print(f"installed_nevra={installed} kernel={os.uname().release}", flush=True)


def verify_trigger_ready():
    service("is-active", "joblens.service", "joblens-trigger.service")
    response = api("/joblens/healthy")
    if response.get("healthy") is not True:
        raise ValueError("Core or Trigger is not healthy")


def writer_status():
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(5)
        connection.connect("/var/JobLens/rpc.sock")
        connection.sendall(json.dumps({"method": "WriterManager/output_status", "params": {}}).encode())
        connection.shutdown(socket.SHUT_WR)
        chunks = []
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    data = json.loads(b"".join(chunks))
    if data.get("status") != "ok":
        raise ValueError("writer status RPC not ready")
    return data


def start_workload():
    process = subprocess.Popen([sys.executable, "-c", "while True: pass"],
                               stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        ticks = int(Path(f"/proc/{process.pid}/stat").read_text().rsplit(") ", 1)[1].split()[19])
    except BaseException:
        stop_workload(process)
        raise
    return process, ticks


def stop_workload(process):
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
    process.wait(timeout=10)


def old_register(pid):
    response = api("/joblens/job", {"opt": "add", "type": "job.common", "JobID": 0,
                                    "JobPIDs": [pid], "Lens": ["cpumem_collector"]})
    if response.get("status") != "ok":
        raise ValueError("legacy add rejected")
    def find():
        jobs = api("/joblens/jobs")["jobs"]
        found = [row for row in jobs if pid in row["JobPIDs"]]
        return found[0] if len(found) == 1 else None
    job = int(wait("legacy job registration", find)["JobID"])
    row = api(f"/joblens/jobs/{job}")
    if int(row["JobID"]) != job or pid not in row["JobPIDs"]:
        raise ValueError("legacy job detail does not match registered PID")
    return job


def wait_old_collection(pid):
    def contains():
        rows = api("/joblens/jobs")["jobs"]
        return any(pid in row["JobPIDs"] and "cpumem_collector" in row["CollectorNames"] for row in rows)
    wait("legacy active collector selection", contains, 60)


def current_register(pid):
    result = api("/joblens/v2/jobs", {"type": "job.common", "JobPIDs": [pid],
                                    "Lens": ["cpumem_collector"]}, method="POST")
    job = int(result["JobID"])
    def attached():
        row = api(f"/joblens/v2/jobs/{job}/collection")
        return ("cpumem_collector" in row["desired_collectors"] and
                "cpumem_collector" in row["applied_collectors"])
    wait("candidate collector attachment", attached, 60)
    return job


def wait_samples(offset, job, pid, ticks):
    def check():
        with OUTPUT.open("rb") as output:
            output.seek(offset)
            lines = output.read().decode().splitlines()
        samples = []
        for line in lines:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if str(row.get("_job_id")) != str(job):
                continue
            for process in row.get("process_data", []):
                if process.get("pid") == pid and process.get("starttime") == ticks:
                    samples.append((int(row["_timestamp"]), int(process["utime"]) + int(process["stime"])))
        return samples if any(t2 > t1 and c2 > c1 for t1, c1 in samples for t2, c2 in samples) else None
    print(f"sample_job={job} pid={pid} samples={wait('new CPU samples', check, 60)}", flush=True)


def offline(path):
    store = Store(path)
    try:
        return snapshot(store)
    finally:
        store.close()


def same_rows(left, right, include_counter=True):
    prefixes = ("j:", "h:", "c:") if include_counter else ("j:", "h:")
    return all(left["counts"][key] == right["counts"][key] and
               left["digests"][key] == right["digests"][key] for key in prefixes) and (
                   include_counter or (left["counts"]["c:"] == right["counts"]["c:"] and
                                       left["other_counters_digest"] == right["other_counters_digest"]))


def absent_current(job):
    try:
        api(f"/joblens/v2/jobs/{job}")
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return True
        raise
    return False


def maintenance_disabled(status):
    if any(key in status and status[key] != [] for key in ("configured_adapters", "auto_discovery_types")):
        return False
    sources = status.get("sources")
    if isinstance(sources, list):
        return (status.get("state") == "stopped" and type(status.get("pass_count")) is int and
                status["pass_count"] == 0 and
                "configured_adapters" in status and "auto_discovery_types" in status and
                all(isinstance(source, dict) and source.get("started") is False for source in sources))
    # Disabled wiring never publishes heartbeatStatusJson; rpc_common emits
    # this exact placeholder. A live provider supplies top-level state/pass_count.
    return (sources == {"state": "not_configured"} and "state" not in status and
            "pass_count" not in status)


def identity_is_live(pid, ticks):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
        return fields[0] not in {"Z", "X"} and int(fields[19]) == ticks
    except (OSError, ValueError, IndexError):
        return False


def _control_store_status():
    store = api("/joblens/v2/status")["store"]
    if (store.get("running") is not True or store.get("migration_complete") is not True or
            type(store.get("dirty_records")) is not int or type(store.get("sync_commits")) is not int):
        raise ValueError("maintenance checkpoint store evidence unavailable")
    return store


def _control_job_identity(job, pid, ticks):
    if type(pid) is not int or pid <= 0 or type(ticks) is not int or ticks <= 0 or not identity_is_live(pid, ticks):
        raise ValueError("maintenance control process generation not live")
    row = api(f"/joblens/v2/jobs/{job}")
    if (not isinstance(row, dict) or str(row.get("JobID")) != str(job) or
            row.get("state") != "active" or row.get("source") != "manual" or row.get("scheduler_type") != ""):
        raise ValueError("maintenance control record missing or not active")
    identities = row.get("pid_identities")
    if (not isinstance(identities, list) or len(identities) != 1 or
            not isinstance(identities[0], dict)):
        raise ValueError("maintenance control process generation absent from record")
    identity = identities[0]
    raw_ticks = identity.get("start_ticks")
    identity_ticks = (raw_ticks if type(raw_ticks) is int else
                      int(raw_ticks) if isinstance(raw_ticks, str) and re.fullmatch(r"[0-9]+", raw_ticks) else None)
    boot_id = identity.get("boot_id")
    if type(identity.get("pid")) is not int or identity["pid"] != pid or identity_ticks is None or not isinstance(boot_id, str):
        raise ValueError("maintenance control process generation absent from record")
    if identity_ticks == 0 and boot_id == "":
        pass  # RPC currently records this PID without binding its generation.
    elif identity_ticks == ticks and boot_id:
        guest_boot_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
        if not guest_boot_id or boot_id != guest_boot_id:
            raise ValueError("maintenance control process generation absent from record")
    else:
        raise ValueError("maintenance control process generation absent from record")
    if not identity_is_live(pid, ticks):
        raise ValueError("maintenance control process generation not live after record read")


def verify_maintenance_checkpoint_control(switch_to_disabled, valid_timeout=20, observe_seconds=35,
                                          disabled_status=None):
    """Pair real dirty-row checkpoint behavior with the disabled 30s window."""
    if observe_seconds < 30:
        raise ValueError("maintenance observation must cover the 30 second default")
    registration_deadline = time.monotonic() + valid_timeout
    used_pids = set()
    used_ids = set()
    while True:
        if time.monotonic() >= registration_deadline:
            raise RuntimeError("valid maintenance registration race budget exhausted")
        valid, valid_ticks = start_workload()
        valid_id = None
        raced = False
        try:
            if valid.pid in used_pids:
                raise ValueError("maintenance retry reused a process PID")
            used_pids.add(valid.pid)
            initial = _control_store_status()
            valid_id = current_register(valid.pid)
            if type(valid_id) is not int or valid_id <= 0 or valid_id in used_ids:
                raise ValueError("maintenance retry reused or produced an invalid JobID")
            used_ids.add(valid_id)
            _control_job_identity(valid_id, valid.pid, valid_ticks)
            store = _control_store_status()
            if store["sync_commits"] < initial["sync_commits"]:
                raise ValueError("maintenance sync counter decreased")
            raced = store["sync_commits"] > initial["sync_commits"]
            if not raced:
                if store["dirty_records"] <= initial["dirty_records"]:
                    raise ValueError("manual registration did not produce a dirty record")
                def clean():
                    _control_job_identity(valid_id, valid.pid, valid_ticks)
                    now = _control_store_status()
                    return now if now["sync_commits"] > initial["sync_commits"] else None
                final = wait("valid maintenance checkpoint", clean, valid_timeout)
                print(f"maintenance_positive_counters=verified sync_before={initial['sync_commits']} "
                      f"sync_after={final['sync_commits']} dirty_before={initial['dirty_records']} "
                      f"dirty_after_register={store['dirty_records']} dirty_after={final['dirty_records']}", flush=True)
                print(f"maintenance_positive_checkpoint=true job={valid_id} pid={valid.pid} "
                      f"start_ticks={valid_ticks}", flush=True)
        finally:
            stop_workload(valid)
        if not raced:
            break
        print("maintenance_control_registration_raced_checkpoint=true", flush=True)
        try:
            result = api(f"/joblens/v2/jobs/{valid_id}", method="DELETE")
        except urllib.error.HTTPError as exc:
            if exc.code != 503:
                raise
            try:
                error = json.load(exc)
            except ValueError:
                raise exc from None
            if (not isinstance(error, dict) or error.get("code") != "remove_failed" or
                    not isinstance(error.get("message"), str) or not error["message"].strip()):
                raise
            if not absent_current(valid_id):
                raise
            print(f"maintenance_control_remove_failed_confirmed_absent=true job={valid_id}", flush=True)
        else:
            if (result.get("status") != "success" or result.get("mode") != "erase" or
                    result.get("deleted_count") != 1 or result.get("erased_instances") != [str(valid_id)] or
                    result.get("record_retained") is not False):
                raise ValueError("raced maintenance control deletion was not accepted")
            wait("retire raced maintenance control", lambda: absent_current(valid_id), valid_timeout)

    switch_to_disabled()
    disabled, disabled_ticks = start_workload()
    try:
        initial = _control_store_status()
        if initial["dirty_records"] != 0:
            raise ValueError("disabled maintenance baseline is not clean")
        disabled_id = current_register(disabled.pid)
        started = time.monotonic()
        deadline = started + observe_seconds
        while True:
            if disabled_status is not None and not disabled_status():
                raise ValueError("disabled maintenance service instance changed")
            _control_job_identity(disabled_id, disabled.pid, disabled_ticks)
            store = _control_store_status()
            if store["dirty_records"] <= 0 or store["sync_commits"] != initial["sync_commits"]:
                raise ValueError("disabled maintenance checkpoint unexpectedly ran")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(1, remaining))
        print(f"maintenance_disabled_no_checkpoint=true job={disabled_id} pid={disabled.pid} "
              f"start_ticks={disabled_ticks} disabled_sync={initial['sync_commits']} "
              f"dirty_final={store['dirty_records']} observed_seconds={time.monotonic() - started:.3f}", flush=True)
    finally:
        stop_workload(disabled)


def _upgrade_permission_paths():
    return (CONFIG, Path("/etc/JobLens/trigger/config.yaml"),
            Path("/etc/JobLens/trigger/gunicorn.conf.py"), Path("/etc/JobLens/secrets.env"))


def prepare_legacy_fixture_secret():
    """Exercise RPM hardening on this disposable worker's synthetic token."""
    path = _upgrade_permission_paths()[-1]
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
        raise ValueError("unsafe legacy fixture credential ownership")
    os.chmod(path, 0o640, follow_symlinks=False)
    print("legacy_fixture_secret_mode=640", flush=True)


def check_package_permissions(stage):
    modes = {str(path): f"{path.stat().st_mode & 0o777:03o}" for path in _upgrade_permission_paths()}
    print(f"{stage}_file_modes=" + json.dumps(modes, sort_keys=True), flush=True)
    if any(mode != "600" for mode in modes.values()):
        raise ValueError(f"wrong {stage} configuration or secret permissions")


def install(action, package, digest, tag=None):
    verified_package(package, digest)
    if action == "install-default" and (CONFIG.exists() or DB.exists() or OUTPUT.parent.exists()):
        raise ValueError("default installation requires a blank VM")
    if action == "install-default":
        # Preserve real RPM first-install preset/systemd behavior; unlike a
        # version transition there is no old database or service to protect.
        run("dnf", "install", "-y", package, timeout=240)
        verify_nevra(package)
        if CONFIG.read_bytes() != rpm_content(package, str(CONFIG)):
            raise ValueError("default Core config differs from RPM")
        check_package_permissions("default")
    else:
        if tag is None:
            raise ValueError("historical tag is required")
        install_old_fixture(package, digest, tag)


def inspect_default_raw(package):
    """Attempt raw package defaults without preparing an output directory."""
    if CONFIG.read_bytes() != rpm_content(package, str(CONFIG)):
        raise ValueError("default config was overwritten")
    ready_service()
    wait_current_ready()
    verify_trigger_ready()
    verify_running_elf(package)
    if not OUTPUT.parent.is_dir():
        print("default_filewriter_parent_missing=true", flush=True)
        raise ValueError("raw default FileWriter parent missing after RPM install")
    if not wait("default FileWriter registration", lambda: any(
            row.get("name") == "file_writer" for row in writer_status()["writers"]), 30):
        raise ValueError("raw default FileWriter not registered")
    default_flow(package)


def prepared_default_flow(package):
    """Diagnostic: prepare only the missing parent; preserve RPM config bytes."""
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    service("restart", "joblens.service")
    service("restart", "joblens-trigger.service")
    wait_current_ready()
    verify_running_elf(package)
    default_flow(package)


def default_flow(package):
    if CONFIG.read_bytes() != rpm_content(package, str(CONFIG)):
        raise ValueError("default config was overwritten")
    wait_current_ready()
    for path in (CONFIG, Path("/etc/JobLens/trigger/config.yaml")):
        if path.read_bytes() != rpm_content(package, str(path)):
            raise ValueError("default configuration differs from RPM")
    process, ticks = start_workload()
    try:
        offset = OUTPUT.stat().st_size if OUTPUT.exists() else 0
        if offset != 0:
            raise ValueError("default install output is not initially empty")
        job = current_register(process.pid)
        wait_samples(offset, job, process.pid, ticks)
        for path in (CONFIG, Path("/etc/JobLens/trigger/config.yaml")):
            if path.read_bytes() != rpm_content(package, str(path)):
                raise ValueError("default config changed during flow")
    finally:
        stop_workload(process)
    if CONFIG.read_bytes() != rpm_content(package, str(CONFIG)):
        raise ValueError("default config changed after sampling")


def run_independent_flows(first, second):
    """Run both VM evidence branches; never convert a failed branch to PASS."""
    errors = []
    for name, operation in (("default", first), ("upgrade", second)):
        try:
            operation()
            print(f"{name}_result=PASS", flush=True)
        except Exception:
            errors.append(name)
            print(f"{name}_result=FAIL", flush=True)
    return errors


def upgrade_flow(old_package, old_digest, candidate, candidate_digest):
    if STATE.exists():
        raise ValueError("upgrade state already exists; VM must be disposable")
    STATE.mkdir(mode=0o700)
    shutil.copy2(CONFIG, STATE / "legacy-config.yaml")
    print("legacy_config_sha256=" + hashlib.sha256(CONFIG.read_bytes()).hexdigest(), flush=True)
    active = historical = newer = None
    try:
        active, active_ticks = start_workload()
        historical, _ = start_workload()
        wait_old_ready()
        active_id, history_id = old_register(active.pid), old_register(historical.pid)
        wait_old_collection(active.pid)
        stop_workload(historical)
        def naturally_archived():
            try:
                api(f"/joblens/jobs/{history_id}")
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    return True
                raise
            return False
        wait("legacy process exit and natural retirement", naturally_archived, 60)
        active_before = api(f"/joblens/jobs/{active_id}")
        if int(active_before["JobID"]) != active_id or active.pid not in active_before["JobPIDs"]:
            raise ValueError("legacy active record disappeared before upgrade")
        service("stop", "joblens-trigger.service", "joblens.service")
        before = offline(DB)
        if (active_id not in before["ids"]["j:"] or history_id not in before["ids"]["h:"] or
                not before["counter"] or before["counter"] <= max(active_id, history_id)):
            raise ValueError("legacy active, archived and watermark evidence missing")
        print("legacy_before=" + json.dumps(before, sort_keys=True), flush=True)
        verified_package(candidate, candidate_digest)
        # Block scriptlet starts so no candidate writes before the supported
        # non-secret test configuration is installed.
        prepare_legacy_fixture_secret()
        install_transition("upgrade", candidate)
        service("stop", "joblens-trigger.service", "joblens.service")
        check_package_permissions("upgrade")
        shutil.copy2(MANUAL_CONFIG, CONFIG)
        os.chmod(CONFIG, 0o600)
        ready_service()
        wait_current_ready()
        verify_nevra(candidate)
        verify_running_elf(candidate)
        if not absent_current(active_id) or not absent_current(history_id):
            raise ValueError("legacy active row unexpectedly migrated")
        newer, newer_ticks = start_workload()
        offset = OUTPUT.stat().st_size
        new_id = current_register(newer.pid)
        if new_id <= before["max_id"] or new_id < before["counter"]:
            raise ValueError("candidate reissued a legacy JobID")
        wait_samples(offset, new_id, newer.pid, newer_ticks)
        service("stop", "joblens-trigger.service", "joblens.service")
        legacy = offline(Path(str(DB) + ".legacy"))
        candidate_db = offline(DB)
        if not same_rows(before, legacy):
            raise ValueError("legacy logical rows changed during quarantine")
        legacy_ids = set(before["ids"]["j:"]) | set(before["ids"]["h:"])
        candidate_ids = set(candidate_db["ids"]["j:"]) | set(candidate_db["ids"]["h:"])
        if legacy_ids & candidate_ids:
            raise ValueError("legacy IDs unexpectedly present in candidate j:/h: rows")
        if candidate_db["ids"]["j:"] != [new_id] or candidate_db["ids"]["h:"]:
            raise ValueError("unexpected rows in candidate j:/h: before maintenance control")
        print(f"candidate_old_rows_absent=true legacy_active_id={active_id} legacy_history_id={history_id} "
              f"candidate_id={new_id}", flush=True)
        if not candidate_db["counter"] or candidate_db["counter"] <= new_id:
            raise ValueError("candidate watermark did not advance")
        print("legacy_after_quarantine=" + json.dumps(legacy, sort_keys=True), flush=True)
        print("candidate_before_rollback=" + json.dumps(candidate_db, sort_keys=True), flush=True)

        original = CONFIG.read_bytes()
        text = original.decode()
        if "job_registry_config:\n" not in text:
            raise ValueError("candidate test config missing registry section")
        ready_service()
        wait_current_ready()
        disabled_generation = {}
        def disabled_status():
            pid = run("systemctl", "show", "--property=MainPID", "--value", "joblens.service").stdout.decode().strip()
            return pid == disabled_generation.get("pid") and identity_is_live(int(pid), disabled_generation["ticks"])
        def switch_to_disabled():
            service("stop", "joblens-trigger.service", "joblens.service")
            journal = run("journalctl", "-u", "joblens", "-n", "0", "--show-cursor", "--no-pager").stdout.decode()
            cursor = next((line.split(": ", 1)[1] for line in journal.splitlines()
                           if line.startswith("-- cursor: ")), None)
            if not cursor:
                raise ValueError("cannot establish journal cursor")
            CONFIG.write_text(text.replace("job_registry_config:\n", "job_registry_config:\n  types: [condor]\n", 1))
            ready_service()
            def rejected_types():
                log = run("journalctl", "-u", "joblens", "--after-cursor", cursor, "--no-pager").stdout.decode()
                status = api("/joblens/v2/status")
                return ("job_registry_config.types was renamed" in log and maintenance_disabled(status))
            wait("obsolete types rejected with disabled discovery", rejected_types, 60)
            pid = run("systemctl", "show", "--property=MainPID", "--value", "joblens.service").stdout.decode().strip()
            if not re.fullmatch(r"[1-9][0-9]*", pid):
                raise ValueError("disabled Core MainPID unavailable")
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
            disabled_generation.update(pid=pid, ticks=int(fields[19]))
            if not disabled_status():
                raise ValueError("disabled Core generation not stable")
            print("obsolete_types_rejected=true maintenance_disabled_status=true", flush=True)
        verify_maintenance_checkpoint_control(switch_to_disabled, disabled_status=disabled_status)
        service("stop", "joblens-trigger.service", "joblens.service")
        CONFIG.write_bytes(original)
        os.chmod(CONFIG, 0o600)

        v5 = Path(str(DB) + ".v5")
        legacy_path = Path(str(DB) + ".legacy")
        if v5.exists() or not legacy_path.is_dir():
            raise ValueError("rollback sibling conflict")
        rollback_source = offline(DB)
        if not rollback_source["counter"] or rollback_source["counter"] <= new_id:
            raise ValueError("rollback candidate watermark is invalid")
        print("candidate_final_before_rollback=" + json.dumps(rollback_source, sort_keys=True), flush=True)
        DB.rename(v5)
        legacy_path.rename(DB)
        verified_package(old_package, old_digest)
        install_transition("downgrade", old_package)
        service("stop", "joblens-trigger.service", "joblens.service")
        shutil.copy2(STATE / "legacy-config.yaml", CONFIG)
        print("rollback_config_sha256=" + hashlib.sha256(CONFIG.read_bytes()).hexdigest(), flush=True)
        restored = offline(DB)
        if not same_rows(before, restored):
            raise ValueError("rollback changed legacy rows before watermark adjustment")
        store = Store(DB)
        try:
            store.advance(rollback_source["counter"])
        finally:
            store.close()
        advanced = offline(DB)
        if not same_rows(before, advanced, include_counter=False) or advanced["counter"] != rollback_source["counter"]:
            raise ValueError("rollback watermark adjustment changed legacy data")
        print("rollback_advanced=" + json.dumps(advanced, sort_keys=True), flush=True)
        ready_service()
        wait_old_ready()
        verify_nevra(old_package)
        verify_running_elf(old_package)
        row = api(f"/joblens/jobs/{active_id}")
        if int(row["JobID"]) != active_id or active.pid not in row["JobPIDs"]:
            raise ValueError("legacy active record not readable after rollback")
        next_id = old_register(newer.pid)
        if next_id < rollback_source["counter"] or next_id == new_id:
            raise ValueError("rollback reissued candidate JobID")
        service("stop", "joblens-trigger.service", "joblens.service")
        final = offline(DB)
        if (history_id not in final["ids"]["h:"] or
                final["digests"]["h:"] != before["digests"]["h:"]):
            raise ValueError("legacy archived record not readable after rollback")
        print(f"rollback_ids legacy_active={active_id} legacy_active_pid={active.pid} "
              f"legacy_active_start_ticks={active_ticks} legacy_history={history_id} "
              f"candidate={new_id} rollback={next_id} candidate_watermark={rollback_source['counter']}", flush=True)
    finally:
        if newer is not None:
            stop_workload(newer)
        if historical is not None and historical.poll() is None:
            stop_workload(historical)
        if active is not None:
            stop_workload(active)


def main():
    action, *args = sys.argv[1:]
    if action == "install-old" and len(args) == 3:
        install(action, *args)
    elif action == "install-default" and len(args) == 2:
        install(action, *args)
    elif action == "verify-package" and len(args) == 2:
        verified_package(*args)
    elif action == "default-flow" and len(args) == 1:
        default_flow(*args)
    elif action == "inspect-default-raw" and len(args) == 1:
        inspect_default_raw(*args)
    elif action == "prepared-default-flow" and len(args) == 1:
        prepared_default_flow(*args)
    elif action == "upgrade-flow" and len(args) == 4:
        upgrade_flow(*args)
    else:
        raise ValueError("invalid guest action")


if __name__ == "__main__":
    try:
        main()
    except PackageDigestError:
        print("upgrade guest failed: RPM SHA256 mismatch", file=sys.stderr)
        sys.exit(1)
    except Exception:
        print("upgrade guest failed", file=sys.stderr)
        sys.exit(1)
