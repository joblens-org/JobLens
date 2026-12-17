"""Read a Condor execution witness from a Core-verified starter, never a caller path."""
import json
import os
from pathlib import Path
import pwd
import re
import socket
import stat


def parse_attempt(record, content):
    fields = {}
    required = {"globaljobid", "owner", "numjobstarts", "jobcurrentstartdate", "remotehost"}
    for line in content.splitlines():
        key, sep, raw = line.partition("=")
        key = key.strip().lower()
        if not sep or key not in required:
            continue
        if key in fields:
            raise ValueError("ambiguous ad")
        fields[key] = json.loads(raw.strip())
    if fields.keys() != required:
        raise ValueError("incomplete ad")
    gid = fields["globaljobid"]
    starts, when = fields["numjobstarts"], fields["jobcurrentstartdate"]
    remote = fields["remotehost"]
    if (not isinstance(gid, str) or not gid.startswith(record["clusterTag"] + "#" + record["JobNativeID"] + "#")
            or len(gid.split("#")) != 3 or not gid.split("#")[2]
            or not fields["owner"] or fields["owner"] != record["attributes"]["owner"]
            or type(starts) is not int or starts < 0 or type(when) is not int or when <= 0
            or not isinstance(remote, str) or not re.fullmatch(r"slot[\w.]+@[\w.-]+", remote)):
        raise ValueError("mismatched ad")
    return {"global_job_id": gid, "num_job_starts": starts,
            "job_current_start_date": when, "remote_host": remote}


def attempt_witness(record):
    """An unavailable witness leaves the ordinary jobs/get response unchanged."""
    try:
        if not record.get("execution_id") or record.get("scheduler_type") != "condor":
            return None
        manager = record["manager"]
        pid = int(manager["manager_pid"])
        if pid <= 0 or record["attributes"]["starter_pid"] != pid:
            return None
        proc = Path("/proc") / str(pid)

        def same_starter():
            fields = (proc / "stat").read_text().rsplit(") ", 1)[1].split()
            return (int(fields[19]) == int(manager["manager_start_ticks"])
                    and fields[0] not in ("X", "Z")
                    and Path(os.readlink(proc / "exe")).name == "condor_starter")

        if not same_starter():
            return None
        daemon_uids = {0, pwd.getpwnam("condor").pw_uid}
        if proc.stat().st_uid not in daemon_uids:
            return None
        fd = os.open(proc / "cwd" / ".job.ad", os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_mode & 0o022
                    or info.st_size > 1 << 20):
                return None
            # HTCondor switches to user privileges before WriteAdFiles().
            # Compare with Core's owner, never with a name supplied by the file itself.
            if (info.st_uid not in daemon_uids
                    and pwd.getpwuid(info.st_uid).pw_name != record["attributes"]["owner"]):
                return None
            content = stream.read((1 << 20) + 1)
            if len(content) != info.st_size or os.fstat(fd).st_mtime_ns != info.st_mtime_ns:
                return None
        attempt = parse_attempt(record, content.decode())
        slot, host = attempt["remote_host"].split("@")
        args = (proc / "cmdline").read_bytes().split(b"\0")
        if (host != socket.gethostname() or slot.encode() not in args or not same_starter()):
            return None
        return attempt
    except (KeyError, ValueError, IndexError, OSError, TypeError, OverflowError, RecursionError):
        return None
