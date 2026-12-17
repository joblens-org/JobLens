"""Condor 当前尝试必须来自当前 starter，字段缺失时不能猜测。"""
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from flask import Flask

from trigger.api import profile_attempt
from trigger.api.profile_attempt import attempt_witness, parse_attempt
from trigger.api.routes import register_routes

ROW = {"JobNativeID": "526.0", "clusterTag": "schedd@host", "attributes": {"owner": "alice"}}
AD = """GlobalJobId = "schedd@host#526.0#100"
Owner = "alice"
NumJobStarts = 0
JobCurrentStartDate = 100
RemoteHost = "slot1@node.example"
"""


def test_first_attempt_zero_starts():
    assert parse_attempt(ROW, AD) == {
        "global_job_id": "schedd@host#526.0#100", "num_job_starts": 0,
        "job_current_start_date": 100, "remote_host": "slot1@node.example",
    }


@pytest.mark.parametrize("ad", [
    AD.replace("526.0", "527.0"), AD.replace("alice", "bob"),
    AD.replace("JobCurrentStartDate", "JobStartDate"), AD + "numjobstarts = 1\n",
    AD.replace("= 0", "= undefined"), AD.replace("schedd@host", "another@host"),
])
def test_reject_unverified_attempt(ad):
    with pytest.raises(ValueError):
        parse_attempt(ROW, ad)


@pytest.fixture
def starter(tmp_path, monkeypatch):
    """用真实文件模拟 starter 的 cwd；UID 独立于运行测试的账户。"""
    proc = tmp_path / "123"
    sandbox = proc / "cwd"
    sandbox.mkdir(parents=True)
    (proc / "exe").symlink_to("/usr/sbin/condor_starter")
    (proc / "cmdline").write_bytes(b"condor_starter\0-slot-name\0slot1\0")
    (proc / "stat").write_text("123 (condor_starter) S " + "0 " * 18 + "456\n")
    ad = sandbox / ".job.ad"
    ad.write_text(AD)
    ad.chmod(0o644)
    record = dict(ROW, JobID="42", scheduler_type="condor", execution_id="exec-A",
                  manager={"manager_pid": 123, "manager_start_ticks": 456},
                  attributes={"owner": "alice", "starter_pid": 123})
    monkeypatch.setattr(profile_attempt, "Path", lambda p: tmp_path if p == "/proc" else Path(p))
    monkeypatch.setattr(profile_attempt, "socket", SimpleNamespace(gethostname=lambda: "node.example"))
    uid = os.getuid() + 10001
    owner = SimpleNamespace(uid=uid)

    def account(n):
        if n == uid:
            return SimpleNamespace(pw_name="alice")
        if n == uid + 1:
            return SimpleNamespace(pw_name="bob")
        raise KeyError(n)

    monkeypatch.setattr(profile_attempt, "pwd", SimpleNamespace(
        getpwnam=lambda name: SimpleNamespace(pw_uid=os.getuid()), getpwuid=account))

    def file_stat(fd):
        st = os.fstat(fd)
        return SimpleNamespace(st_uid=owner.uid, st_mode=st.st_mode, st_size=st.st_size,
                               st_mtime_ns=st.st_mtime_ns)

    monkeypatch.setattr(profile_attempt, "os", Mock(
        wraps=os, fstat=file_stat, O_RDONLY=os.O_RDONLY,
        O_NONBLOCK=os.O_NONBLOCK, O_NOFOLLOW=os.O_NOFOLLOW))
    return record, ad, owner


def test_job_owned_ad_reaches_authenticated_job_detail(starter, monkeypatch):
    record, _, _ = starter
    monkeypatch.setenv("JOBLENS_TRIGGER_AUTH", "on")
    monkeypatch.setenv("JOBLENS_TRIGGER_TOKEN", "node-test")
    core = Mock()
    core.call.return_value = record
    app = Flask(__name__)
    register_routes(app, core, None, None, None)
    client = app.test_client()
    url = "/joblens/v2/jobs/42?include_stream_identity=true&include_attempt=true"
    assert client.get(url).status_code == 401
    core.call.assert_not_called()
    response = client.get(url, headers={"X-JobLens-Token": "node-test"})
    assert response.status_code == 200
    assert response.json["attempt_witness"] == parse_attempt(ROW, AD)
    assert response.headers["Cache-Control"] == "no-store"
    core.call.assert_called_once_with("jobs/get", {"JobID": "42", "include_stream_identity": True})


@pytest.mark.parametrize("case", [
    "root", "condor", "foreign", "unmapped", "writable", "symlink",
    "changed_starter", "missing_execution", "wrong_slot",
])
def test_starter_and_ad_constraints(starter, case):
    record, ad, owner = starter
    if case == "root":
        owner.uid = 0
    elif case == "condor":
        owner.uid = os.getuid()
    elif case == "foreign":
        owner.uid += 1
    elif case == "unmapped":
        owner.uid += 2
    elif case == "writable":
        ad.chmod(0o664)
    elif case == "symlink":
        target = ad.rename(ad.with_name("other"))
        ad.symlink_to(target)
    elif case == "changed_starter":
        record["manager"]["manager_start_ticks"] += 1
    elif case == "missing_execution":
        del record["execution_id"]
    elif case == "wrong_slot":
        ad.write_text(AD.replace("slot1", "slot2"))
    expected = parse_attempt(ROW, AD) if case in ("root", "condor") else None
    assert attempt_witness(record) == expected
