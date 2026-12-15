"""Condor 当前尝试必须来自当前 starter，字段缺失时不能猜测。"""
import pytest

from trigger.api.profile_attempt import parse_attempt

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
