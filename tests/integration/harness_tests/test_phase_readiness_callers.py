"""Exercise gate readiness without provisioning a scheduler or worker."""

import importlib
from pathlib import Path
import sys
from unittest.mock import patch

import pytest
import requests
from urllib3.util import connection
from test_m3_collection_helpers import utils  # noqa: F401


@pytest.fixture
def profile(monkeypatch, utils):
    cases = Path(__file__).resolve().parents[1] / "test_cases"
    monkeypatch.syspath_prepend(str(cases))
    with patch.dict(sys.modules, utils=utils):
        for name in ("profile_http_stream", "profile_lifecycle", "test_profile_collectors"):
            sys.modules.pop(name, None)
        yield importlib.import_module("test_profile_collectors")


def test_absent_fixture_receipts_wait_but_published_wrong_identity_fails(profile, monkeypatch):
    workload = profile.Workload(None, "/fixture", "target")
    checks = (workload.read_ready, lambda: workload._ack("work"))
    monkeypatch.setattr(profile, "_json_file", lambda *_: None)
    for check in checks:
        with pytest.raises(profile.utils.PhaseNotReady):
            check()
    monkeypatch.setattr(profile, "_json_file", lambda *_: {"role": "other", "seq": 99})
    for check in checks:
        with pytest.raises(AssertionError):
            check()


def test_lagging_window_cannot_hide_gap_in_other_collector(profile, monkeypatch):
    names = (profile.POINT, profile.FUNCTION)
    log = []
    monkeypatch.setattr(profile, "_observed", lambda *_: log)
    def check():
        return profile._phase_rows(None, 7, (90, 123), dict.fromkeys(names, 10), 20, dict.fromkeys(names, "c"))

    with pytest.raises(profile.utils.PhaseNotReady):
        check()
    log.append({"collector": names[1], "kind": "summary", "observed_begin_ns": 12,
                "observed_end_ns": 21, "capture_id": "c"})
    with pytest.raises(AssertionError, match="gap/overlap"):
        check()
    log[0]["observed_begin_ns"] = 10
    log.append(dict(log[0], collector=names[0]))
    assert check() == log


@pytest.mark.parametrize("socket_error,retry", [(ConnectionRefusedError(), True), (TimeoutError(), True),
                                                 (ConnectionResetError(), False)])
def test_restart_status_only_waits_for_connection_establishment(utils, monkeypatch, socket_error, retry):
    def connect(*args, **kwargs):
        raise socket_error

    monkeypatch.setattr(connection, "create_connection", connect)
    api = utils.JobLensAPI("http://worker.invalid")
    api._session.trust_env = False
    with pytest.raises(utils.PhaseNotReady if retry else requests.ConnectionError):
        utils.status_after_restart(api)
