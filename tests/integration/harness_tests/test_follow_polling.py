"""Exercise the actual follow reader against a local ASCII spool, without SSH."""
import json
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from test_m3_collection_helpers import INTEGRATION, utils  # noqa: F401


def test_resume_checks_snapshot_even_when_a_new_sample_arrives(utils, monkeypatch, tmp_path):
    monkeypatch.setitem(sys.modules, "utils", utils)
    monkeypatch.syspath_prepend(str(INTEGRATION / "test_cases"))
    from test_cases import test_point_capture_follow as follow

    reader = follow._FollowReader(None, tmp_path, "A", after=5)
    rows = [dict(seq=str(i), capture_id="A", job_id="42", weight=i) for i in (6, 7, 8)]
    frames = [dict(type="meta", capture_id="A", version=1, after_seq="5",
                   capture={"id": "A", "JobID": "42"})]
    frames.extend(dict(type="record", capture_id="A", record=row) for row in rows)
    batches = iter((frames[:2], frames[2:], []))

    def read_batch(worker, command):
        text = "".join(json.dumps(f) + "\n" for f in next(batches))
        return subprocess.CompletedProcess(command, 0, stdout=text)

    monkeypatch.setattr(follow, "_root", read_batch)
    assert not reader.replay_snapshot(rows[:2])  # Only seq 6 is available.
    assert reader.replay_snapshot(rows[:2])
    assert reader.records == rows  # Seq 8 stays available for the final comparison.
    with pytest.raises(AssertionError):
        reader.replay_snapshot([rows[0], dict(rows[1], weight=0)])


def test_bad_frame_fails_first_poll_and_keeps_cursor(utils, monkeypatch, tmp_path):
    monkeypatch.setitem(sys.modules, "utils", utils)
    monkeypatch.syspath_prepend(str(INTEGRATION / "test_cases"))
    from test_cases import test_point_capture_follow as follow

    reads = []

    def local_tail(worker, command):
        reads.append(command)
        return subprocess.run(shlex.split(command), capture_output=True, text=True, check=True)

    monkeypatch.setattr(follow, "_root", local_tail)
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    reader = follow._FollowReader(None, tmp_path, "A")
    spool = Path(reader.path) / "frames"
    spool.parent.mkdir()

    def line(kind, **fields):
        return json.dumps(dict(type=kind, capture_id="A", **fields)) + "\n"

    record = {"seq": "1", "capture_id": "A", "job_id": "42"}
    prefix = line("meta", version=1, after_seq="0", capture={"id": "A", "JobID": "42"})
    prefix += line("record", record=record)
    bad = '{"type":"heartbeat","capture_id":"wrong-capture"}\n'
    spool.write_text(prefix + bad + line("heartbeat"), encoding="ascii")

    with pytest.raises(AssertionError, match="wrong-capture"):
        utils.wait_phase("follow backlog", reader.read, 1)
    assert len(reads) == 1
    assert reader.offset == len(prefix) and reader.records == [record]
    with pytest.raises(AssertionError, match="wrong-capture"):
        reader.read()
    assert reader.offset == len(prefix) and reader.records == [record]

    # The same cursor must also leave an incomplete frame for the next read.
    end = line("end", capture={"id": "A", "phase": "ended", "last_seq": "1"})
    spool.write_text(prefix + end[:-1], encoding="ascii")
    assert reader.read() == [record] and reader.ended is None and reader.offset == len(prefix)
    with spool.open("a", encoding="ascii") as log:
        log.write("\n")
    assert reader.read() == [record] and reader.ended["last_seq"] == "1"
    assert reader.offset == spool.stat().st_size
