"""Physical Node v2: one real PointCount log drives pagination and resume."""

import json
import os
import shlex
import uuid

import pytest
import utils
from test_cases.test_point_capture_flow import (
    CAPTURES, _count, _find, _finish_job, _live_job, _ok, _records,
)
from test_cases.test_profile_collectors import _root


# Run on the execution node against the installed Trigger. Only this client
# sees the token. A private spool lets the scheduler drive workload boundaries
# independently of the HTTP connection and record an exact disconnect cursor.
_FOLLOW = r'''
import http.client, json, shlex, sys
from pathlib import Path

root, port, cid, cursor = sys.argv[1:]
root = Path(root)

def emit(frame):
    with (root / 'frames').open('a', encoding='ascii') as log:
        log.write(json.dumps(frame, allow_nan=False) + '\n')

try:
    [raw] = [line.partition('=')[2] for line in Path('/etc/JobLens/secrets.env').read_text().splitlines()
             if line.startswith('JOBLENS_TRIGGER_TOKEN=')]
    [token] = shlex.split(raw)
    assert token
    conn = http.client.HTTPConnection('127.0.0.1', int(port), timeout=9)
    try:
        conn.request('GET', f'/joblens/v2/captures/{cid}/stream?after_seq={cursor}',
                     headers={'X-JobLens-Token': token})
        with conn.getresponse() as reply:
            if reply.status != 200 or reply.getheader('Content-Type', '').split(';', 1)[0] != 'application/x-ndjson':
                emit({'type': 'test_error', 'code': f'HTTP {reply.status} or wrong content type'})
            else:
                for _ in range(100):  # max 64 records plus bounded heartbeats
                    if (root / 'stop').exists():
                        break
                    data = reply.readline(256 * 1024 + 1)
                    if not data.endswith(b'\n') or len(data) > 256 * 1024:
                        raise ValueError('incomplete or oversized line')
                    frame = json.loads(data)
                    emit(frame)
                    if frame['type'] in ('end', 'error'):
                        break
                else:
                    raise ValueError('too many follow frames')
    finally:
        conn.close()
except Exception as exc:
    emit({'type': 'test_error', 'code': type(exc).__name__})
finally:
    (root / 'done').touch()
'''


class _FollowReader:
    def __init__(self, worker, root, capture, after=0):
        self.worker = worker
        self.path = f'{root}/follow-{uuid.uuid4().hex}'
        self.capture = capture
        self.after = after
        self.offset = 0
        self.meta = None
        self.records = []
        self.ended = None

    def __enter__(self):
        args = shlex.join(['timeout', '90s', 'python3', '-c', _FOLLOW, self.path,
                           str(utils.TRIGGER_PORT), self.capture, str(self.after)])
        _root(self.worker, f'umask 077; mkdir -m 0700 {self.path} && : > {self.path}/frames || exit; '
                           f'nohup {args} </dev/null >/dev/null 2>&1 &')
        return self

    def __exit__(self, *exc_info):
        try:
            if not _root(self.worker, f'test -f {self.path}/done', warn=True).ok:
                _root(self.worker, f'touch {self.path}/stop')
                utils.wait_phase('worker disconnected its capture reader', lambda: _root(
                    self.worker, f'test -f {self.path}/done', warn=True).ok, 15)
            self.read()
        finally:
            _root(self.worker, f'rm -rf -- {self.path}')

    def replay_snapshot(self, snapshot):
        """Match every paged row; newer live frames stay in records for the final check."""
        records = self.read()
        assert self.ended is None
        shared = min(len(records), len(snapshot))
        assert records[:shared] == snapshot[:shared]
        return len(records) >= len(snapshot)

    def read(self):
        text = _root(self.worker, f'tail -c +{self.offset + 1} {self.path}/frames').stdout
        complete = text[:text.rfind('\n') + 1]
        for line in complete.splitlines(keepends=True):
            frame = json.loads(line)
            kind = frame['type']
            if kind in ('test_error', 'error'):
                pytest.fail(f'PointCount follow error: {frame.get("code")}')
            assert frame['capture_id'] == self.capture and self.ended is None, frame
            if kind == 'meta':
                assert self.meta is None and frame['version'] == 1 and frame['after_seq'] == str(self.after), frame
                assert frame['capture']['id'] == self.capture, frame
                self.meta = frame['capture']
            else:
                assert self.meta is not None, frame
                if kind == 'record':
                    record = frame['record']
                    assert record['capture_id'] == self.capture and record['job_id'] == self.meta['JobID'], frame
                    assert int(record['seq']) == self.after + len(self.records) + 1, frame
                    self.records.append(record)
                elif kind == 'end':
                    end = frame['capture']
                    assert end['id'] == self.capture and end['phase'] == 'ended', frame
                    assert int(end['last_seq']) == self.after + len(self.records), frame
                    self.ended = end
                else:
                    assert kind == 'heartbeat', frame
            self.offset += len(line)  # The worker writes ASCII, including the newline.
        return self.records


@pytest.mark.parametrize('scheduler', ['condor', 'slurm'])
@pytest.mark.skipif(os.environ.get('JOBLENS_TEST_CAPTURE_FOLLOW') != '1', reason='requires the enabled node follow pilot')
def test_point_capture_backlog_live_and_resume(scheduler, controller, worker, joblens_api, integration_root, tmp_path):
    api = joblens_api
    with _live_job(scheduler, controller, worker, api, integration_root, tmp_path) as live:
        target, job, member, job_path, base, cleanup = live
        receipt = _ok(api.post_json(CAPTURES, dict(base, request_id=uuid.uuid4().hex, duration_ms=60000)), 202)['capture']
        cid = receipt['id']
        cleanup.callback(api.delete, f'{CAPTURES}/{cid}')
        utils.wait_phase('follow test capture armed', lambda: _find(api, cid, 'running'), 25)
        assert target.run('syscalls')['calls'] == 200

        def counted(total):
            rows = _records(api, cid)
            hits = _count(rows, member)
            if hits < total:
                raise utils.PhaseNotReady(f'expected {total}, found {hits}')
            assert hits == total, f'expected {total}, found {hits}'
            return rows

        def paged_backlog():
            rows = counted(200)
            return rows if len(rows) > 8 else None  # Core's page size is eight.

        backlog = utils.wait_phase('positive backlog spans multiple pages without an HTTP reader', paged_backlog, 17)
        root = target.directory.rsplit('/', 1)[0]
        with _FollowReader(worker, root, cid) as original:
            utils.wait_phase('replay the already persisted page in the live capture',
                             lambda: len(original.read()) >= len(backlog), 12)
            assert original.meta['phase'] == 'running' and original.meta['execution_id'] == base['execution_id']
            assert original.records[:len(backlog)] == backlog
            old_high_water = int(original.meta['last_seq'])
            assert old_high_water >= len(backlog)
            assert target.run('syscalls')['calls'] == 200

            def followed_live():
                rows = original.read()
                return _count([row for row in rows if int(row['seq']) > old_high_water], member) == 200

            utils.wait_phase('same connection received newly collected positive data', followed_live, 12)
            assert original.ended is None
        resumed_after = len(original.records)
        assert _count(original.records, member) == 400
        assert _find(api, cid, 'running'), 'reader disconnect stopped collection'
        assert target.run('syscalls')['calls'] == 200  # No reader is attached here.
        missed = utils.wait_phase('new positive data collected after disconnect', lambda: counted(600), 12)
        assert len(missed) > resumed_after

        with _FollowReader(worker, root, cid, resumed_after) as resumed:
            utils.wait_phase('resumed reader receives the disconnected interval',
                             lambda: len(resumed.read()) >= len(missed) - resumed_after, 12)
            assert resumed.records[:len(missed) - resumed_after] == missed[resumed_after:]
            assert _count(resumed.records, member) == 200
            assert resumed.ended is None
            _finish_job(controller, worker, api, target, job, job_path)

            def terminal(reader):
                reader.read()
                return reader.ended

            end = utils.wait_phase('end receipt after all records', lambda: terminal(resumed), 15)
            assert end['released'] and end['execution_id'] == base['execution_id']
            sealed = _records(api, cid)
            assert sealed == original.records + resumed.records and _count(sealed, member) == 600

        with _FollowReader(worker, root, cid) as replay:
            assert utils.wait_phase('read the retained log after the job has exited', lambda: terminal(replay), 12) == end
            assert replay.records == sealed
        print(f'follow {scheduler} {job.native_id} capture={cid} backlog={len(backlog)} records/200 hits live=200 missed=200 '
              f'resume_after={resumed_after} final_records={len(sealed)} final_hits=600 '
              f'coverage={end["coverage_state"]} matches retained pagination after exit', flush=True)
