"""Required HTTP v1 tap for the existing real workload tests.

The lab routes each profiler's document channel to a StreamWriter in addition
to FileWriter and enables the protected Trigger relay. Only the reader running
on the worker sees the node's authentication token. A deployment without the
StreamWriter route is a fixture defect, so these checks fail instead of
skipping silently.
"""

import json
import shlex
import uuid

import pytest
import utils
from profile_lifecycle import profile_stream_writer


# One bounded worker-side reader per batch keeps SSH polls separate from long
# HTTP responses. Heartbeats let readers observe the stop file while idle.
_READER = r'''
import http.client, json, re, shlex, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from urllib.parse import urlencode

directory, port, targets = sys.argv[1:]
root, port, targets = Path(directory), int(port), json.loads(targets)
lock = threading.Lock()

class ReaderError(Exception):
    pass

def require(condition, message):
    if not condition:
        raise ReaderError(message)

def publish(kind, value):
    line = json.dumps([kind, value], allow_nan=False) + '\n'
    with lock, (root / 'frames').open('a', encoding='ascii') as log:
        require(kind != 'profile' or log.tell() + len(line) <= 8 * 1024 * 1024,
                'HTTP capture exceeded its 8 MiB test budget')
        log.write(line)

def error(where, exc):
    # Never log headers, raw error bodies, or exceptions from secret parsing.
    message = str(exc) if isinstance(exc, ReaderError) else type(exc).__name__
    publish('error', f'{where}: {message}')

def connect():
    return closing(http.client.HTTPConnection('127.0.0.1', port, timeout=9))

def get(path, headers, expected):
    with connect() as conn:
        conn.request('GET', path, headers=headers)
        with conn.getresponse() as reply:
            require(reply.status == expected, f"{path.split('?')[0]}: HTTP {reply.status}, expected {expected}")
            return json.load(reply) if expected == 200 else None

def ndjson(reply):
    line = reply.readline(512 * 1024 + 1)
    require(line.endswith(b'\n') and len(line) <= 512 * 1024, 'incomplete or oversized NDJSON line')
    data = json.loads(line)
    require(isinstance(data, dict), 'expected a JSON object')
    return data

def time_ns(frame, field):
    value = frame.get(field)
    require(isinstance(value, str) and re.fullmatch(r'0|[1-9][0-9]{0,19}', value), f'invalid {field}')
    return int(value)

def capture(job_id, collector):
    execution_id = executions[job_id]
    query = urlencode({'execution_id': execution_id, 'collector_name': collector, 'format': 'ndjson'})
    path = f'/joblens/v2/jobs/{job_id}/profile/stream?{query}'
    try:
        get(path, {}, 401)
        with connect() as conn:
            floor = time.monotonic_ns()
            conn.request('GET', path, headers=headers)
            with conn.getresponse() as reply:
                require(reply.status == 200, f'open HTTP {reply.status}, expected 200')
                require(reply.getheader('Content-Type', '').split(';', 1)[0] == 'application/x-ndjson',
                        'wrong HTTP media type')
                stream_id = reply.getheader('X-JobLens-Stream-Id', '')
                meta = ndjson(reply)
                expected = {'type': 'meta', 'stream_id': stream_id, 'version': 1, 'JobID': job_id,
                            'execution_id': execution_id, 'collector_name': collector, 'format': 'ndjson'}
                require(re.fullmatch(r'[A-Za-z0-9_-]{1,128}', stream_id) and type(meta.get('version')) is int
                        and meta == expected, 'first NDJSON line does not match the verified stream target')
                publish('meta', [job_id, collector, stream_id])
                sequence = 0
                record_ids = set()
                while not (root / 'stop').exists():
                    frame = ndjson(reply)
                    received = time.monotonic_ns()
                    require(frame.get('stream_id') == stream_id, 'crossed stream ID')
                    kind = frame.get('type')
                    if kind == 'heartbeat':
                        continue
                    require(kind == 'profile', 'unexpected control frame (gap/end/unknown)')
                    sequence += 1
                    data, record_id = frame.get('data'), frame.get('record_id')
                    require(frame.get('channel') == 'document' and frame.get('payload_format') == 'json'
                            and type(frame.get('sequence')) is int and frame['sequence'] == sequence
                            and isinstance(record_id, str) and record_id and record_id not in record_ids,
                            'invalid profile envelope or sequence gap')
                    record_ids.add(record_id)
                    require(isinstance(data, dict) and data.get('job_id') == job_id
                            and data.get('collector') == collector, 'wrong payload job or collector')
                    begin, end = time_ns(frame, 'observed_begin_ns'), time_ns(frame, 'observed_end_ns')
                    require(floor <= begin <= end <= received, 'stale or future observation bounds')
                    publish('profile', frame)
    except Exception as exc:
        error(f'job {job_id}, collector {collector}', exc)

try:
    [raw] = [line.partition('=')[2] for line in Path('/etc/JobLens/secrets.env').read_text().splitlines()
             if line.startswith('JOBLENS_TRIGGER_TOKEN=')]
    [token] = shlex.split(raw)
    require(bool(token), 'missing node authentication token')
    headers = {'Authorization': 'Bearer ' + token}
    capabilities = '/joblens/v2/capabilities?include_profile_stream=true'
    caps = get(capabilities, headers, 200)
    require(type(caps.get('profile_stream_version')) is int and caps['profile_stream_version'] == 1
            and caps.get('profile_stream_ready') is True, 'protected v1 relay not ready')
    executions = {}
    for job_id in dict.fromkeys(job for job, _ in targets):
        detail = get(f'/joblens/v2/jobs/{job_id}?include_stream_identity=true', headers, 200)
        execution = detail.get('execution_id')
        require(detail.get('JobID') == job_id and isinstance(execution, str) and execution,
                f'job {job_id} has no verified execution ID')
        executions[job_id] = execution
    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        readers = [pool.submit(capture, *pair) for pair in targets]
        for reader in readers:
            reader.result()
except Exception as exc:
    error('worker HTTP reader', exc)
finally:
    (root / 'done').touch()
'''


class ProfileStreams:
    def __init__(self, worker, targets):
        self.worker = worker
        self.targets = set(targets)
        assert 0 < len(self.targets) == len(targets) <= 4
        self.path = f"/tmp/joblens-http-stream-{uuid.uuid4().hex}"
        self.offset = 0
        self.meta = {}
        self.frames = []
        self.closed = False
        self.run_id = utils.writer_output_status(worker)["process_run_id"]
        self._resources(0)

    def _root(self, script, **kwargs):
        return utils.sudo_shell(self.worker, script, hide=True, timeout=10, **kwargs)

    def _resources(self, count):
        state = utils.writer_output_status(self.worker)
        assert state["process_run_id"] == self.run_id, "Core restarted during HTTP stream capture"
        writers = [row for row in state["writers"] if row["type"] == "StreamWriter"]
        assert len(writers) == 1, "opt-in HTTP checks require exactly one Core StreamWriter"
        [writer] = writers
        if count:  # Every verified meta receipt is for an already active stream.
            assert writer["subscriptions"] == writer["active"] == writer["data_fds"] == count, writer
        else:
            handles = [writer[key] for key in ("subscriptions", "active", "data_fds")]
            queued = [writer[key] for key in ("pipe_bytes", "pending_bytes", "pending_records")]
            assert all(0 <= n <= len(self.targets) for n in handles) and all(n >= 0 for n in queued), writer
            if any(handles) or any(queued):
                raise utils.PhaseNotReady(f"HTTP stream resources still in use: {writer}")
        return True

    def start(self, add_finalizer):
        self._root(f"mkdir -m 0700 -- {self.path}")
        add_finalizer(self.close)
        command = shlex.join(["timeout", "300s", "python3", "-c", _READER, self.path, str(utils.TRIGGER_PORT),
                              json.dumps(sorted(self.targets))])
        self._root(f"umask 077; : > {self.path}/frames || exit; nohup {command} </dev/null >/dev/null 2>&1 &")

        def ready():
            self.read()
            assert not self.frames, "HTTP stream emitted a profile before collection selection"
            if self.targets != self.meta.keys():
                raise utils.PhaseNotReady(f"verified meta for {sorted(self.meta)}")
            return self._resources(len(self.targets))

        utils.wait_phase("preopened protected HTTP v1 streams", ready, 25)
        return self

    def read(self):
        if not self.closed:
            text = self._root(f"tail -c +{self.offset + 1} {self.path}/frames").stdout
            complete = text[:text.rfind("\n") + 1]
            self.offset += len(complete)  # The spool is ASCII, so characters are bytes.
            for line in complete.splitlines():
                kind, data = json.loads(line)
                if kind == "error":
                    pytest.fail(data)
                elif kind == "meta":
                    job, collector, stream_id = data
                    pair = job, collector
                    if pair not in self.targets or pair in self.meta or stream_id in self.meta.values():
                        pytest.fail(f"unexpected or duplicate verified stream meta for {pair}")
                    self.meta[pair] = stream_id
                elif kind == "profile":
                    self.frames.append(data)
                else:
                    pytest.fail("unrecognized HTTP reader receipt")
        return self.frames

    def close(self):
        if self.closed:
            return
        try:
            self._root(f"touch {self.path}/stop")
            utils.wait_phase("worker closed HTTP clients", lambda: self._root(
                f"test -f {self.path}/done", warn=True).ok, 15)
            utils.wait_phase("Core reclaimed HTTP stream leases, FDs and queue", lambda: self._resources(0), 15)
            self.read()
        finally:
            self.closed = True
            self._root(f"rm -rf -- {self.path}")


def start_profile_streams(worker, targets, add_finalizer):
    # The relay is part of this fixture set, not an optional extra: require the
    # deployed StreamWriter before opening anything so a missing route cannot
    # look like a passing run.
    profile_stream_writer(worker)
    return ProfileStreams(worker, targets).start(add_finalizer)
