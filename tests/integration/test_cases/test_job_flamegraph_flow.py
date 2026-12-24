"""Hosted EL9: exercise the production flamegraph instances in real scheduler jobs."""

import json
from pathlib import PurePosixPath
import re
import shlex

import pytest
import utils
from profile_http_stream import start_profile_streams
from profile_lifecycle import (
    assert_no_profile_readers, assert_pilot_rejects_preset, select_profile,
    verified_execution, wait_for_retired_execution,
)


ON = 'oncpu_flamegraph'
OFF = 'offcpu_flamegraph'
NEWIO = 'new_io_usage'
SCHEMA = 'job_cpu_flamegraph/v1'
MODES = {ON: ('oncpu', 'samples'), OFF: ('offcpu', 'nanoseconds')}
BUILD_ID = r'[0-9a-f]{40}'
USER_FRAME = re.compile(fr'u:({BUILD_ID})\+0x[0-9a-f]+')
PRESSURE_THREADS = 16  # The preset sets pending_limit to 8.
PROBE_BUILD = '/vagrant/test_jobs/job_flamegraph_gate_build.py'


def _worker_json(worker, program, *args):
    command = shlex.join(['python3', '-c', program, *(str(arg) for arg in args)])
    return json.loads(worker.sudo(command, hide=True, timeout=10).stdout)


@pytest.fixture(scope='module')
def flamegraph_elf(worker):
    assert utils.PRESET_NAME in {
        'alm9-kernel-attribution',  # Existing standalone physical-node harness.
        'alm9-kernel-attribution-condor', 'alm9-kernel-attribution-slurm',
    }
    packages = 'gcc binutils glibc-devel'  # Guest test tools, not RPM dependencies.
    if not worker.run(f'rpm -q {packages}', hide=True, warn=True, timeout=10).ok:
        worker.sudo(f'dnf -y install {packages}', hide=True, timeout=240)
    artifact = json.loads(worker.sudo(f'python3 {PROBE_BUILD} build', hide=True, timeout=60).stdout)
    try:
        assert re.fullmatch(BUILD_ID, artifact['build_id'])
        print(f'flamegraph shared guest ELF: {artifact}', flush=True)
        yield artifact
    finally:
        cleanup = shlex.join(['python3', PROBE_BUILD, 'remove', str(artifact['device']), str(artifact['inode'])])
        worker.sudo(cleanup, hide=True, timeout=10)


class Probe:
    """Commands run inside one persistent ELF, not inside the SSH observer."""

    def __init__(self, worker, workload, job, artifact):
        self.worker = worker
        self.workload = workload
        self.job = job
        self.job_id = job['JobID']
        assert re.fullmatch(r'[1-9][0-9]*', self.job_id)
        self.directory = str(PurePosixPath(workload.evidence_path).with_suffix('.flamegraph'))
        self.prefix = 'fg' + PurePosixPath(workload.evidence_path).parent.name[:8]
        self.sequence = 0
        self.pid = workload.worker['pid']
        # Read the actual ELF and its mapped libc note, independently of the collector.
        self.exe_id, self.libc_id = _worker_json(worker, r'''
import json, os, re, subprocess, sys
from pathlib import Path
p = Path('/proc') / sys.argv[1]
artifact = json.loads(sys.argv[2])
assert os.readlink(p / 'exe') == artifact['path']
exe = (p / 'exe').stat()
assert (exe.st_dev, exe.st_ino) == (artifact['device'], artifact['inode'])
stat = (p / 'stat').read_text().rsplit(') ', 1)[1].split()
assert int(stat[1]) == int(sys.argv[3]) and int(stat[19]) == int(sys.argv[4])
libs = {line.split(maxsplit=5)[5] for line in (p / 'maps').read_text().splitlines()
        if line.endswith('/libc.so.6')}
assert len(libs) == 1, libs

def build_id(path):
    notes = subprocess.check_output(['/usr/bin/readelf', '-n', str(path)], text=True)
    [value] = re.findall(r'Build ID: ([0-9a-f]{40})\b', notes)
    return value

print(json.dumps([build_id(p / 'exe'), build_id(p / 'root' / libs.pop().lstrip('/'))]))
''', self.pid, json.dumps(artifact), workload.parent['pid'], workload.worker['start_ticks'])
        assert self.exe_id == artifact['build_id'] and self.exe_id != self.libc_id
        print(f'flamegraph job={self.job_id} worker={workload.worker} ELF={self.exe_id} libc={self.libc_id}', flush=True)

    def marker(self, phase):
        marker = self.prefix + phase
        assert re.fullmatch(r'[a-z0-9]{1,15}', marker)
        return marker

    def send(self, command):
        self.sequence += 1
        _worker_json(self.worker, '''
import json, os, stat, sys
from pathlib import Path
request = Path(sys.argv[1]) / 'request.fifo'
data = json.dumps({'sequence': int(sys.argv[2]), 'command': sys.argv[3]}).encode()
fd = os.open(request, os.O_WRONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
try:
    assert stat.S_ISFIFO(os.fstat(fd).st_mode) and len(data) <= 512
    assert os.write(fd, data) == len(data)
finally:
    os.close(fd)
print('null')
''', self.directory, self.sequence, command)

    def poll_result(self):
        path = shlex.quote(self.directory + '/reply')
        reply = self.worker.sudo(f'cat {path}', hide=True, warn=True, timeout=5)
        if reply.ok:
            data = json.loads(reply.stdout)
            if data['sequence'] == self.sequence:
                return data
        return None

    def result(self):
        return utils.wait_phase(f'job {self.job_id} ELF command {self.sequence}', self.poll_result, 15)['result']

    def run(self, command):
        self.send(command)
        return self.result()

    def waiting(self, receipt, fifo):
        # The child reports readiness *before* read(). Prove the actual live
        # thread generation is sleeping inside read on exactly the test FIFO.
        actual = _worker_json(self.worker, '''
import json, os, stat, sys
from pathlib import Path
p = Path('/proc') / sys.argv[1]
r = json.loads(sys.argv[2])
fd = p / 'fd' / str(r['fd'])
assert os.readlink(fd) == sys.argv[3] and stat.S_ISFIFO(fd.stat().st_mode)
assert int((p / 'stat').read_text().rsplit(') ', 1)[1].split()[19]) == int(sys.argv[4])
waiters = []
for waiter in r['waiters']:
    task = p / 'task' / str(waiter['tid'])
    before = (task / 'stat').read_text().rsplit(') ', 1)[1].split()
    words = (task / 'syscall').read_text().split()
    after = (task / 'stat').read_text().rsplit(') ', 1)[1].split()
    if (before[0] == after[0] == 'S' and before[19] == after[19]
            and (task / 'comm').read_text().strip() == waiter['comm'] and len(words) >= 2
            and int(words[0], 0) == r['syscall'] and int(words[1], 0) == r['fd']):
        waiters.append([waiter['tid'], int(after[19])])
print(json.dumps(waiters))
''', self.pid, json.dumps(receipt), self.directory + '/' + fifo, self.workload.worker['start_ticks'])
        return actual if len(actual) == len(receipt['waiters']) else None

    def hold(self, prefix, index, fifo, count):
        receipt = self.run(f'hold {prefix} {index}')
        assert len(receipt['waiters']) == count
        assert len({item['tid'] for item in receipt['waiters']}) == count
        assert [item['comm'] for item in receipt['waiters']] == [f'{prefix}{i:02x}' for i in range(count)]
        proof = utils.wait_phase(f'job {self.job_id} live FIFO wait: {fifo}',
                                 lambda: self.waiting(receipt, fifo), 10)
        return receipt, proof

    def pending_wait(self, receipt):
        [waiter] = receipt['waiters']
        command = shlex.join(['python3', '/vagrant/test_jobs/job_flamegraph_pending_probe.py',
                              self.job_id, str(self.pid), str(waiter['tid']), waiter['comm']])
        return json.loads(self.worker.sudo(command, hide=True, timeout=15).stdout)


def _expect_members(api, probe, boot_id):
    expected = {(p['pid'], p['start_ticks'], boot_id) for p in (probe.workload.parent, probe.workload.worker)}

    def current():
        row = utils._checked_json(api.get(f'/joblens/v2/jobs/{probe.job_id}'), 'live exact job')
        assert all(row[key] == value for key, value in probe.workload.identity.items()), row
        actual = {(p['pid'], p['start_ticks'], p['boot_id']) for p in row['pid_identities']}
        if not expected <= actual:
            raise utils.PhaseNotReady(f'job {probe.job_id} missing process generation(s) {expected - actual}')
        return True

    utils.wait_phase('ELF and wrapper on the exact scheduler record', current, 60)


def _wait_selection(api, probe, modes, timeout=30):
    expected = {NEWIO, *modes}

    def current():
        status = utils._checked_json(api.get(f'/joblens/v2/jobs/{probe.job_id}/collection'), 'collection status')
        assert status['JobID'] == probe.job_id and status['JobNativeID'] == probe.workload.native_id
        assert set(status['desired_collectors']) == expected, status
        if set(status['applied_collectors']) != expected or status['draining']:
            raise utils.PhaseNotReady(f'selection still applying: {status}')
        return status

    return utils.wait_phase(f'job {probe.job_id} applied {sorted(expected)}', current, timeout)


def _request_selection(api, probe, modes):
    expected = {NEWIO, *modes}
    result = utils._checked_json(api.put_json(f'/joblens/v2/jobs/{probe.job_id}/collection',
                                            {'collectors': sorted(expected)}), 'collection PUT')
    assert result['status'] == 'accepted', result
    [target] = result['targets']
    assert target['JobID'] == probe.job_id and target['mode'] == 'manual', target
    assert set(target['desired_collectors']) == expected, target


def _select(api, probe, *modes):
    _request_selection(api, probe, modes)
    return _wait_selection(api, probe, modes)


class GraphLog:
    def __init__(self, worker, *probes, streams=None, offset=None):
        self.worker = worker
        self.streams = streams
        self.offset = (utils.sample_offset(worker) if offset is None else offset) if streams is None else 0
        self.probes = {p.job_id: p for p in probes}
        self.rows = []
        self.sample_ids = set()
        self.allowed_markers = {}
        self.one_shot = []

    def marker(self, probe, phase, *modes, count=0):
        prefix = probe.marker(phase)
        markers = [f'{prefix}{i:02x}' for i in range(count)] if count else [prefix]
        for marker in markers:
            assert re.fullmatch(r'[a-z0-9]{1,15}', marker) and marker not in self.allowed_markers
            self.allowed_markers[marker] = (probe.job_id, set(modes))
        return prefix

    def read(self):
        if self.streams is not None:
            for frame in self.streams.read()[len(self.rows):]:
                try:
                    self._append(frame['data'])
                except (AssertionError, KeyError, TypeError, ValueError) as error:
                    pytest.fail(f'invalid HTTP flamegraph output ({error}): {frame}')
            return len(self.rows)
        self.offset, lines = utils.read_filewriter_increment(self.worker, self.offset)
        for line in lines:
            if not line or (line.startswith('NewIOUsageCollector ') and SCHEMA not in line):
                continue  # NewIO plaintext shares this FileWriter.
            try:
                record = json.loads(line)
                self._append(record)
            except (AssertionError, KeyError, TypeError, ValueError) as error:
                pytest.fail(f'invalid flamegraph output ({error}): {line}')
        return len(self.rows)

    def _append(self, record):
        assert record['schema'] == SCHEMA, record
        job_id = record['job_id']
        assert isinstance(job_id, str) and job_id in self.probes, record
        job = self.probes[job_id].job
        assert record['job_native_id'] == job['JobNativeID']
        assert record['cluster_name'] == job['clusterName'] and record['cluster_tag'] == job['clusterTag']
        mode = record['collector']
        assert (record['mode'], record['unit']) == MODES[mode], record
        assert record['coverage_state'] in {'observed', 'valid_zero', 'partial'}, record
        sample_id = record['sample_id']
        assert isinstance(sample_id, str) and sample_id and sample_id not in self.sample_ids, record
        self.sample_ids.add(sample_id)
        timestamp = record['timestamp_unix_ms']
        assert type(timestamp) is int and timestamp > 0, record
        if 'observed_begin_ns' in record or 'observed_end_ns' in record:
            assert {'observed_begin_ns', 'observed_end_ns'} <= record.keys(), record
            assert int(record['observed_begin_ns']) <= int(record['observed_end_ns']), record
        for name in ('pending_full', 'ring_full', 'rate_limited'):
            counter = record['diagnostics'][name]
            assert type(counter) is int and counter >= 0, record
        folded = record['folded']
        assert isinstance(folded, str) and (not folded or folded.endswith('\n')), record
        stacks = []
        for row in folded.split('\n')[:-1]:
            stack, weight = row.rsplit(' ', 1)
            assert re.fullmatch(r'[1-9][0-9]*', weight), row
            comm, *frames = stack.split(';')
            assert re.fullmatch(r'[!-~]+', comm), row
            allowed = self.allowed_markers.get(comm)
            if allowed is not None:
                assert job_id == allowed[0] and mode in allowed[1], f'forbidden stack: {record}'
            for frame in frames:
                kernel = (frame.startswith('k:') and re.fullmatch(r'[!-~]+', frame[2:])
                          and not re.fullmatch(r'(?:0x)?[0-9a-fA-F]{8,}', frame[2:]))
                assert (USER_FRAME.fullmatch(frame) or kernel or
                        frame in {'[user-unresolved]', '[kernel-unresolved]', '[no-stack]'}), row
            stacks.append((comm, frames, int(weight)))
        assert type(record['total_weight']) is int and record['total_weight'] == sum(s[2] for s in stacks), record
        self.rows.append((record, stacks))

    def windows(self, start, probe, mode, marker, *, require_kernel=False):
        ids = {probe.exe_id} if mode == ON else {probe.exe_id, probe.libc_id}
        return [(record['sample_id'], weight) for record, stacks in self.rows[start:]
                if record['job_id'] == probe.job_id and record['collector'] == mode
                for comm, frames, weight in stacks if comm == marker
                and (not require_kernel or any(frame.startswith('k:') for frame in frames))
                and any(match[1] in ids for frame in frames if (match := USER_FRAME.fullmatch(frame)))]

    def observe(self, start, probe, mode, marker, **kwargs):
        self.read()
        return self.windows(start, probe, mode, marker, **kwargs)

    def only(self, first, last, selections):
        assert all(record['collector'] in selections[record['job_id']]
                   for record, _ in self.rows[first:last]), f'unselected mode in graph window {first}:{last}'


def _probe_pair(a, b, a_command, b_command):
    a.send(a_command)
    b.send(b_command)
    return a.result(), b.result()


def _measured_weight(rows, elapsed):
    assert len(rows) == 1, f'one marked wait must produce exactly one weighted stack: {rows}'
    [(sample, weight)] = rows
    assert 160_000_000 <= weight <= elapsed + 50_000_000, (elapsed, rows)
    return sample, weight


def _known_sleep(graph, start, probe, marker):
    timing = probe.run(f'sleep {marker} 1')
    [elapsed] = timing['elapsed_ns']
    assert type(elapsed) is int and elapsed >= 180_000_000, timing
    rows = utils.wait_phase(f'job {probe.job_id} one measured 180ms sleep with resolved user/kernel frames',
                            lambda: graph.observe(start, probe, OFF, marker, require_kernel=True), 30)
    sample, weight = _measured_weight(rows, elapsed)
    graph.one_shot.append((start, probe, marker, elapsed))
    print(f'flamegraph job={probe.job_id} comm={marker} sample={sample} sleep_ns={elapsed} weight={weight}', flush=True)


def _writer_health(worker):
    state = utils.writer_output_status(worker)
    [writer] = [writer for writer in state['writers'] if writer['name'] == 'file_writer']
    fields = ('rejected_full', 'rejected_too_large', 'rejected_closed', 'rejected_invalid',
              'rejected_failed', 'flush_errors')
    return state['process_run_id'], tuple(writer[field] for field in fields)


def _verify_flamegraph_streams(api, worker, streams, graph, a, b):
    stream_graph = GraphLog(worker, a, b, streams=streams)
    stream_graph.allowed_markers = graph.allowed_markers
    # Preserve B's durable OFF-only check first, then exercise both ON
    # subscriptions with simultaneous, independently marked spin workloads.
    _select(api, b, ON, OFF)
    a_spin, b_spin = (graph.marker(probe, 'str', ON, OFF) for probe in (a, b))
    clock = "python3 -c 'import time; print(time.monotonic_ns())'"
    before = int(worker.run(clock, hide=True, timeout=10).stdout)
    _probe_pair(a, b, f'spin {a_spin}', f'spin {b_spin}')
    after = int(worker.run(clock, hide=True, timeout=10).stdout)

    def delivered():
        stream_graph.read()  # Validate every folded stack against the marker's exact job and mode.
        times = {frame['data']['sample_id']: (int(frame['observed_begin_ns']), int(frame['observed_end_ns']))
                 for frame in streams.frames}
        pending = []
        for probe, marker in ((a, a_spin), (b, b_spin)):
            if not any(times[sample][0] <= after and before <= times[sample][1]
                       for sample, _ in stream_graph.windows(0, probe, ON, marker)):
                pending.append((probe.job_id, ON, marker))
        for _, probe, marker, elapsed in graph.one_shot:
            rows = stream_graph.windows(0, probe, OFF, marker, require_kernel=True)
            if not rows:
                pending.append((probe.job_id, OFF, marker))
                continue
            sample, weight = _measured_weight(rows, elapsed)
            begin, end = times[sample]
            assert end - begin >= weight, f'OFF observation bounds omit blocked time for {marker}'
        if pending:
            raise utils.PhaseNotReady(f'waiting for fresh marked stacks: {pending}')
        return True

    utils.wait_phase('fresh ON and measured OFF stacks from both HTTP stream targets', delivered, 30)
    streams.close()
    delivered()
    for probe in (a, b):
        _wait_selection(api, probe, (ON, OFF))  # Closing HTTP does not stop collection.
    print(f'HTTP v1 flamegraphs: verified ON/OFF stacks for jobs {a.job_id}, {b.job_id}; streams reclaimed', flush=True)


@pytest.mark.parametrize('scheduler', ['condor', 'slurm'])
def test_job_cpu_flamegraphs(scheduler, flamegraph_elf, gate_workloads, controller, worker, joblens_api, request):
    script = '/vagrant/test_jobs/job_flamegraph_gate_workload.py'
    workloads = [gate_workloads(scheduler, duration=600, workload_script=script,
                                slurm_oversubscribe=scheduler == 'slurm') for _ in range(2)]
    api = joblens_api
    a, b = [Probe(worker, workload, utils.wait_gate_job(api, workload), flamegraph_elf) for workload in workloads]
    assert a.job_id != b.job_id and a.prefix != b.prefix
    assert len({p['pid'] for w in workloads for p in (w.parent, w.worker)}) == 4
    boot_id = worker.run('cat /proc/sys/kernel/random/boot_id', hide=True, timeout=10).stdout.strip()
    assert re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', boot_id)
    for probe in (a, b):
        _expect_members(api, probe, boot_id)
        status = _wait_selection(api, probe, ())
        assert status['mode'] == 'auto', status
    utils.wait_writer_idle(worker)
    health = _writer_health(worker)
    graph = GraphLog(worker, a, b)
    streams = start_profile_streams(worker, [(p.job_id, mode) for p in (a, b) for mode in MODES], request.addfinalizer)
    for probe in (a, b):
        assert _wait_selection(api, probe, ())['mode'] == 'auto'

    # A is ON-only and actively blocks as well as spins; B is unselected and
    # runs the same requests. None of B's phase markers may ever appear.
    _select(api, a, ON)
    a_on = graph.marker(a, 'on', ON)
    b_spin = graph.marker(b, 'nos')
    a_block = graph.marker(a, 'nob', ON)
    b_block = graph.marker(b, 'nob')
    _probe_pair(a, b, f'spin {a_on}', f'spin {b_spin}')
    _probe_pair(a, b, f'sleep {a_block} 1', f'sleep {b_block} 1')
    a_edge = graph.marker(a, 'edge', ON)
    a.run(f'spin {a_edge}')
    utils.wait_phase('post-negative ON sample', lambda: graph.observe(0, a, ON, a_edge), 30)
    assert graph.windows(0, a, ON, a_on), 'no initial A ELF spin sample'
    utils.wait_writer_idle(worker)
    edge = graph.read()
    graph.only(0, edge, {a.job_id: {ON}, b.job_id: set()})

    # A runs both modes; B is OFF-only but still spins. Verify distinct ON
    # stacks and exact one-shot OFF weights before inducing map pressure.
    _select(api, a, ON, OFF)
    _select(api, b, OFF)
    a_current = graph.marker(a, 'both', ON, OFF)
    b_offspin = graph.marker(b, 'spin', OFF)
    _probe_pair(a, b, f'spin {a_current}', f'spin {b_offspin}')
    a_sleep = graph.marker(a, 'aslp', ON, OFF)
    b_sleep = graph.marker(b, 'bslp', OFF)
    _known_sleep(graph, edge, a, a_sleep)
    _known_sleep(graph, edge, b, b_sleep)
    assert graph.windows(edge, a, ON, a_current), 'no A ELF spin sample while both modes enabled'
    graph.only(edge, len(graph.rows), {a.job_id: {ON, OFF}, b.job_id: {OFF}})
    _verify_flamegraph_streams(api, worker, streams, graph, a, b)

    # Establish that this exact FIFO read site produces a valid OFF stack
    # before provoking an old-cookie wait at the same call site.
    warm = graph.marker(a, 'w', ON, OFF, count=1)
    a.hold(warm, 0, 'warm.fifo', 1)
    a.run('release fifo 0')
    utils.wait_phase('ELF/libc FIFO wait baseline', lambda: graph.observe(edge, a, OFF, warm + '00'), 30)
    # Ramp without temporary B waits holding any slots. B is then attached
    # once, and keeps that same binding from observed loss through recovery.
    _select(api, b)
    old = graph.marker(a, 'old', ON, count=1)
    old_receipt, old_wait = a.hold(old, 1, 'old.fifo', 1)
    utils.wait_writer_idle(worker)
    pressure_start = graph.read()
    pressure = graph.marker(a, 'p', ON, count=PRESSURE_THREADS)
    pressure_receipt, pressure_wait = a.hold(pressure, 2, 'pressure.fifo', PRESSURE_THREADS)
    before = _select(api, b, OFF)

    # A never receives a release while B attempts blocking under pressure.
    # With the same B binding throughout, pressure and recovery are not a
    # side effect of reinitializing either the map or the B collector.
    saturated = graph.marker(b, 'full', OFF)
    pressured_sleep = b.run(f'sleep {saturated} 12')['elapsed_ns']
    assert len(pressured_sleep) == 12 and min(pressured_sleep) >= 180_000_000

    def pending_loss():
        graph.read()
        delta = sum(record['diagnostics']['pending_full'] for record, _ in graph.rows[pressure_start:]
                    if record['job_id'] == b.job_id and record['collector'] == OFF)
        return delta or None

    loss = utils.wait_phase('B reports pending-full under A FIFO pressure', pending_loss, 15)
    assert a.waiting(old_receipt, 'old.fifo') == old_wait
    assert a.waiting(pressure_receipt, 'pressure.fifo') == pressure_wait
    # A live FIFO reader alone would also pass if admission or throttling
    # had dropped it. Witness the exact unfinished A interval before revoke.
    old_pending = a.pending_wait(old_receipt)
    assert a.waiting(old_receipt, 'old.fifo') == old_wait
    print(f'flamegraph pending old OFF wait: {old_pending}', flush=True)
    recovery = graph.marker(b, 'rec', OFF)
    with utils.phase_deadline('B progress within 30s of A revoke, before A wakes', 30):
        _request_selection(api, a, ())
        _wait_selection(api, a, (), 20)
        utils.wait_writer_idle(worker)
        recover_start = graph.read()
        # A few independently initiated sleeps allow the bounded cleanup
        # sweep to run. They do not contribute to the one-shot duration check.
        command = f'sleep {recovery} 12'
        b.send(command)

        def fresh_b_stack():
            found = graph.observe(recover_start, b, OFF, recovery)
            if not found and b.poll_result() is not None:
                b.send(command)
            return found

        recovered = utils.wait_phase('B rebuilt its own OFF stack', fresh_b_stack, 30)
        assert a.waiting(old_receipt, 'old.fifo') == old_wait
        assert a.waiting(pressure_receipt, 'pressure.fifo') == pressure_wait
    b.result()  # Finish the last train before issuing another command to B.
    after = _wait_selection(api, b, (OFF,))
    assert before['applied_attach_token'] == after['applied_attach_token'] != 0
    print(f'flamegraph pressure job={b.job_id} pending_full delta={loss}; recovered={recovered} '
          f'while old and pressure waiters job={a.job_id} remained in FIFO read', flush=True)

    # A fresh B snapshot must no longer replay the earlier pending-full delta.
    b_clean = graph.marker(b, 'clr', OFF)
    clean_start = graph.read()
    _known_sleep(graph, clean_start, b, b_clean)
    clean_ids = {sample for sample, _ in graph.windows(clean_start, b, OFF, b_clean)}
    assert all(record['diagnostics']['pending_full'] == 0 for record, _ in graph.rows[clean_start:]
               if record['sample_id'] in clean_ids), 'pending-full counter did not clear after recovery'

    utils.wait_writer_idle(worker)
    reattach_start = graph.read()
    graph.only(recover_start, reattach_start, {a.job_id: set(), b.job_id: {OFF}})
    # Reattach only OFF: a legitimate new ON sample of a woken worker must
    # not be confused with the old OFF wait we are disproving.
    _select(api, a, OFF)
    _expect_members(api, a, boot_id)
    # Applied is not proof that the periodic callback has armed the kernel
    # membership. Prime with a different marker; never retry the one-shot.
    a_prime = graph.marker(a, 'prime', OFF)
    a.run(f'sleep {a_prime} 12')
    utils.wait_phase('reattached A kernel membership active',
                     lambda: graph.observe(reattach_start, a, OFF, a_prime), 30)
    a_armed = graph.marker(a, 'arm', OFF)
    _known_sleep(graph, graph.read(), a, a_armed)
    assert a.waiting(old_receipt, 'old.fifo') == old_wait
    assert a.waiting(pressure_receipt, 'pressure.fifo') == pressure_wait
    a.run('release fifo 1')
    a_fresh = graph.marker(a, 'new', OFF)
    b_fresh = graph.marker(b, 'new', OFF)
    _known_sleep(graph, reattach_start, a, a_fresh)
    _known_sleep(graph, reattach_start, b, b_fresh)
    assert a.waiting(pressure_receipt, 'pressure.fifo') == pressure_wait
    a.run('release fifo 2')

    # Put a causal output barrier after old-wait release; the cursor never
    # discarded earlier rows, so both A->B leakage and stale A output fail.
    for probe in (a, b):
        _select(api, probe)
    utils.wait_writer_idle(worker)
    graph.read()
    graph.only(reattach_start, len(graph.rows), {a.job_id: {OFF}, b.job_id: {OFF}})
    for start, probe, marker, elapsed in graph.one_shot:
        _measured_weight(graph.windows(start, probe, OFF, marker), elapsed)
    assert _writer_health(worker) == health, 'writer rejected, lost output, or restarted'
    for probe in (a, b):
        utils.release_gate_workload(worker, probe.workload)
    for probe in (a, b):
        utils.wait_phase('owned workload successful scheduler exit',
                         lambda: utils.verify_natural_completion(controller, worker, probe.workload), 60)


@pytest.mark.parametrize('scheduler,mode', [(s, m) for s in ('condor', 'slurm') for m in MODES],
                         ids=['condor-oncpu', 'condor-offcpu', 'slurm-oncpu', 'slurm-offcpu'])
def test_flamegraph_lifecycle_without_stream(scheduler, mode, flamegraph_elf, gate_workloads, controller,
                                            worker, joblens_api):
    api = joblens_api
    run_id = assert_no_profile_readers(worker)
    script = '/vagrant/test_jobs/job_flamegraph_gate_workload.py'
    jobs = [gate_workloads(scheduler, duration=600, workload_script=script,
                           slurm_oversubscribe=scheduler == 'slurm') for _ in range(2)]
    a, b = [Probe(worker, job, utils.wait_gate_job(api, job), flamegraph_elf) for job in jobs]
    assert a.job_id != b.job_id and a.prefix != b.prefix
    if scheduler == 'condor':
        assert jobs[0].slot and jobs[0].slot != jobs[1].slot
    boot_id = worker.run('cat /proc/sys/kernel/random/boot_id', hide=True, timeout=10).stdout.strip()
    for probe in (a, b):
        _expect_members(api, probe, boot_id)
        assert _wait_selection(api, probe, ())['mode'] == 'auto'
    execution = verified_execution(api, a.job_id)
    assert_pilot_rejects_preset(api, a.job_id, execution, mode)
    utils.wait_writer_idle(worker)
    health = _writer_health(worker)
    offset = utils.sample_offset(worker)
    graph = GraphLog(worker, a, b, offset=offset)
    assert graph.read() == 0, 'flamegraph data before selection'
    first = select_profile(api, a.job_id, (mode,))
    control = select_profile(api, b.job_id, (mode,))

    def prime(probe, name):
        marker = graph.marker(probe, name, mode)
        edge = graph.read()
        probe.run(f'spin {marker}' if mode == ON else f'sleep {marker} 8')
        utils.wait_phase('actual kernel sampling, not only applied selection',
                         lambda: graph.observe(edge, probe, mode, marker), 25)

    def measured(probe, name):
        marker = graph.marker(probe, name, mode)
        edge = graph.read()
        if mode == ON:
            probe.run(f'spin {marker}')
            utils.wait_phase(f'on-CPU ELF samples for {marker}',
                             lambda: graph.observe(edge, probe, mode, marker), 25)
        else:
            _known_sleep(graph, edge, probe, marker)
        return marker

    prime(a, 'p1')
    old_marker = measured(a, 'r1')
    wait_prefix = graph.marker(a, 'old', count=1) if mode == OFF else None
    if wait_prefix:
        # Confirm an old pre-detach interval in the real kernel. Its completion
        # after reattach must not be admitted as a new off-CPU wait.
        old_wait, waiters = a.hold(wait_prefix, 1, 'old.fifo', 1)
        pending = a.pending_wait(old_wait)
        assert pending['comm'] == wait_prefix + '00' and a.waiting(old_wait, 'old.fifo') == waiters

    select_profile(api, a.job_id, ())
    utils.wait_writer_idle(worker)
    quiet_edge = graph.read()
    stopped = graph.marker(a, 'gap')
    a.run(f'spin {stopped}' if mode == ON else f'sleep {stopped} 1')
    measured(b, 'live')  # The other job remains bound to the same shared instance.
    utils.wait_writer_idle(worker)
    resume_edge = graph.read()
    graph.only(quiet_edge, resume_edge, {a.job_id: set(), b.job_id: {mode}})
    assert verified_execution(api, a.job_id) == execution
    second = select_profile(api, a.job_id, (mode,))
    assert second['applied_attach_token'] > first['applied_attach_token']
    prime(a, 'p2')
    if wait_prefix:
        assert a.waiting(old_wait, 'old.fifo') == waiters
        a.run('release fifo 1')
    new_markers = [measured(a, phase) for phase in ('r2a', 'r2b')]
    assert_no_profile_readers(worker, run_id)
    neighbour = utils._checked_json(api.get(f'/joblens/v2/jobs/{b.job_id}/collection'), 'uninterrupted neighbour')
    assert neighbour['applied_collectors'] == [mode] and neighbour['applied_attach_token'] == control['applied_attach_token']
    assert verified_execution(api, a.job_id) == execution

    for job in jobs:
        utils.release_gate_workload(worker, job)
    for probe in (a, b):
        utils.wait_phase('successful scheduler exit with flamegraph selected', lambda: utils.verify_natural_completion(
            controller, worker, probe.workload), 60)
        wait_for_retired_execution(api, probe.job_id)
    utils.wait_writer_idle(worker)
    assert_no_profile_readers(worker, run_id)
    assert _writer_health(worker) == health, 'writer restarted or rejected profiler output'

    # Read back from disk with an independent cursor, after the execution is
    # retired. Attach tokens fence control; phase markers fence actual data.
    final = GraphLog(worker, a, b, offset=offset)
    final.allowed_markers = graph.allowed_markers
    final.read()
    final.only(quiet_edge, resume_edge, {a.job_id: set(), b.job_id: {mode}})
    assert final.windows(0, a, mode, old_marker) and not final.windows(resume_edge, a, mode, old_marker)
    for marker in new_markers:
        assert final.windows(resume_edge, a, mode, marker)
        assert not any(comm == marker for _, stacks in final.rows[:resume_edge] for comm, _, _ in stacks)
    for start, probe, marker, elapsed in graph.one_shot:
        _measured_weight(final.windows(start, probe, OFF, marker, require_kernel=True), elapsed)
    assert final.rows[:len(graph.rows)] == graph.rows, 'already published records changed'
    print(json.dumps({'check': 'profiler_lifecycle_filewriter', 'scheduler': scheduler,
                      'native': a.workload.native_id, 'neighbour_native': b.workload.native_id,
                      'collector': mode, 'job_id': a.job_id, 'attach_tokens': [first['applied_attach_token'],
                                                                              second['applied_attach_token']],
                      'reopened_after_exit': True, 'no_stream': True, 'old_wait_filtered': bool(wait_prefix),
                      'marked_weights': {marker: sum(value for _, value in final.windows(0, a, mode, marker))
                                         for marker in [old_marker, *new_markers]}, 'unit': MODES[mode][1]}), flush=True)
