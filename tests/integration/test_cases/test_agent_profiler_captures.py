"""Agent node capture, from real BPF input through the authenticated HTTP log."""
import json
import uuid
from contextlib import ExitStack

import pytest
from capture_cases import CaptureCase, validate_records
import utils
from profile_lifecycle import assert_no_profile_readers, verified_execution, wait_for_retired_execution
from test_cases.test_job_flamegraph_flow import Probe, _expect_members, flamegraph_elf  # noqa: F401
from test_cases.test_point_capture_flow import CAPTURES, _count, _find, _finish_job, _live_job, _ok, _receipt
from test_cases.test_point_capture_follow import _FollowReader
from test_cases.test_profile_collectors import (
    _alive, _core_resources, _identity, _json_file, _root, _start_neighbour,
    _worker_now_ns, _submit, _pair, Workload, WORKLOAD,
)

CASES = [CaptureCase(**case) for case in utils.CAPTURE_CASES]
LIMIT_NS = 1_000_000_000


def _paged(api, cid):
    records = []
    while True:
        page = _ok(api.get(f'{CAPTURES}/{cid}/records', params={'after_seq': len(records)}))
        assert page['capture']['id'] == cid
        assert 0 <= len(page['records']) <= 8
        for row in page['records']:
            assert row['capture_id'] == cid and row['seq'] == str(len(records) + 1)
            records.append(row)
        if not page['more']:
            assert int(page['capture']['last_seq']) == len(records) <= 64
            return records
        assert page['records']


def _selection(api, path):
    row = utils._checked_json(api.get(path + '/collection'), 'selection')
    return tuple(row[k] for k in ('mode', 'desired_collectors', 'applied_collectors', 'applied_attach_token'))


def _arm(api, path, execution, preset, cleanup, *, duration=60000, status=200):
    body = {'JobID': path.rsplit('/', 1)[1], 'execution_id': execution, 'preset': preset,
            'duration_ms': duration, 'request_id': uuid.uuid4().hex}
    response = api.post_json(CAPTURES, body)
    assert response.status_code == status, (
        f"could not start configured preset {preset!r}; check the deployed Core registration and "
        f"point_capture.presets entry: HTTP {response.status_code} {response.text}")
    row = _ok(response, status)['capture']
    cid = row['id']
    cleanup.callback(api.delete, f'{CAPTURES}/{cid}')
    assert row['preset'] == preset
    assert _ok(api.post_json(CAPTURES, body), status)['capture']['id'] == cid
    ready = utils.wait_phase(f'{preset} kernel armed', lambda: _find(api, cid, 'running'), 10)
    first, latest, expiry = [int(ready[k]) for k in ('begin_earliest_ns', 'begin_latest_ns', 'deadline_ns')]
    assert 0 < first <= latest < expiry and expiry - first == duration * 1_000_000
    return cid


def _stacks(row):
    stacks = []
    for line in row['folded'].splitlines():
        stack, value = line.rsplit(' ', 1)
        assert int(value) > 0
        stacks.append((stack.split(';')[0], stack, int(value)))
    assert stacks and sum(v for _, _, v in stacks) == row['total_weight']
    return stacks


def _validate_rows(rows, cid, job_id, case, receipt):
    validate_records(rows, case, cid, job_id, receipt)
    for row in rows:
        if case.preset in ('on-cpu', 'off-cpu'):
            assert (row['mode'], row['unit']) == (('oncpu', 'samples') if case.preset == 'on-cpu' else ('offcpu', 'nanoseconds'))
            _stacks(row)
        elif case.preset in ('span-wall', 'file-io'):
            assert row['begin_ns'] == row['observed_begin_ns'] and row['end_ns'] == row['observed_end_ns']


def _span_inside(worker, workload):
    marker = utils.wait_phase('span active', lambda: _json_file(worker, f'{workload.directory}/active.{workload.seq}.json'), 10)
    assert marker['pid'] == workload.ready['pid']
    return int(marker['inside_ns'])


def _span_pair(worker, *workloads, cross=False):
    for target in workloads:
        target.command('span')
    inside = max(_span_inside(worker, target) for target in workloads)
    if cross:
        utils.wait_phase('span kept open beyond two capture bank periods',
                         lambda: _worker_now_ns(worker) >= inside + 2 * LIMIT_NS, 8)
    for workload in workloads:
        workload.release_span()
    return [target.ack('span') for target in workloads]


def _io_pair(*workloads):
    for target in workloads:
        target.command('io')
    result = [target.ack('io') for target in workloads]
    assert all(row['append_contents'] == 'ABCZ' and len(row['calls']) == 7 for row in result)
    return result


def _match_truth(rows, kind, truth):
    if kind == 'span-wall':
        fits = [row for row in rows if int(truth['span_begin_ns']) <= int(row['begin_ns']) <=
                int(row['end_ns']) <= int(truth['span_end_ns'])]
        if not fits:
            raise utils.PhaseNotReady(f'waiting for completed span: {truth}')
        assert len(fits) == 1, (truth, fits)
        [row] = fits
        assert int(row['elapsed_ns']) == int(row['end_ns']) - int(row['begin_ns']) > 0
        assert row['pairing'] == 'strict' and row['target']['name'] == 'profile_span_point'
        return fits
    fits = []
    for call in truth['calls']:
        pair = [row for row in rows if int(call['begin_ns']) <= int(row['begin_ns']) <=
                int(row['end_ns']) <= int(call['end_ns'])]
        if not pair:
            continue  # Other calls already present in this poll must still be validated.
        assert len(pair) == 1, (call, pair)
        [row] = pair
        assert (row['op'], row['fd'], int(row['ret']), row['errno']) == (call['op'], call['fd'], call['ret'], call['errno'])
        assert (int(row['requested_offset']), int(row['requested_bytes'])) == (call['requested_offset'], call['requested_bytes'])
        assert row['identity_quality'] == 'fd_only'
        fits.append(row)
    assert len({row['call_id'] for row in fits}) == len(fits)
    if len(fits) < len(truth['calls']):
        raise utils.PhaseNotReady(f"matched {len(fits)} of {len(truth['calls'])} calls")
    assert len(fits) == 7
    return fits


def _attach_flow(api, worker, spool, cid, job_id, case, work, assert_data, partial_stop=None):
    def snapshot(truth, after=0):
        rows = _paged(api, cid)[after:]
        return rows if assert_data(rows, truth) else None

    # Start collecting with no reader; only then begin the first replay.
    truth0 = work(0)
    backlog = utils.wait_phase('positive backlog before a reader exists', lambda: snapshot(truth0), 10)
    with _FollowReader(worker, spool, cid) as reader:
        utils.wait_phase('read initial backlog', lambda: reader.replay_snapshot(backlog), 10)
        assert reader.meta['preset'] == case.preset and reader.meta['JobID'] == job_id
        assert reader.meta['phase'] == 'running' and assert_data(reader.records, truth0)
        old_high = int(reader.meta['last_seq'])
        truth1 = work(1)
        utils.wait_phase('same HTTP connection receives newly produced data', lambda: assert_data(
            [row for row in reader.read() if int(row['seq']) > old_high], truth1), 10)
        assert reader.ended is None
    cursor = len(reader.records)
    assert cursor > 0 and _receipt(api, cid)['phase'] == 'running', 'disconnect stopped the capture'
    truth2 = work(2)
    offline = utils.wait_phase('work captured with no HTTP reader', lambda: snapshot(truth2, cursor), 10)
    with _FollowReader(worker, spool, cid, after=cursor) as next_reader:
        utils.wait_phase('resume from last fully processed sequence', lambda: next_reader.replay_snapshot(offline), 10)
        assert assert_data(next_reader.records, truth2)
        if partial_stop:
            partial_stop()
        stop = _ok(api.delete(f'{CAPTURES}/{cid}'))['capture']
        assert stop['phase'] in ('stopping', 'ended') and stop['reason'] == 'stopped'
        def end_frame():
            next_reader.read()
            return next_reader.ended

        end = utils.wait_phase('explicit end follows all completed records', end_frame, 12)
        assert end == _receipt(api, cid) and end['released'] and end['stop_bound_ns'] == stop['stop_bound_ns']
        assert type(end['tail_complete']) is bool and end['coverage_state'] in ('observed', 'partial')
        if partial_stop:
            assert end['coverage_state'] == 'partial' and not end['tail_complete']
        all_rows = _paged(api, cid)
        assert all_rows == reader.records + next_reader.records
        _validate_rows(all_rows, cid, job_id, case, end)
        for truth in (truth0, truth1, truth2):
            assert assert_data(all_rows, truth)
    return cursor, end, all_rows


def _after_exit(api, worker, spool, cid, expected):
    with _FollowReader(worker, spool, cid) as replay:
        def ended():
            replay.read()
            return replay.ended
        end = utils.wait_phase('fresh reader replays stopped capture after scheduler exit', ended, 12)
        assert replay.records == expected and end['released'] and replay.records == _paged(api, cid)


def _protected_scope(worker, request):
    path = f'/var/lib/joblens-gate/agent-{uuid.uuid4().hex}'
    _root(worker, f'install -d -m 0700 {path}')
    request.addfinalizer(lambda: _root(worker, f'rm -rf -- {path}; test ! -e {path}'))
    return path


@pytest.mark.parametrize('case', CASES, ids=[case.id for case in CASES])
def test_agent_profiler_capture(case, controller, worker, joblens_api, integration_root, tmp_path, request):
    api = joblens_api
    tracker = assert_no_profile_readers(worker)
    spool = _protected_scope(worker, request)
    if case.preset in ('on-cpu', 'off-cpu'):
        _test_flame(case, controller, worker, api, spool, request.getfixturevalue('flamegraph_elf'), request)
    else:
        windowed = case.preset in ('span-wall', 'file-io')
        with _live_job(case.scheduler, controller, worker, api, integration_root, tmp_path,
                       slurm_oversubscribe=windowed and case.scheduler == 'slurm') as live:
            if windowed:
                _test_windowed(live, case, controller, worker, api, spool)
            else:
                _test_record_contract(live, case, controller, worker, api, spool)
    assert_no_profile_readers(worker, tracker)


def _test_record_contract(live, case, controller, worker, api, spool):
    target, job, member, path, base, cleanup = live
    before = _selection(api, path)
    offset = utils.sample_offset(worker)
    # The original point pilot returns HTTP 202. All other captures use HTTP 200.
    cid = _arm(api, path, base['execution_id'], case.preset, cleanup,
               status=202 if case.preset == 'point-getrusage' else 200)
    truth = target.run('syscalls')
    assert truth['calls'] == 200
    if case.preset != 'point-getrusage':
        # Exercise common inputs without assuming a producer, stack format or CPU mode.
        target.run('function')
        _span_pair(worker, target)
        _io_pair(target)
    _ok(api.delete(f'{CAPTURES}/{cid}'))
    end = utils.wait_phase(f'{case.preset} stopped', lambda: _find(api, cid, 'ended'), 12)
    assert end['reason'] == 'stopped' and end['released'], end
    rows = _paged(api, cid)
    validate_records(rows, case, cid, base['JobID'], end)
    if case.preset == 'point-getrusage':
        assert end['tail_complete'] and _count(rows, member) == truth['calls'], rows
        assert all(row['target'] == {'kind': 'syscall', 'name': 'getrusage'} for row in rows)
    assert _selection(api, path) == before
    _finish_job(controller, worker, api, target, job, path)
    _after_exit(api, worker, spool, cid, rows)
    _assert_no_durable_capture(worker, offset)


def _test_windowed(live, case, controller, worker, api, spool):
    scheduler, preset = case.scheduler, case.preset
    target, job, member, path, base, cleanup = live
    execution, job_id = base['execution_id'], base['JobID']
    parent = target.directory.rsplit('/', 1)[0]
    neighbour = Workload(worker, parent + '/neighbour', 'neighbour')
    _root(worker, f'install -d -m 1777 {neighbour.directory}')
    foreign = _start_neighbour(worker, f'{parent}/{WORKLOAD}', neighbour, target.ready, cleanup)
    assert target.ready['uid'] == foreign['uid'] and target.ready['pid'] != foreign['pid']
    other = Workload(worker, parent + '/other', 'target')
    _root(worker, f'install -d -m 1777 {other.directory}')
    token = uuid.uuid4().hex
    other_native = _submit(controller, f'/tmp/joblens-capture-{token}', f'{parent}/{WORKLOAD}', other, scheduler,
                           cleanup, slurm_oversubscribe=scheduler == 'slurm')
    other_job = utils.wait_phase('simultaneous second scheduler execution', lambda: _pair(
        controller, worker, scheduler, other_native, other), 90)
    assert other.ready['uid'] == target.ready['uid']
    if scheduler == 'condor':
        assert other_job.slot != job.slot
    other_id = utils.wait_gate_job(api, other_job)['JobID']
    other_path = f'/joblens/v2/jobs/{other_id}'
    other_execution = verified_execution(api, other_id)
    assert other_execution != execution
    # A different scheduled execution must never be admitted with A's execution ID.
    wrong = _ok_scope_negative(api, other_id, preset, execution)
    assert wrong == 'execution_mismatch'
    before = _selection(api, path)
    core, baseline_fds = _core_resources(worker, verify_candidate=True)
    offset = utils.sample_offset(worker)
    other_id_of_capture = _arm(api, other_path, other_execution, preset, cleanup)
    first = _arm(api, path, execution, preset, cleanup)
    assert _core_resources(worker)[1] - baseline_fds, 'no private BPF resources after arming'

    def match(rows, truth):
        assert all((row['member']['tgid'], int(row['member']['start_ticks'])) == member for row in rows)
        return _match_truth(rows, preset, truth)

    comparison = []
    def work(index):
        workloads = (target, neighbour, other) if index < 4 else (target, neighbour)
        if preset == 'span-wall':
            current = _span_pair(worker, *workloads, cross=(index == 0))
        else:
            current = _io_pair(*workloads)
        if index < 4: comparison.append(current[2])
        return current[0]

    pending = None
    def open_span():
        nonlocal pending
        target.command('span')
        pending = _span_inside(worker, target)

    cursor, end, rows = _attach_flow(api, worker, spool, first, job_id, case, work, match,
                                     partial_stop=open_span if preset == 'span-wall' else None)
    assert len(rows) == (3 if preset == 'span-wall' else 21), rows
    if preset == 'file-io':
        assert cursor >= 14, 'the first reader must have advanced beyond one RPC page'
        assert end['coverage_state'] == 'observed' and end['tail_complete'], end
    if pending is not None:
        target.release_span()
        target.ack('span')
    work(3)  # Real workload after stop, before opening any new capture.
    assert _paged(api, first) == rows and _receipt(api, first) == end
    def neighbour_complete():
        out = _paged(api, other_id_of_capture)
        assert all((row['member']['tgid'], int(row['member']['start_ticks'])) ==
                   (other_job.worker['pid'], other_job.worker['start_ticks']) for row in out)
        expected = 4 if preset == 'span-wall' else 28
        if len(out) < expected:
            raise utils.PhaseNotReady(f'{len(out)} of {expected} records')
        assert len(out) == expected, out
        assert len([row for truth in comparison for row in _match_truth(out, preset, truth)]) == len(out)
        return out
    other_rows = utils.wait_phase('second capture receives only its own four workloads, even after A stopped',
                                  neighbour_complete, 10)
    _ok(api.delete(f'{CAPTURES}/{other_id_of_capture}'))
    other_end = utils.wait_phase('second job capture releases its probe', lambda: _find(api, other_id_of_capture, 'ended'), 10)
    assert other_end['released'] and _paged(api, other_id_of_capture) == other_rows
    _validate_rows(other_rows, other_id_of_capture, other_id, case, other_end)
    assert _selection(api, path) == before and verified_execution(api, job_id) == execution
    current, fds = _core_resources(worker)
    assert current == core and fds <= baseline_fds, fds - baseline_fds

    # New capture on the same execution; the old receipt and old idempotent
    # stop remain harmless. Exercise autonomous deadline on the second capture.
    second = _arm(api, path, execution, preset, cleanup, duration=7000)
    assert second != first
    assert _ok(api.delete(f'{CAPTURES}/{first}'))['capture'] == end
    fresh = work(4)
    utils.wait_phase('fresh generation reports its own observations', lambda: match(_paged(api, second), fresh), 10)
    ended = utils.wait_phase('new capture sealed at its kernel deadline', lambda: _find(api, second, 'ended'), 12)
    assert ended['reason'] == 'deadline' and ended['stop_bound_ns'] == ended['deadline_ns'] and ended['released'], ended
    final = _paged(api, second)
    assert len(final) == (1 if preset == 'span-wall' else 7)
    assert match(final, fresh) == final
    _validate_rows(final, second, job_id, case, ended)
    assert _paged(api, first) == rows and _selection(api, path) == before
    target.run('finish')
    other.run('finish')
    neighbour.run('finish')
    utils.wait_phase('target scheduler exit', lambda: utils.verify_natural_completion(controller, worker, job), 45)
    utils.wait_phase('outside neighbour exited', lambda: not _alive(worker, _identity(foreign)), 15)
    wait_for_retired_execution(api, job_id)
    utils.wait_phase('other scheduler exit', lambda: utils.verify_natural_completion(controller, worker, other_job), 45)
    wait_for_retired_execution(api, other_id)
    _after_exit(api, worker, spool, first, rows)
    _assert_no_durable_capture(worker, offset)
    _report(scheduler, job.native_id, other_native, preset, first, second, cursor, end, len(rows), len(final))


def _ok_scope_negative(api, job_id, preset, wrong_execution):
    response = api.post_json(CAPTURES, {'JobID': str(job_id), 'execution_id': wrong_execution, 'preset': preset,
                                       'duration_ms': 1000, 'request_id': uuid.uuid4().hex})
    assert response.status_code == 409, response.text
    return response.json()['code']


def _assert_no_durable_capture(worker, offset):
    utils.wait_writer_idle(worker)
    _, lines = utils.read_filewriter_increment(worker, offset)
    for line in lines:
        if line.startswith('{'):
            assert json.loads(line).get('schema') not in {case.schema for case in CASES}, line


def _test_flame(case, controller, worker, api, spool, artifact, request):
    scheduler, preset = case.scheduler, case.preset
    gate_workloads = request.getfixturevalue('gate_workloads')
    jobs = [gate_workloads(scheduler, duration=600, workload_script='/vagrant/test_jobs/job_flamegraph_gate_workload.py',
                           slurm_oversubscribe=scheduler == 'slurm') for _ in range(2)]
    a, b = [Probe(worker, w, utils.wait_gate_job(api, w), artifact) for w in jobs]
    assert a.job_id != b.job_id and a.prefix != b.prefix
    if scheduler == 'condor':
        assert jobs[0].slot != jobs[1].slot
    for p in (a, b):
        _expect_members(api, p, worker.run('cat /proc/sys/kernel/random/boot_id', hide=True, timeout=10).stdout.strip())
    path = f'/joblens/v2/jobs/{a.job_id}'
    execution = verified_execution(api, a.job_id)
    assert execution != verified_execution(api, b.job_id)
    wrong = {'JobID': b.job_id, 'execution_id': execution, 'preset': preset, 'duration_ms': 1000, 'request_id': uuid.uuid4().hex}
    refused = api.post_json(CAPTURES, wrong)
    assert refused.status_code == 409 and refused.json()['code'] == 'execution_mismatch', refused.text
    before = _selection(api, path)
    core, fds0 = _core_resources(worker, verify_candidate=True)
    offset = utils.sample_offset(worker)
    on = preset == 'on-cpu'
    foreign_markers = {b.marker(name) for name in ('pa', 'pb', 'pc', 'gap', 'r2')}
    phases = ('pa', 'pb', 'pc', 'gap', 'r2')
    with ExitStack() as cleanup:
        other_path = f'/joblens/v2/jobs/{b.job_id}'
        other_capture = _arm(api, other_path, verified_execution(api, b.job_id), preset, cleanup)
        first = _arm(api, path, execution, preset, cleanup)
        assert _core_resources(worker)[1] - fds0, 'no live BPF resources'

        def work(index):
            phase = phases[index]
            marker, outsider = a.marker(phase), b.marker(phase)
            cmd = f'spin {marker}' if on else f'sleep {marker} 1'
            b_cmd = f'spin {outsider}' if on else f'sleep {outsider} 1'
            before = _worker_now_ns(worker)
            a.send(cmd)
            b.send(b_cmd)
            result = a.result()
            b.result()
            return marker, before, _worker_now_ns(worker), result

        def match(rows, truth):
            marker, lo, hi, fixture = truth
            marked = []
            for row in rows:
                for comm, stack, weight in _stacks(row):
                    assert comm not in foreign_markers, 'the other job was sampled'
                    if comm == marker:
                        assert int(row['observed_begin_ns']) <= hi and int(row['observed_end_ns']) >= lo
                        if f'u:{a.exe_id}+' in stack or (not on and f'u:{a.libc_id}+' in stack):
                            marked.append((row, weight))
            if not marked:
                raise utils.PhaseNotReady(f'no stack sample of {marker} yet')
            if not on:
                [elapsed] = fixture['elapsed_ns']
                assert len(marked) == 1 and 160_000_000 <= marked[0][1] <= elapsed + 50_000_000, marked
            return [row for row, _ in marked]

        old = a.marker('old')
        old_receipt = None

        def hold():
            nonlocal old_receipt
            old_receipt, _ = a.hold(old, 1, 'old.fifo', 1)

        cursor, end, rows = _attach_flow(api, worker, spool, first, a.job_id, case, work, match,
                                         partial_stop=None if on else hold)
        stopped_marker, *_ = work(3)
        assert _paged(api, first) == rows and _receipt(api, first) == end
        assert not any(comm == stopped_marker or comm == old + '00' for row in rows for comm, _, _ in _stacks(row))
        def other_observation():
            out = _paged(api, other_capture)
            markers = {comm for row in out for comm, _, _ in _stacks(row)}
            assert not markers.intersection({a.marker(phase) for phase in phases} | {old + '00'})
            return out if {b.marker(phase) for phase in phases[:4]} <= markers else None
        other_rows = utils.wait_phase('same-node second capture collected its own markers, including after A stopped',
                                      other_observation, 10)
        _ok(api.delete(f'{CAPTURES}/{other_capture}'))
        other_end = utils.wait_phase('other job flamegraph closed', lambda: _find(api, other_capture, 'ended'), 10)
        assert other_end['released'] and _paged(api, other_capture)[:len(other_rows)] == other_rows
        _validate_rows(_paged(api, other_capture), other_capture, b.job_id, case, other_end)
        assert _selection(api, path) == before and verified_execution(api, a.job_id) == execution
        # Check the private perf/link/map resources (v1 collector not selected).
        current, fds = _core_resources(worker)
        assert current == core and fds <= fds0, fds - fds0
        second = _arm(api, path, execution, preset, cleanup, duration=7000)
        assert second != first
        started = _receipt(api, second)
        if old_receipt:
            assert a.waiting(old_receipt, 'old.fifo')
            initial = started['off_cpu_start']
            assert initial['sleeping'] + initial['uninterruptible'] >= 1, initial
            assert 0 < int(initial['begin_ns']) <= int(initial['end_ns']) <= int(started['begin_earliest_ns'])
            a.run('release fifo 1')
        else:
            assert 'off_cpu_start' not in started
        fresh = work(4)
        utils.wait_phase('reattached profiler produces only new observations', lambda: match(_paged(api, second), fresh), 10)
        ended = utils.wait_phase('second flamegraph ended independently at its deadline', lambda: _find(api, second, 'ended'), 12)
        assert ended.get('off_cpu_start') == started.get('off_cpu_start')
        assert ended['reason'] == 'deadline' and ended['stop_bound_ns'] == ended['deadline_ns'] and ended['released'], ended
        final = _paged(api, second)
        _validate_rows(final, second, a.job_id, case, ended)
        assert match(final, fresh)
        banned = {a.marker(phase) for phase in phases[:-1]} | {old + '00'} | foreign_markers
        assert not any(comm in banned for row in final for comm, _, _ in _stacks(row))
        assert _paged(api, first) == rows and _selection(api, path) == before
    for probe in (a, b):
        utils.release_gate_workload(worker, probe.workload)
        utils.wait_phase('real scheduler completion', lambda: utils.verify_natural_completion(controller, worker, probe.workload), 45)
        wait_for_retired_execution(api, probe.job_id)
    _after_exit(api, worker, spool, first, rows)
    _assert_no_durable_capture(worker, offset)
    _report(scheduler, a.workload.native_id, b.workload.native_id, preset, first, second, cursor, end, len(rows), len(final))


def _report(scheduler, native, comparison_native, preset, first, second, cursor, end, records, second_records):
    print(json.dumps({'scheduler': scheduler, 'native': native, 'other_native': comparison_native,
                      'preset': preset, 'first_id': first, 'second_id': second,
                      'resume_after': cursor, 'records': records, 'second_records': second_records,
                      'coverage': end['coverage_state'], 'tail_complete': end['tail_complete'], 'released': end['released'],
                      'replayed_after_exit': True, 'stop_and_deadline': True}), flush=True)
