"""Opt-in real scheduler validation of the trusted-node fixed PointCount capture."""
import json
import os
import shlex
import uuid
from contextlib import ExitStack, contextmanager

import pytest
import utils
from test_cases.test_profile_collectors import WORKLOAD, Workload, _build_fixture, _json_file, _pair, _root, _submit

CAPTURES = '/joblens/v2/captures'


def _ok(response, status=200):
    assert response.status_code == status, response.text
    result = response.json()
    assert result['status'] == 'ok', result
    return result


def _receipt(api, capture):
    return _ok(api.get(f'{CAPTURES}/{capture}'))['capture']


def _find(api, identity, stage):
    row = _receipt(api,identity)
    if row['phase'] == 'ended' and stage == 'running':
        pytest.fail(f'capture ended before arming: {row}')
    return row if row['phase'] == stage else None


def _records(api, capture, expected_target=None):
    result = []
    while True:
        response = _ok(api.get(f'{CAPTURES}/{capture}/records', params={'after_seq': len(result)}))
        assert response['capture']['id'] == capture
        for record in response['records']:
            assert record['capture_id'] == capture and int(record['seq']) == len(result) + 1
            assert 0 < int(record['observed_begin_ns']) <= int(record['observed_end_ns'])
            if expected_target is not None:
                    actual_target = record['target']
                    assert actual_target.get('kind') == expected_target.get('kind')
                    for key in ('name', 'provider', 'begin', 'end'):
                        if key in expected_target:
                            assert actual_target.get(key) == expected_target[key]
                    expected_module = expected_target.get('module', {})
                    actual_module = actual_target.get('module', {})
                    for key, value in expected_module.items():
                        assert actual_module.get(key) == value
            result.append(record)
        if not response['more']:
            assert int(response['capture']['last_seq']) == len(result)
            return result
        assert response['records'], 'pagination did not advance'


def _count(records, member):
    return sum(int(g['hits']) for row in records for g in row['groups']
               if (int(g['member']['tgid']),int(g['member']['start_ticks'])) == member)


@contextmanager
def _live_job(scheduler, controller, worker, joblens_api, integration_root, tmp_path, *,
              slurm_oversubscribe=False, usdt=False):
    api = joblens_api
    fixture = tmp_path / WORKLOAD
    source = integration_root / 'test_jobs' / (WORKLOAD + '.c')
    if usdt:
        _build_fixture(source, fixture, extra_flags=['-DPROFILE_WORKLOAD_USDT'])
    else:
        _build_fixture(source, fixture)
    token = uuid.uuid4().hex
    root = f'/var/lib/joblens-gate/capture-{token}'
    uploaded = f'/tmp/joblens-capture-{token}.elf'
    binary = f'{root}/{WORKLOAD}'
    target = Workload(worker, root + '/target', 'target')
    with ExitStack() as cleanup:
        cleanup.callback(_root, worker, f'rm -rf -- {root}; rm -f -- {uploaded}; test ! -e {root} && test ! -e {uploaded}')
        worker.put(str(fixture), uploaded)
        _root(worker, f'mkdir -p -m 0755 /var/lib/joblens-gate && install -d -m 0755 {root} && '
                      f'install -d -m 1777 {target.directory} && install -m 0755 {uploaded} {binary}')
        native = _submit(controller, f'/tmp/joblens-capture-{token}', binary, target, scheduler, cleanup,
                         slurm_oversubscribe=slurm_oversubscribe)
        job = utils.wait_phase('live exact scheduler job and member',
                               lambda: _pair(controller, worker, scheduler, native, target), 90)
        member = (int(job.worker['pid']), int(job.worker['start_ticks']))
        registered = utils.wait_gate_job(api, job)
        job_id = str(registered['JobID'])
        job_path = f'/joblens/v2/jobs/{job_id}'
        detail = _ok_or_job(api.get(job_path, params={'include_stream_identity':'true'}))
        execution = detail['execution_id']
        base = {'JobID': job_id, 'execution_id': execution, 'preset':'point-getrusage', 'duration_ms': 45000}
        yield target, job, member, job_path, base, cleanup


def _finish_job(controller, worker, api, target, job, job_path):
    target.run('finish')
    utils.wait_phase('successful scheduler exit', lambda: utils.verify_natural_completion(controller, worker, job), 45)

    def no_live_identity():
        response = api.get(job_path, params={'include_stream_identity':'true'})
        return response.status_code == 404 or (response.status_code == 200 and not response.json().get('execution_id'))

    utils.wait_phase('old execution no longer streamable', no_live_identity, 35)


@pytest.mark.parametrize('scheduler', ['condor', 'slurm'])
@pytest.mark.skipif(os.environ.get('JOBLENS_TEST_POINT_CAPTURE') != '1', reason='requires the enabled node pilot')
def test_point_capture_without_stream(scheduler, controller, worker, joblens_api, integration_root, tmp_path):
    api = joblens_api
    with _live_job(scheduler, controller, worker, api, integration_root, tmp_path) as live:
        target, job, member, job_path, base, cleanup = live
        before = _ok_or_job(api.get(job_path + '/collection'))
        stale = dict(base,execution_id='0'*64,request_id=uuid.uuid4().hex)
        wrong = api.post_json(CAPTURES,stale)
        assert wrong.status_code == 409 and wrong.json()['code'] == 'execution_mismatch', wrong.text

        def start():
            body = dict(base,request_id=uuid.uuid4().hex)
            row = _ok(api.post_json(CAPTURES, body), 202)['capture']
            cid = row['id']
            cleanup.callback(api.delete, f'{CAPTURES}/{cid}')
            assert _ok(api.post_json(CAPTURES,body),202)['capture']['id'] == cid
            assert api.post_json(CAPTURES,dict(body,duration_ms=40000)).status_code == 409
            running = utils.wait_phase('probe armed',lambda: _find(api,cid,'running'),25)
            assert 0 < int(running['begin_earliest_ns']) <= int(running['begin_latest_ns']) < int(running['deadline_ns'])
            return cid

        # No HTTP streaming request is issued anywhere in this test.
        a = start()
        assert target.run('syscalls')['calls'] == 200
        stopping = _ok(api.delete(f'{CAPTURES}/{a}'))['capture']
        first = utils.wait_phase('first capture sealed and released', lambda: _find(api,a,'ended'),15)
        first_records = _records(api,a)
        assert first['released'] and first['tail_complete'] and _count(first_records,member) == 200, (first,first_records)
        assert first['stop_bound_ns'] == stopping['stop_bound_ns']
        assert all(int(row['observed_end_ns']) <= int(first['stop_bound_ns']) for row in first_records)

        b = start()
        assert b != a
        for _ in range(2):
            assert target.run('syscalls')['calls'] == 200
        after = _ok_or_job(api.get(job_path + '/collection'))
        # Registry observations can advance the job revision without changing
        # selection (the scheduler is live throughout this test).
        for key in ('mode','desired_collectors','applied_collectors'):
            assert after[key] == before[key], (key,before,after)
        _finish_job(controller, worker, api, target, job, job_path)
        second = utils.wait_phase('second capture seals on exit',lambda: _find(api,b,'ended'),15)
        second_records = _records(api,b)
        assert second['released'] and second['execution_id'] == base['execution_id']
        assert _count(second_records,member) == 400 and _records(api,a)==first_records, (second,second_records)
        print(f'captures {job.native_id} {a}=200 {b}=400, distinct on same execution, read after successful exit', flush=True)


@pytest.mark.parametrize('scheduler', ['condor', 'slurm'])
def test_dynamic_function_and_usdt_observations(scheduler, controller, worker, joblens_api,
                                                integration_root, tmp_path):
    """Agent-style dynamic PointCount/SpanWall requests on one verified execution."""
    api = joblens_api
    with _live_job(scheduler, controller, worker, api, integration_root, tmp_path, usdt=True) as live:
        target, job, member, job_path, base, cleanup = live

        def capture(preset, params):
            body = dict(base, preset=preset, duration_ms=5000,
                        request_id=uuid.uuid4().hex, params=params)
            status = 202 if preset == 'point-getrusage' else 200
            row = _ok(api.post_json(CAPTURES, body), status)['capture']
            cid = row['id']
            cleanup.callback(api.delete, f'{CAPTURES}/{cid}')
            utils.wait_phase(f'dynamic {preset} capture armed', lambda: _find(api, cid, 'running'), 20)
            return cid

        def seal(cid, expected_target):
            _ok(api.delete(f'{CAPTURES}/{cid}'))
            end = utils.wait_phase(f'dynamic capture {cid} ended', lambda: _find(api, cid, 'ended'), 15)
            rows = _records(api, cid, expected_target)
            assert end['released'] and end['execution_id'] == base['execution_id'], end
            if expected_target['kind'] in ('function', 'usdt') and end['preset'] == 'point-getrusage':
                assert rows and all(r['target_state'] != 'failed' for r in rows), rows
            return end, rows

        function_target = {
            'target': {'kind': 'function', 'module': {'basename': WORKLOAD},
                       'name': 'profile_count_point'},
            'group_by': 'member',
        }
        function_count = capture('point-getrusage', function_target)
        target.command('function')
        truth = target.ack('function')
        _, rows = seal(function_count, function_target['target'])
        assert rows and all(row['target']['kind'] == 'function' for row in rows)
        function_hits = sum(int(group['hits']) for row in rows for group in row['groups'])
        assert function_hits >= int(truth['calls']), (truth, rows)

        usdt_target = {
            'target': {'kind': 'usdt', 'module': {'basename': WORKLOAD},
                       'provider': 'joblens_profile', 'name': 'function_hit'},
            'group_by': 'member',
        }
        usdt_count = capture('point-getrusage', usdt_target)
        target.command('function')
        truth = target.ack('function')
        _, rows = seal(usdt_count, usdt_target['target'])
        assert rows and all(row['target']['kind'] == 'usdt' for row in rows)
        usdt_hits = sum(int(group['hits']) for row in rows for group in row['groups'])
        assert usdt_hits >= int(truth['calls']) * 2, (truth, rows)

        span_function = capture('span-wall', {
            'mode': 'function', 'target': {'kind': 'function', 'module': {'basename': WORKLOAD},
                                           'name': 'profile_span_point'},
            'pairing': 'strict', 'tail_us': 1,
        })
        target.command('span')
        utils.wait_phase('function span active',
                         lambda: _json_file(worker, f'{target.directory}/active.{target.seq}.json'), 10)
        _root(worker, f'touch {target.directory}/release.{target.seq}')
        target.ack('span')
        _, rows = seal(span_function, {'kind': 'function', 'module': {'basename': WORKLOAD},
                                      'name': 'profile_span_point'})
        assert rows and all(row['target']['kind'] == 'function' and int(row['elapsed_ns']) > 0 for row in rows)

        span_usdt = capture('span-wall', {
            'mode': 'usdt_pair', 'module': {'basename': WORKLOAD},
            'begin': {'provider': 'joblens_profile', 'name': 'span_begin'},
            'end': {'provider': 'joblens_profile', 'name': 'span_end'},
            'pairing': 'strict', 'tail_us': 1,
        })
        target.command('span')
        utils.wait_phase('USDT span active',
                         lambda: _json_file(worker, f'{target.directory}/active.{target.seq}.json'), 10)
        _root(worker, f'touch {target.directory}/release.{target.seq}')
        target.ack('span')
        _, rows = seal(span_usdt, {'kind': 'usdt_pair', 'module': {'basename': WORKLOAD},
                                  'begin': {'provider': 'joblens_profile', 'name': 'span_begin'},
                                  'end': {'provider': 'joblens_profile', 'name': 'span_end'}})
        assert rows and all(row['target']['kind'] == 'usdt_pair' and int(row['elapsed_ns']) > 0 for row in rows)

        _finish_job(controller, worker, api, target, job, job_path)


@pytest.mark.parametrize('scheduler', ['condor', 'slurm'])
@pytest.mark.skipif(os.environ.get('JOBLENS_TEST_POINT_CAPTURE') != '1', reason='requires the enabled node pilot')
def test_point_capture_fenced_on_live_job_retirement(scheduler, controller, worker, joblens_api, integration_root,
                                                    tmp_path):
    api = joblens_api
    with _live_job(scheduler, controller, worker, api, integration_root, tmp_path) as live:
        target, job, member, job_path, base, cleanup = live
        row = _ok(api.post_json(CAPTURES, dict(base, request_id=uuid.uuid4().hex)), 202)['capture']
        cid = row['id']
        cleanup.callback(api.delete, f'{CAPTURES}/{cid}')
        utils.wait_phase('retirement test capture armed', lambda: _find(api, cid, 'running'), 25)
        first = target.run('syscalls')
        assert first['calls'] == 200

        # Stamp the upper bound of the erase transaction on the execution node
        # in the same round trip. A 250ms polling fence is not sufficient here.
        program = r'''
import json, shlex, sys, time, urllib.request
from pathlib import Path
port, path = sys.argv[1:]
[token] = [shlex.split(line.partition('=')[2])[0] for line in Path('/etc/JobLens/secrets.env').read_text().splitlines()
           if line.startswith('JOBLENS_TRIGGER_TOKEN=')]
request = urllib.request.Request('http://127.0.0.1:' + port + path, method='DELETE', headers={'X-JobLens-Token': token})
with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5) as reply:
    reply.read()
    print(json.dumps([reply.status, time.monotonic_ns()]))
'''
        status, erased_by = json.loads(_root(worker, shlex.join([
            'python3', '-c', program, str(utils.TRIGGER_PORT), job_path,
        ])).stdout)
        assert status == 200
        end = utils.wait_phase('PointCount released after the live record was retired',
                               lambda: _find(api, cid, 'ended'), 15)
        assert end['reason'] == 'target_ended_or_changed' and end['released']
        assert end['coverage_state'] == 'partial' and int(first['end_ns']) <= int(end['stop_bound_ns']) <= erased_by, (
            'the retirement response predated the PointCount gate close', end, erased_by,
        )
        assert target.run('syscalls')['calls'] == 200  # scheduler payload is still live, but outside the cutoff
        retained = _records(api, cid)
        assert _count(retained, member) == 200 and all(int(row['observed_end_ns']) <= int(end['stop_bound_ns'])
                                                        for row in retained)
        _finish_job(controller, worker, api, target, job, job_path)
        print(f'capture retirement {scheduler} {job.native_id} stopped by HTTP erase receipt, retained=200', flush=True)


def _ok_or_job(response):
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.parametrize('scheduler', ['condor', 'slurm'])
@pytest.mark.skipif(os.environ.get('JOBLENS_TEST_POINT_CAPTURE') != '1', reason='requires the enabled node pilot')
def test_point_capture_fenced_on_live_membership_change(scheduler, controller, worker, joblens_api,
                                                      integration_root, tmp_path):
    api = joblens_api
    with _live_job(scheduler, controller, worker, api, integration_root, tmp_path) as live:
        target, job, member, job_path, base, cleanup = live
        row = _ok(api.post_json(CAPTURES, dict(base, request_id=uuid.uuid4().hex)), 202)['capture']
        cid = row['id']
        cleanup.callback(api.delete, f'{CAPTURES}/{cid}')
        utils.wait_phase('membership test capture armed', lambda: _find(api, cid, 'running'), 25)
        assert target.run('syscalls')['calls'] == 200
        forked = target.run('fork_member')
        child = int(forked['child_pid'])
        assert child > 1 and child != member[0]

        def published_child():
            detail = _ok_or_job(api.get(job_path, params={'include_stream_identity': 'true'}))
            assert detail.get('execution_id') == base['execution_id']  # Not an execution replacement.
            return any(int(pid['pid']) == child for pid in detail['pid_identities'])

        utils.wait_phase('kernel fork published a second TGID in the same execution', published_child, 12)
        end = utils.wait_phase('member change revoked the capture', lambda: _find(api, cid, 'ended'), 12)
        assert end['released'] and end['reason'] == 'target_ended_or_changed' and end['coverage_state'] == 'partial'
        assert int(end['stop_bound_ns']) >= int(forked['begin_ns'])
        assert target.run('syscalls')['calls'] == 200  # Original member still runs; its old capture must not count again.
        rows = _records(api, cid)
        assert _count(rows, member) == 200
        assert not any(int(group['member']['tgid']) == child for row in rows for group in row['groups'])
        _finish_job(controller, worker, api, target, job, job_path)
        print(f'capture membership {scheduler} {job.native_id}: live fork closed original capture, retained=200', flush=True)
