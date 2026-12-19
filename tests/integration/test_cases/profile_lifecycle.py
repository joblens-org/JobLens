"""Checks shared by the live, FileWriter-backed profiler lifecycle cases."""

import os
import re
import uuid

import utils


def verified_execution(api, job_id):
    response = api.get(f'/joblens/v2/jobs/{job_id}', params={'include_stream_identity': 'true'})
    record = utils._checked_json(response, 'live execution for profiler lifecycle test')
    assert record['JobID'] == str(job_id)
    assert re.fullmatch(r'[0-9a-f]{64}', record.get('execution_id', '')), record
    return record['execution_id']


def select_profile(api, job_id, names):
    resource = f'/joblens/v2/jobs/{job_id}/collection'
    change = utils._checked_json(api.put_json(resource, {'collectors': sorted(names)}), 'set profiler selection')
    assert change['status'] == 'accepted', change
    [target] = change['targets']
    assert target['JobID'] == str(job_id) and target['mode'] == 'manual', target
    assert set(target['desired_collectors']) == set(names), target

    def applied():
        state = utils._checked_json(api.get(resource), 'converged profiler selection')
        assert state['JobID'] == str(job_id) and state['mode'] == 'manual', state
        assert set(state['desired_collectors']) == set(names) and not state['errors'], state
        if set(state['applied_collectors']) != set(names) or state['draining']:
            raise utils.PhaseNotReady(f'selection still applying: {state}')
        assert (state['applied_attach_token'] > 0) == bool(names), state
        return state

    return utils.wait_phase(f'job {job_id} applied {sorted(names)}', applied, 35)


def assert_pilot_rejects_preset(api, job_id, execution, instance):
    # Real-node coverage with the PointCount pilot explicitly enabled. The
    # default VM preset must continue to work with that pilot disabled.
    if os.environ.get('JOBLENS_TEST_CAPTURE_PRESET_BOUNDARY') != '1':
        return
    response = api.post_json('/joblens/v2/captures', {
        'JobID': str(job_id), 'execution_id': execution, 'preset': instance,
        'duration_ms': 5000, 'request_id': uuid.uuid4().hex,
    })
    assert response.status_code == 400, response.text
    assert response.json()['code'] == 'invalid_request', response.text
    print(f'node capture boundary: {instance} -> HTTP 400 invalid_request', flush=True)


def profile_stream_writer(worker):
    """Return the single Core StreamWriter that carries the opt-in v1 relay.

    The kernel-attribution presets route every profiler document channel to one
    StreamWriter. A missing or ambiguous writer means the fixture is not wired;
    that is a test defect, so it fails here instead of turning the resource
    assertions into no-ops.
    """
    state = utils.writer_output_status(worker)
    writers = [row for row in state['writers'] if row['type'] == 'StreamWriter']
    assert len(writers) == 1, (
        'profile relay fixture missing: expected exactly one Core StreamWriter, '
        f'found {len(writers)}; the deployed core config must declare a '
        'StreamWriter writer and route each profiler document channel to it')
    return state, writers[0]


def assert_no_profile_readers(worker, run_id=None):
    state, writer = profile_stream_writer(worker)
    if run_id is not None:
        assert state['process_run_id'] == run_id, 'Core restarted during lifecycle test'
    assert not any(writer[field] for field in (
        'subscriptions', 'active', 'data_fds', 'pending_records', 'pending_bytes',
    )), writer
    return state['process_run_id']


def wait_for_retired_execution(api, job_id):
    path = f'/joblens/v2/jobs/{job_id}'

    def retired():
        response = api.get(path, params={'include_stream_identity': 'true'})
        if response.status_code == 404:
            return True
        record = utils._checked_json(response, 'job after scheduler exit')
        if record.get('execution_id'):
            return False
        selection = api.get(path + '/collection')
        if selection.status_code == 404:
            return True
        if selection.status_code == 503 and selection.json().get('code') == 'instance_closing':
            return False
        status = utils._checked_json(selection, 'profile selection after scheduler exit')
        return not status['applied_collectors'] and not status['draining']

    utils.wait_phase(f'job {job_id} execution retired and collection drained', retired, 45)
