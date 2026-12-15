#!/usr/bin/env python3
"""Launch one persistent, frame-pointer-enabled ELF as the scheduler job's child."""

import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time


PROBE = '/usr/local/libexec/joblens-flamegraph-gate-probe'


def publish(path: Path, data: dict) -> None:
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(data), encoding='utf-8')
    temporary.replace(path)


def identity(pid: int) -> dict:
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(') ', 1)[1].split()
    return {'pid': pid, 'start_ticks': int(fields[19])}


def run(evidence: Path, duration: int) -> None:
    if os.geteuid() == 0:
        raise PermissionError('the scheduler must launch the flamegraph probe as an unprivileged user')
    deadline = time.monotonic() + duration
    directory = evidence.with_suffix('.flamegraph')
    directory.mkdir(mode=0o700)
    request = directory / 'request.fifo'
    os.mkfifo(request, mode=0o600)
    child = subprocess.Popen([PROBE], cwd=directory, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        if not select.select([child.stdout], [], [], 5)[0] or child.stdout.readline() != 'ready\n':
            raise RuntimeError(f'ELF startup handshake missing; returncode={child.poll()}')
        parent = identity(os.getpid())
        payload = {'parent': parent, 'worker': identity(child.pid),
                   'slurm_job': os.environ.get('SLURM_JOB_ID'), 'slurm_step': os.environ.get('SLURM_STEP_ID'),
                   'slurm_cluster': os.environ.get('SLURM_CLUSTER_NAME')}
        finish = evidence.with_name(evidence.name + '.finish')
        with os.fdopen(os.open(request, os.O_RDWR | os.O_NONBLOCK), 'rb', buffering=0) as channel:
            publish(evidence, payload)
            while not finish.exists():
                remaining = deadline - time.monotonic()
                if remaining <= 0 or child.poll() is not None:
                    raise RuntimeError('flamegraph workload expired or its ELF exited before release')
                if not select.select([channel], [], [], min(5, remaining))[0]:
                    continue
                # The observer sends one atomic bounded request and waits for its sequence.
                command = json.loads(channel.read(4096))
                child.stdin.write(command['command'] + '\n')
                child.stdin.flush()
                response_deadline = min(time.monotonic() + 10, deadline)
                # Stay runnable until the FIFO waiters block; the relay's
                # own sleep could otherwise throttle the old marked wait.
                busy = command['command'].startswith('hold ')
                while not select.select([child.stdout], [], [], 0 if busy else
                                        max(0, response_deadline - time.monotonic()))[0]:
                    if time.monotonic() >= response_deadline:
                        raise RuntimeError('ELF probe did not acknowledge its command')
                    if busy:
                        os.sched_yield()  # Linux schedules this task as runnable, not blocked.
                reply = json.loads(child.stdout.readline())
                publish(directory / 'reply', {'sequence': command['sequence'], 'result': reply})
        child.stdin.close()
        if child.wait(timeout=5) != 0:
            raise RuntimeError('flamegraph ELF did not finish successfully')
        publish(evidence.with_name(evidence.name + '.done'), {'result': 'success', 'reason': 'released',
                                                            'parent': parent, 'worker': payload['worker']})
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=5)


def main() -> None:
    evidence = Path(sys.argv[1])
    try:
        run(evidence, int(sys.argv[2]))
    except Exception as error:
        if not evidence.exists():
            detail = {'type': type(error).__name__, 'errno': getattr(error, 'errno', None),
                      'message': str(error)[:1000]}
            try:
                publish(evidence.with_name(evidence.name + '.startup-error'), detail)
            except OSError as note_error:
                print(f'could not publish startup failure: {note_error}', file=sys.stderr, flush=True)
            print(f'flamegraph startup failure: {detail}', file=sys.stderr, flush=True)
        raise


if __name__ == '__main__':
    main()
