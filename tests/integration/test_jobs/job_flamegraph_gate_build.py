#!/usr/bin/env python3
"""Build one test ELF as root on the hosted worker, outside scheduler jobs."""

import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile


PROBE = Path('/usr/local/libexec/joblens-flamegraph-gate-probe')


def file_identity(path):
    info = path.lstat()
    assert stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o755, (path, info)
    assert (info.st_uid, info.st_gid) == (0, 0), (path, info)
    return info.st_dev, info.st_ino


def build():
    for directory in (Path('/usr'), Path('/usr/local'), PROBE.parent):
        if directory == PROBE.parent:
            directory.mkdir(mode=0o755, exist_ok=True)
        info = directory.lstat()
        assert stat.S_ISDIR(info.st_mode) and info.st_uid == 0, (directory, info)
        assert info.st_mode & 0o022 == 0 and info.st_mode & stat.S_IXOTH, (directory, info)
    assert not os.path.lexists(PROBE), f'refusing to replace existing probe: {PROBE}'
    source = Path(__file__).with_name('job_flamegraph_gate_workload.c')
    with tempfile.TemporaryDirectory(prefix='.joblens-flamegraph-', dir=PROBE.parent) as private:
        binary = Path(private) / 'probe'
        subprocess.run(['/usr/bin/gcc', '-std=gnu11', '-O2', '-g', '-Wall', '-Wextra', '-Werror',
                        '-fno-omit-frame-pointer', '-fno-optimize-sibling-calls', '-Wl,--build-id=sha1',
                        '-pthread', str(source), '-o', str(binary)], check=True, timeout=40)
        notes = subprocess.check_output(['/usr/bin/readelf', '-n', str(binary)], text=True, timeout=5)
        [build_id] = re.findall(r'Build ID: ([0-9a-f]{40})\b', notes)
        os.chown(binary, 0, 0)
        binary.chmod(0o755)
        device, inode = file_identity(binary)
        # Same directory filesystem; link fails atomically if the path exists.
        os.link(binary, PROBE)
        assert file_identity(PROBE) == (device, inode)
    print(json.dumps({'path': str(PROBE), 'device': device, 'inode': inode, 'build_id': build_id}))


def main():
    assert os.geteuid() == 0, 'hosted probe setup must run as root on the worker'
    if sys.argv[1:] == ['build']:
        build()
    else:
        action, device, inode = sys.argv[1:]
        assert action == 'remove' and file_identity(PROBE) == (int(device), int(inode)), 'probe ownership changed'
        PROBE.unlink()


if __name__ == '__main__':
    main()
