#!/usr/bin/env python3
"""Hosted worker observer: prove one live OFF wait via lookup-only BPF map access."""

import ctypes
import json
import os
import struct
import subprocess
import sys
import time


LOCATOR = struct.Struct('=QQII')  # cookie, since_ns, TID, pad
ACTIVE = struct.Struct('=QQ')  # cookie, member_epoch
PENDING_HEADER = struct.Struct('=QQQQIHH16s')
PENDING_SIZE = PENDING_HEADER.size + 65 * 32 + 33 * 8  # user/kernel including lookahead


class FdOptions(ctypes.Structure):
    _fields_ = [('sz', ctypes.c_size_t), ('open_flags', ctypes.c_uint32)]


def bpftool(*args):
    return json.loads(subprocess.check_output(['bpftool', '-j', *args], timeout=5))


def off_maps():
    # The ON and OFF objects both have jf_jobs. Follow the actual loaded OFF
    # switch program's map IDs instead of picking the first matching name.
    [switch] = [prog for prog in bpftool('prog', 'show') if prog.get('name') == 'jf_switch']
    assert switch['type'] == 'tracepoint', switch
    ids = set(switch['map_ids'])
    maps = [info for info in bpftool('map', 'show') if info['id'] in ids]
    expected = {'jf_jobs': ('hash', 8, ACTIVE.size),
                'jf_locator': ('lru_hash', 4, LOCATOR.size),
                'jf_pending': ('hash', LOCATOR.size, PENDING_SIZE)}
    selected = {}
    for name, shape in expected.items():
        matches = [entry for entry in maps if entry.get('name') == name]
        assert len(matches) == 1, f'OFF program {switch["id"]} missing or ambiguous {name}: {matches}'
        [entry] = matches
        assert (entry['type'], entry['bytes_key'], entry['bytes_value']) == shape, (name, entry, shape)
        selected[name] = entry['id']
    return selected


def map_reader():
    lib = ctypes.CDLL('libbpf.so.1', use_errno=True)
    lib.bpf_map_lookup_elem.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_void_p]
    lib.bpf_map_lookup_elem.restype = ctypes.c_int
    open_ro = getattr(lib, 'bpf_map_get_fd_by_id_opts', None)
    if open_ro is not None:
        open_ro.argtypes = [ctypes.c_uint32, ctypes.POINTER(FdOptions)]
        open_ro.restype = ctypes.c_int
        options = FdOptions(ctypes.sizeof(FdOptions), 1 << 3)  # BPF_F_RDONLY
    else:
        # libbpf 1.0 has no flags variant; still issue lookups only.
        lib.bpf_map_get_fd_by_id.argtypes = [ctypes.c_uint32]
        lib.bpf_map_get_fd_by_id.restype = ctypes.c_int

    def check(result, operation):
        if result < 0:
            error = ctypes.get_errno() or -result
            raise OSError(error, f'{operation}: {os.strerror(error)}')
        return result

    def lookup(map_id, key, value_size):
        ctypes.set_errno(0)
        fd = check(open_ro(map_id, ctypes.byref(options)) if open_ro is not None
                   else lib.bpf_map_get_fd_by_id(map_id), f'open BPF map {map_id}')
        try:
            value = ctypes.create_string_buffer(value_size)
            ctypes.set_errno(0)
            check(lib.bpf_map_lookup_elem(fd, ctypes.create_string_buffer(key, len(key)), value),
                  f'lookup BPF map {map_id}')
            return value.raw
        finally:
            os.close(fd)

    return lookup


def main():
    job_id, tgid, tid = map(int, sys.argv[1:4])
    marker = sys.argv[4]
    assert job_id > 0 and tgid > 0 and tid > 0 and tgid != tid
    assert marker.isascii() and marker.isalnum() and 0 < len(marker) <= 15
    maps = off_maps()
    lookup = map_reader()
    job_key = struct.pack('=Q', job_id)
    tid_key = struct.pack('=I', tid)
    binding = lookup(maps['jf_jobs'], job_key, ACTIVE.size)
    active_cookie, active_epoch = ACTIVE.unpack(binding)
    assert active_cookie and active_epoch, 'old A is not armed in the OFF program'
    key = lookup(maps['jf_locator'], tid_key, LOCATOR.size)
    cookie, since_ns, key_tid, pad = LOCATOR.unpack(key)
    assert (cookie, key_tid, pad) == (active_cookie, tid, 0) and 0 < since_ns <= time.monotonic_ns(), (
        'old TID locator does not name the current OFF binding', cookie, key_tid, since_ns, active_cookie)
    row = lookup(maps['jf_pending'], key, PENDING_SIZE)
    owner, row_cookie, epoch, weight, row_tgid, uframes, kframes, comm = PENDING_HEADER.unpack_from(row)
    assert (owner, row_cookie, epoch, weight, row_tgid, comm) == (
        job_id, cookie, active_epoch, 0, tgid, marker.encode().ljust(16, b'\0')), (
        'pending entry is not this unfinished old A wait', owner, row_cookie, epoch, weight, row_tgid, comm)
    assert uframes <= 16 and kframes <= 16
    assert lookup(maps['jf_jobs'], job_key, ACTIVE.size) == binding, 'A binding changed during observation'
    assert lookup(maps['jf_locator'], tid_key, LOCATOR.size) == key, 'old TID changed during observation'
    print(json.dumps({'job_id': str(owner), 'cookie': cookie, 'member_epoch': epoch, 'tid': tid,
                      'tgid': row_tgid, 'comm': marker, 'since_ns': since_ns,
                      'locator_map_id': maps['jf_locator'], 'pending_map_id': maps['jf_pending']}))


if __name__ == '__main__':
    main()
