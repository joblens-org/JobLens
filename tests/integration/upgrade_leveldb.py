#!/usr/bin/env python3
"""Inspect a stopped test LevelDB using the installed LevelDB C ABI.

The only write operation advances c:job_id monotonically. Never point this tool
at a production database: it opens the database exclusively and may recover it.
"""

import argparse
import ctypes
import ctypes.util
import hashlib
import json
import re
import struct
import sys
from pathlib import Path


def bind(lib, name, result, *args):
    function = getattr(lib, "leveldb_" + name)
    function.restype, function.argtypes = result, args
    return function


class Store:
    def __init__(self, path: Path):
        library = ctypes.util.find_library("leveldb")
        if not library or not path.is_dir() or not (path / "CURRENT").is_file():
            raise ValueError("existing LevelDB and libleveldb are required")
        self.lib = ctypes.CDLL(library)
        self.p = ctypes.c_void_p
        self.options = bind(self.lib, "options_create", self.p)()
        error = ctypes.c_char_p()
        self.db = bind(self.lib, "open", self.p, self.p, ctypes.c_char_p,
                       ctypes.POINTER(ctypes.c_char_p))(self.options, str(path).encode(), ctypes.byref(error))
        if error.value or not self.db:
            raise ValueError("cannot open database exclusively: " + (error.value or b"unknown error").decode())

    def close(self):
        bind(self.lib, "close", None, self.p)(self.db)
        bind(self.lib, "options_destroy", None, self.p)(self.options)

    def rows(self):
        lib, ptr = self.lib, self.p
        options = bind(lib, "readoptions_create", ptr)()
        iterator = bind(lib, "create_iterator", ptr, ptr, ptr)(self.db, options)
        seek = bind(lib, "iter_seek_to_first", None, ptr)
        valid = bind(lib, "iter_valid", ctypes.c_ubyte, ptr)
        next_row = bind(lib, "iter_next", None, ptr)
        key = bind(lib, "iter_key", ptr, ptr, ctypes.POINTER(ctypes.c_size_t))
        value = bind(lib, "iter_value", ptr, ptr, ctypes.POINTER(ctypes.c_size_t))
        try:
            seek(iterator)
            while valid(iterator):
                klen, vlen = ctypes.c_size_t(), ctypes.c_size_t()
                k = ctypes.string_at(key(iterator, ctypes.byref(klen)), klen.value)
                v = ctypes.string_at(value(iterator, ctypes.byref(vlen)), vlen.value)
                yield k, v
                next_row(iterator)
            error = ctypes.c_char_p()
            bind(lib, "iter_get_error", None, ptr, ctypes.POINTER(ctypes.c_char_p))(iterator, ctypes.byref(error))
            if error.value:
                raise ValueError("iterator failed: " + error.value.decode())
        finally:
            bind(lib, "iter_destroy", None, ptr)(iterator)
            bind(lib, "readoptions_destroy", None, ptr)(options)

    def advance(self, value: int):
        existing = snapshot(self)
        current = existing["counter"]
        if current is None or not max(current, existing["max_id"] + 1) <= value < 2**64:
            raise ValueError("counter can only advance from an existing valid value")
        lib, ptr = self.lib, self.p
        options = bind(lib, "writeoptions_create", ptr)()
        bind(lib, "writeoptions_set_sync", None, ptr, ctypes.c_ubyte)(options, 1)
        new_value = str(value).encode("ascii")
        error = ctypes.c_char_p()
        try:
            bind(lib, "put", None, ptr, ptr, ctypes.c_char_p, ctypes.c_size_t,
                 ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_char_p))(
                     self.db, options, b"c:job_id", 8, new_value, len(new_value), ctypes.byref(error))
            if error.value:
                raise ValueError("counter write failed: " + error.value.decode())
        finally:
            bind(lib, "writeoptions_destroy", None, ptr)(options)


def snapshot(store: Store) -> dict:
    hashes = {prefix: hashlib.sha256() for prefix in ("j:", "h:", "c:")}
    other_counters = hashlib.sha256()
    counts = {prefix: 0 for prefix in hashes}
    keys = {"j:": [], "h:": []}
    counter, max_id = None, 0
    for key, value in store.rows():
        prefix = key[:2].decode("ascii", errors="ignore")
        if prefix not in hashes:
            continue
        counts[prefix] += 1
        encoded = struct.pack(">Q", len(key)) + key + struct.pack(">Q", len(value)) + value
        hashes[prefix].update(encoded)
        if prefix == "c:" and key != b"c:job_id":
            other_counters.update(encoded)
        if prefix in keys:
            pattern = rb"j:([0-9a-f]{16})" if prefix == "j:" else rb"h:([0-9a-f]{16}):[0-9a-f]{16}"
            match = re.fullmatch(pattern, key)
            if not match:
                raise ValueError("malformed job key")
            ident = int(match.group(1), 16)
            max_id = max(max_id, ident)
            keys[prefix].append(ident)
        if key == b"c:job_id":
            if not re.fullmatch(rb"[0-9]+", value):
                raise ValueError("malformed counter")
            counter = int(value)
            if counter >= 2**64:
                raise ValueError("counter out of range")
    return {"counts": counts, "digests": {key: value.hexdigest() for key, value in hashes.items()},
            "other_counters_digest": other_counters.hexdigest(), "ids": keys,
            "max_id": max_id, "counter": counter}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("snapshot", "advance"))
    parser.add_argument("path", type=Path)
    parser.add_argument("value", type=int, nargs="?")
    args = parser.parse_args()
    if (args.action == "advance") != (args.value is not None):
        parser.error("advance requires a value; snapshot does not")
    store = Store(args.path)
    try:
        if args.action == "advance":
            store.advance(args.value)
        print(json.dumps(snapshot(store), sort_keys=True))
    finally:
        store.close()


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as exc:
        print(f"LevelDB inspection failed: {exc}", file=sys.stderr)
        sys.exit(1)
