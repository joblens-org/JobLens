"""Exercise the offline inspection tool against a real throwaway LevelDB."""

import ctypes
import ctypes.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

TOOL = Path(__file__).resolve().parents[1] / "upgrade_leveldb.py"


@pytest.fixture
def database(tmp_path):
    lib = ctypes.CDLL(ctypes.util.find_library("leveldb"))
    def bind(name, result, *arguments):
        func = getattr(lib, "leveldb_" + name)
        func.restype, func.argtypes = result, arguments
        return func
    ptr = ctypes.c_void_p
    error = ctypes.c_char_p()
    opts = bind("options_create", ptr)()
    bind("options_set_create_if_missing", None, ptr, ctypes.c_ubyte)(opts, 1)
    db = bind("open", ptr, ptr, ctypes.c_char_p, ctypes.POINTER(ctypes.c_char_p))(
        opts, str(tmp_path / "db").encode(), ctypes.byref(error))
    assert db and not error.value
    write_options = bind("writeoptions_create", ptr)()
    put = bind("put", None, ptr, ptr, ctypes.c_char_p, ctypes.c_size_t,
               ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_char_p))
    for key, value in [(b"j:0000000000000002", b"active"),
                       (b"h:0000000000000003:0000000000000001", b"archived"),
                       (b"c:job_id", b"4"), (b"other", b"untouched")]:
        put(db, write_options, key, len(key), value, len(value), ctypes.byref(error))
        assert not error.value
    bind("close", None, ptr)(db)
    bind("writeoptions_destroy", None, ptr)(write_options)
    bind("options_destroy", None, ptr)(opts)
    return tmp_path / "db"


def command(*args):
    return subprocess.run([sys.executable, str(TOOL), *map(str, args)],
                          capture_output=True, text=True, timeout=10)


def test_real_store_dump_and_offline_watermark_advance_preserve_rows(database):
    initial = command("snapshot", database)
    assert initial.returncode == 0, initial.stderr
    before = json.loads(initial.stdout)
    assert before["counts"] == {"j:": 1, "h:": 1, "c:": 1}
    assert before["max_id"] == 3 and before["counter"] == 4
    assert command("advance", database, 8).returncode == 0
    after = json.loads(command("snapshot", database).stdout)
    assert after["counter"] == 8
    assert after["digests"]["j:"] == before["digests"]["j:"]
    assert after["digests"]["h:"] == before["digests"]["h:"]
    assert after["digests"]["c:"] != before["digests"]["c:"]
    assert command("advance", database, 5).returncode != 0
    assert json.loads(command("snapshot", database).stdout) == after


def test_inspection_refuses_missing_db_and_does_not_create_it(tmp_path):
    missing = tmp_path / "missing"
    assert command("snapshot", missing).returncode != 0
    assert not missing.exists()
