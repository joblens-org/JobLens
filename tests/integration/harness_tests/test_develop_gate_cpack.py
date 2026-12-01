"""Core-only CPack inventory must inspect the unpacked payload, not RPM."""

from pathlib import Path
import subprocess

import pytest

from test_develop_gate import ROOT


@pytest.fixture
def checker(tmp_path):
    binary = tmp_path / "cpack-check"
    result = subprocess.run(["cc", "-std=c99", "-Wall", "-Werror", str(ROOT / "tests/integration/cpack_gate_check.c"),
                             "-o", str(binary)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    return binary


@pytest.mark.parametrize("damage", [None, "executable", "service", "object", "object-elf", "extra-object"])
def test_unpacked_core_package_contents_are_checked(checker, tmp_path, damage):
    exe = tmp_path / "JobLens"
    service = tmp_path / "joblens.service"
    directory = tmp_path / "bpf"
    directory.mkdir()
    src = tmp_path / "test.bpf.c"
    src.write_text("source")
    exe.write_bytes(b"\x7fELFreal")
    service.write_text("[Service]\nExecStart=/usr/bin/JobLens\n")
    obj = directory / "test.bpf.o"
    obj.write_bytes(b"\x7fELFobject")
    if damage == "executable":
        exe.write_text("not an ELF")
    elif damage == "service":
        service.unlink()
    elif damage == "object":
        obj.unlink()
    elif damage == "object-elf":
        obj.write_text("not an ELF")
    elif damage == "extra-object":
        (directory / "extra.bpf.o").write_bytes(b"\x7fELFobject")
    result = subprocess.run([str(checker), str(exe), str(service), str(directory), str(src)])
    assert (result.returncode == 0) is (damage is None)
