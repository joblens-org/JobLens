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


@pytest.mark.parametrize("damage", [None, "executable", "non-executable", "bad-version", "fake-elf", "service", "wrong-exec", "duplicate-exec", "spaced-duplicate", "spaced-wrong", "object", "object-elf", "extra-object"])
def test_unpacked_core_package_contents_are_checked(checker, tmp_path, damage):
    exe = tmp_path / "JobLens"
    service = tmp_path / "joblens.service"
    directory = tmp_path / "bpf"
    directory.mkdir()
    src = tmp_path / "test.bpf.c"
    src.write_text("source")
    source = "#include <stdio.h>\n#include <string.h>\nint main(int n,char **v){if(n != 2 || strcmp(v[1],\"--version\")) return 2; puts(\"JobLens 1.0\"); return 0;}\n"
    subprocess.run(["cc", "-x", "c", "-o", str(exe), "-"], input=source, text=True, check=True)
    service.write_text("[Service]\nExecStart=/usr/bin/JobLens\n")
    obj = directory / "test.bpf.o"
    subprocess.run(["cc", "-x", "c", "-c", "-o", str(obj), "-"],
                   input="int fixture_bpf_object;\n", text=True, check=True)
    if damage == "executable":
        exe.write_text("not an ELF")
    elif damage == "non-executable":
        exe.chmod(0o644)
    elif damage == "bad-version":
        subprocess.run(["cc", "-x", "c", "-o", str(exe), "-"],
                       input="int main(void){return 42;}\n", text=True, check=True)
    elif damage == "fake-elf":
        exe.write_bytes(b"\x7fELFreal")
        exe.chmod(0o755)
    elif damage == "service":
        service.unlink()
    elif damage == "wrong-exec":
        service.write_text("[Unit]\nDescription=JobLens\n[Service]\nExecStart=/bin/true\n")
    elif damage == "duplicate-exec":
        service.write_text("[Service]\nExecStart=/usr/bin/JobLens\nExecStart=/bin/true\n")
    elif damage == "spaced-duplicate":
        service.write_text("[Service]\nExecStart=/usr/bin/JobLens\nExecStart = /bin/true\n")
    elif damage == "spaced-wrong":
        service.write_text("[Unit]\nDescription=JobLens\n[Service]\nExecStart = /bin/true\n")
    elif damage == "object":
        obj.unlink()
    elif damage == "object-elf":
        obj.write_text("not an ELF")
    elif damage == "extra-object":
        (directory / "extra.bpf.o").write_bytes(b"\x7fELFobject")
    result = subprocess.run([str(checker), str(exe), str(service), str(directory), str(src)])
    assert (result.returncode == 0) is (damage is None)


def test_default_filewriter_directory_is_packaged():
    """A bare install must ship the default FileWriter parent directory.

    The default config writes /var/log/joblens/output.log; before this, a
    factory install registered no FileWriter because the parent did not exist.
    """
    spec = (ROOT / "scripts/rpm/joblens-unified.spec").read_text()
    assert "install -d -m 750 %{buildroot}/var/log/joblens" in spec
    assert "%dir %attr(0750, root, root) /var/log/joblens" in spec
    packaging = (ROOT / "scripts/cmake/Packaging.cmake").read_text()
    assert "install(DIRECTORY DESTINATION /var/log/joblens" in packaging
