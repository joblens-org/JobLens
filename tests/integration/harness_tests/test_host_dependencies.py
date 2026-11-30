"""Inspect the installer's package selection without running the installer."""

import subprocess
from pathlib import Path


def test_ubuntu_package_selection_uses_installable_x86_provider():
    root = Path(__file__).resolve().parents[3]
    script = (root / "scripts/install-integration-deps.sh").read_text()
    start = script.index('MISSING_PKGS=""')
    end = script.index('\n\nif [ -n "$MISSING_PKGS" ]', start)
    selection = script[start:end]
    result = subprocess.run(
        ["bash", "-c", 'dpkg() { return 1; }\n' + selection + '\nprintf "%s\\n" "$MISSING_PKGS"'],
        capture_output=True, text=True, check=True,
    )
    packages = result.stdout.split()
    assert "qemu-system-x86" in packages
    assert "qemu-kvm" not in packages
