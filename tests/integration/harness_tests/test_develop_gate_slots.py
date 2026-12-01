"""Exercise actual pytest dispatch and evidence, including non-passing JUnit."""

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from test_develop_gate import ROOT, candidate, classify, repo


SLOT = ROOT / "scripts/ci/run_gate_slot.py"


@pytest.mark.parametrize("body,passes", [
    ("def test_actual():\n    assert True\n", True),
    ("def test_actual():\n    assert False\n", False),
    ("import pytest\n@pytest.mark.skip(reason='no')\ndef test_actual(): pass\n", False),
    ("import pytest\n@pytest.mark.xfail(reason='no')\ndef test_actual(): assert False\n", False),
    ("import pytest\n@pytest.mark.xfail(reason='no', strict=False)\ndef test_actual(): pass\n", False),
    ("VALUE = 1\n", False),
])
def test_python_slot_requires_real_nonempty_passing_pytest(repo, tmp_path, body, passes):
    root, _ = repo
    (root / "trigger/tests/test_real.py").write_text(body)
    sha = candidate(repo, "trigger/api/routes.py")
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(classify(repo, sha)))
    evidence = tmp_path / "output"
    evidence.mkdir()
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", JOBLENS_TRIGGER_PYTHON=sys.executable,
               PYTHONPATH=str(ROOT / "tests/integration"))
    result = subprocess.run([sys.executable, str(SLOT), "python", "--plan", str(plan),
                             "--evidence-dir", str(evidence)], cwd=root, env=env,
                            capture_output=True, text=True, timeout=90)
    assert (result.returncode == 0) is passes, result.stdout + result.stderr
    if passes:
        assert json.loads((evidence / "python.trigger.json").read_text())["result"] == "PASS"
        assert (evidence / "python.trigger.junit.xml").stat().st_size > 0
    else:
        assert not (evidence / "python.trigger.json").exists()


def test_new_pytest_catalog_row_runs_without_workflow_change(repo, tmp_path):
    import yaml
    root, _ = repo
    target = root / "tests/integration/harness_tests/test_new.py"
    target.write_text("def test_new_case():\n    assert True\n")
    catalog = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(catalog.read_text())
    data["checks"].append({"id": "python.new", "kind": "pytest", "layer": ["function"],
                           "target": "tests/integration/harness_tests/test_new.py", "when": ["always"]})
    catalog.write_text(yaml.safe_dump(data))
    (root / "trigger/tests/test_old.py").write_text("def test_old_case():\n    assert True\n")
    sha = candidate(repo, "trigger/api/routes.py")
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(classify(repo, sha)))
    evidence = tmp_path / "out"
    evidence.mkdir()
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", JOBLENS_TRIGGER_PYTHON=sys.executable,
               PYTHONPATH=str(ROOT / "tests/integration"))
    result = subprocess.run([sys.executable, str(SLOT), "python", "--plan", str(plan),
                             "--evidence-dir", str(evidence)], cwd=root, env=env,
                            capture_output=True, text=True, timeout=90)
    assert result.returncode == 0, result.stdout + result.stderr
    assert (evidence / "python.new.json").exists()
    assert (evidence / "python.trigger.json").exists()
