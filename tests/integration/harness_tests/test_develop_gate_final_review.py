"""Regression checks for the final merge-gate review findings."""

import pytest
import yaml

from test_develop_gate import ROOT, candidate, classify, commit, ids, repo


@pytest.mark.parametrize("path", ["src/main.cpp", "scripts/init/joblens.service.in"])
def test_startup_and_service_changes_select_kernel_checks_in_git_fixture(repo, path):
    root, _ = repo
    catalog = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(catalog.read_text())
    actual = yaml.safe_load((ROOT / "tests/gate/catalog.yaml").read_text())
    data["risk_paths"] = actual["risk_paths"]
    catalog.write_text(yaml.safe_dump(data))
    base = commit(root, "use actual risk paths")
    sha = candidate((root, base), path)
    assert {"kernel.event", "vm.kernel"} <= ids(classify((root, base), sha))


def test_rule_preset_retains_ordinary_health_and_strict_required_cases():
    path = ROOT / "tests/integration/presets/alm9-rule-engine.yaml"
    tests = yaml.safe_load(path.read_text())["tests"]
    assert tests["pytest_files"] == ["test_cases/test_01_health.py", "test_cases/test_08_rule_engine_template.py"]
    assert tests["required_cases"] == [
        "test_cases/test_08_rule_engine_template.py::test_rule_routes_only_selected_workloads[condor]",
        "test_cases/test_08_rule_engine_template.py::test_rule_routes_only_selected_workloads[slurm]",
    ]
