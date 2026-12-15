"""Catalog data is validated before it can be selected for a fixed slot."""

import importlib.util
from pathlib import Path

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[3]


def catalog_module():
    path = ROOT / "scripts/ci/gate_catalog.py"
    if not path.exists():
        pytest.fail("gate catalog implementation is missing")
    spec = importlib.util.spec_from_file_location("gate_catalog", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def valid_catalog():
    return {
        "schema_version": 1,
        "risk_paths": {"rules": ["src/rule_engine/**"], "kernel": ["src/ebpf/**"]},
        "checks": [{"id": "python.trigger", "kind": "pytest", "layer": ["function", "module"],
                    "target": "trigger/tests", "when": ["always"]}],
    }


def load(tmp_path, data):
    path = tmp_path / "catalog.yaml"
    path.write_text(yaml.safe_dump(data))
    return catalog_module().load_catalog(path, ROOT)


def test_new_existing_check_is_selected_from_catalog_data(tmp_path, valid_catalog):
    valid_catalog["checks"].append({"id": "core.new-check", "kind": "core_runner", "layer": ["module"],
                                    "target": "tests/integration/run_registry_tests.sh", "suite": "store",
                                    "when": ["rules"]})
    module = catalog_module()
    path = tmp_path / "catalog.yaml"
    path.write_text(yaml.safe_dump(valid_catalog))
    checks = module.select_checks(module.load_catalog(path, ROOT), {"rules"})
    assert {item["id"] for item in checks} == {"python.trigger", "core.new-check"}


def test_repository_full_gate_selects_only_current_install_vms():
    module = catalog_module()
    catalog = module.load_catalog(ROOT / "tests/gate/catalog.yaml", ROOT)
    selected = module.select_checks(catalog, set(catalog["risk_paths"]))
    assert {row["target"] for row in selected if row["kind"] == "vm_preset"} == {
        "alm9-default", "alm9-manual-trigger", "alm9-rule-engine",
        "alm9-kernel-attribution-condor", "alm9-kernel-attribution-slurm",
    }


@pytest.mark.parametrize("mutation", [
    lambda c: c.update(schema_version=2),
    lambda c: c.update(schema_version=True),
    lambda c: c["checks"].append(dict(c["checks"][0])),
    lambda c: c["checks"][0].update(id="rpm.el9"),
    lambda c: c["checks"][0].update(id="UPPER"),
    lambda c: c["checks"][0].update(kind="shell"),
    lambda c: c["checks"][0].update(when=["unknown"]),
    lambda c: c["checks"][0].update(when=["always", "rules"]),
    lambda c: c["checks"][0].update(layer="module"),
    lambda c: c["checks"][0].update(target="../../etc/passwd"),
    lambda c: c["checks"][0].update(target="trigger/missing"),
    lambda c: c["checks"][0].update(command="touch /tmp/no"),
    lambda c: c["checks"][0].update(needs_build=True),
    lambda c: c["checks"][0].update(kind="vm_preset", target="missing-preset", layer=["vm"]),
    lambda c: c["checks"][0].update(kind="kernel_runner", target="tests/integration/run_event_bpf_test.sh", capability="root"),
    lambda c: c["checks"][0].update(kind="kernel_runner", target="tests/integration/run_event_bpf_test.sh", capability="bpf", needs_build="true"),
    lambda c: c["risk_paths"].update(rules=[1]),
])
def test_bad_catalog_is_rejected(tmp_path, valid_catalog, mutation):
    mutation(valid_catalog)
    with pytest.raises(ValueError):
        load(tmp_path, valid_catalog)


def test_duplicate_yaml_mapping_keys_are_rejected(tmp_path):
    path = tmp_path / "catalog.yaml"
    path.write_text("schema_version: 1\nschema_version: 1\nrisk_paths: {}\nchecks: []\n")
    with pytest.raises(ValueError):
        catalog_module().load_catalog(path, ROOT)


def test_symlink_escape_is_rejected(tmp_path, valid_catalog):
    root = tmp_path / "repo"
    (root / "trigger").mkdir(parents=True)
    (root / "trigger/tests").symlink_to(tmp_path, target_is_directory=True)
    path = tmp_path / "catalog.yaml"
    path.write_text(yaml.safe_dump(valid_catalog))
    with pytest.raises(ValueError):
        catalog_module().load_catalog(path, root)


def test_suite_rejected_for_non_core_runner(tmp_path, valid_catalog):
    valid_catalog["checks"][0].update(kind="kernel_runner", target="tests/integration/run_event_bpf_test.sh", capability="bpf", suite="all")
    with pytest.raises(ValueError):
        load(tmp_path, valid_catalog)


def test_new_core_runner_declares_suite_through_catalog_only(tmp_path):
    root = tmp_path / "repo"
    runner = root / "tests/integration/run_brand_new_tests.sh"
    runner.parent.mkdir(parents=True)
    runner.write_text('#!/bin/sh\n[ "$2" = "--suite" ]\n')
    data = {"schema_version": 1, "risk_paths": {"rules": ["src/**"]}, "checks": [
        {"id": "core.new", "kind": "core_runner", "layer": ["module"],
         "target": "tests/integration/run_brand_new_tests.sh", "suite": "all", "when": ["rules"]}]}
    path = tmp_path / "catalog.yaml"
    path.write_text(yaml.safe_dump(data))
    module = catalog_module()
    selected = module.select_checks(module.load_catalog(path, root), {"rules"})
    assert [item["id"] for item in selected] == ["core.new"]


def test_existing_supported_suite_and_default_kernel_build_are_accepted(tmp_path, valid_catalog):
    valid_catalog["checks"].extend([
        {"id": "core.registry", "kind": "core_runner", "layer": ["module"],
         "target": "tests/integration/run_registry_tests.sh", "suite": "store", "when": ["always"]},
        {"id": "kernel.events", "kind": "kernel_runner", "layer": ["module"],
         "target": "tests/integration/run_event_bpf_test.sh", "capability": "bpf", "when": ["kernel"]},
    ])
    catalog = load(tmp_path, valid_catalog)
    assert {check["id"] for check in catalog_module().select_checks(catalog, {"kernel"})} == {
        "python.trigger", "core.registry", "kernel.events"
    }


@pytest.mark.parametrize("field,value", [("capability", []), ("layer", ["vm"]), ("id", "foo..bar"),
                                          ("when", ["always", "always"])])
def test_malformed_types_and_inconsistent_fields_are_value_errors(tmp_path, valid_catalog, field, value):
    valid_catalog["checks"][0][field] = value
    with pytest.raises(ValueError):
        load(tmp_path, valid_catalog)


@pytest.mark.parametrize("mutation", [
    lambda c: c["checks"][0].update(kind="core_runner", target=[], suite="all"),
    lambda c: c["checks"][0].update(kind="kernel_runner", target="tests/integration/run_event_bpf_test.sh", capability=[]),
    lambda c: c["checks"][0].update(layer=[["module"]]),
    lambda c: c["checks"][0].update(target="trigger/tests//"),
])
def test_bad_nested_types_raise_value_error(tmp_path, valid_catalog, mutation):
    mutation(valid_catalog)
    with pytest.raises(ValueError):
        load(tmp_path, valid_catalog)


def test_symlink_to_in_repository_non_test_target_is_rejected(tmp_path, valid_catalog):
    root = tmp_path / "repo"
    (root / "trigger").mkdir(parents=True)
    (root / "scripts").mkdir()
    (root / "trigger/tests").symlink_to(root / "scripts", target_is_directory=True)
    path = tmp_path / "catalog.yaml"
    path.write_text(yaml.safe_dump(valid_catalog))
    with pytest.raises(ValueError):
        catalog_module().load_catalog(path, root)


@pytest.mark.parametrize("mutation", [
    {"kind": "kernel_runner", "target": "tests/integration/run_net_usage_test.sh", "capability": "user_netns", "required_test_mode": "invented"},
    {"kind": "kernel_runner", "target": "tests/integration/run_event_bpf_test.sh", "capability": "bpf", "required_test_mode": "namespace-race"},
    {"required_test_mode": "namespace-race"},
])
def test_required_test_mode_rejects_unknown_mode_or_wrong_kind(tmp_path, valid_catalog, mutation):
    valid_catalog["checks"][0].update(mutation)
    with pytest.raises(ValueError):
        load(tmp_path, valid_catalog)


def test_user_netns_mode_is_optional_but_validated_when_present(tmp_path, valid_catalog):
    valid_catalog["checks"][0].update(kind="kernel_runner", target="tests/integration/run_net_usage_test.sh",
                                      capability="user_netns", required_test_mode="namespace-race")
    assert load(tmp_path, valid_catalog)["checks"][0]["required_test_mode"] == "namespace-race"
