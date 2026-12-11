"""The actual capture test and the strict gate must discover the same record contracts."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest
import yaml

from capture_cases import CAPTURE_FILE, CAPTURE_TEST, CaptureCase, capture_cases, validate_records
from gate_evidence import required_cases
import run_preset

INTEGRATION = Path(__file__).resolve().parents[1]


def test_kernel_gate_isolates_capture_quota_per_scheduler():
    catalog = yaml.safe_load((INTEGRATION.parents[1] / "tests/gate/catalog.yaml").read_text())
    rows = {r["id"]: r for r in catalog["checks"] if r["id"].startswith("vm.kernel-attribution")}
    assert set(rows) == {"vm.kernel-attribution-condor", "vm.kernel-attribution-slurm"}
    preset_names = {r["target"] for r in rows.values()}
    assert len(preset_names) == 2, "each slot must start its own VM preset"
    specs = {
        "test_kernel_collection_flow.py::test_production_probe_attributes_io_to_own_job": ("",),
        "test_profile_collectors.py::test_profile_collectors": ("",),
        "test_job_flamegraph_flow.py::test_job_cpu_flamegraphs": ("",),
        "test_profile_collectors.py::test_windowed_profiler_lifecycle_without_stream": ("-spanwall", "-fileio"),
        "test_job_flamegraph_flow.py::test_flamegraph_lifecycle_without_stream": ("-oncpu", "-offcpu"),
    }
    workload_sessions = {"point-getrusage": 1, "span-wall": 3, "file-io": 3, "on-cpu": 3, "off-cpu": 3}
    for scheduler, key in (("condor", "htcondor"), ("slurm", "slurm")):
        row = rows[f"vm.kernel-attribution-{scheduler}"]
        assert row["kind"] == "vm_preset" and row["when"] == ["kernel"]
        path = INTEGRATION / "presets" / f"{row['target']}.yaml"
        assert run_preset.validate_preset(path)
        preset = yaml.safe_load(path.read_text())
        assert {k for k, config in preset["schedulers"].items() if config["enabled"]} == {key}
        expected = {f"test_cases/{node}[{scheduler}{mode}]" for node, modes in specs.items() for mode in modes}
        expected.update(f"{CAPTURE_TEST}[{scheduler}-{name}]" for name in workload_sessions)
        assert set(required_cases(preset, INTEGRATION)) == expected
        cases = capture_cases(preset, INTEGRATION)
        assert sum(workload_sessions[c.preset] for c in cases) < 16, "must not depend on capture expiry"


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_pilot_example_exposes_the_registered_record_shape_to_the_gate(tmp_path, scheduler):
    guide = (INTEGRATION.parents[1] / "doc/point-capture-pilot.md").read_text()
    section = guide.split("## Adding a preset", 1)[1].split("\n## ", 1)[0]
    examples = dict(re.findall(r"^```(yaml|cpp)\n(.*?)^```$", section, re.M | re.S))
    assert {"cpp", "yaml"} <= examples.keys(), "show both the registration and the target Core config"

    # Read the name and ordered {schema, kind} from the C++ declaration.
    registration = re.search(r"\bPresetRegistration\s+\w+\s*\{([^;]+)\};", examples["cpp"])
    assert registration, "example must register its producer"
    name, schema, kind = re.findall(r'"([^"]+)"', registration[1])

    gate = yaml.safe_load((INTEGRATION / f"presets/alm9-kernel-attribution-{scheduler}.yaml").read_text())
    core = tmp_path / gate["joblens"]["core_config"]
    core.parent.mkdir(parents=True)
    core.write_text(examples["yaml"])
    assert capture_cases(gate, tmp_path) == [
        CaptureCase(scheduler, name, schema, kind)
    ]


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_collects_exact_new_preset_without_editing_pytest_or_required_cases(tmp_path, monkeypatch, scheduler):
    integration = tmp_path / "tests/integration"
    integration.mkdir(parents=True)
    shutil.copytree(INTEGRATION / "test_cases", integration / "test_cases", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(INTEGRATION / "presets", integration / "presets")
    name = f"alm9-kernel-attribution-{scheduler}"
    preset = yaml.safe_load((integration / "presets" / (name + ".yaml")).read_text())
    core = integration / preset["joblens"]["core_config"]
    config = yaml.safe_load(core.read_text())
    config["point_capture"]["presets"]["future-event"] = {
        "params": {}, "record": {"schema": "fixture_event/v2", "kind": "event"}}
    config["point_capture"]["presets"]["paused"] = {"enabled": False}
    core.write_text(yaml.safe_dump(config, sort_keys=False))
    runtime = integration / ".runtime"
    runtime.mkdir()
    # The user-visible name is not necessarily the filename the runner selected.
    # Pytest must consume the exact matrix from the runner, not infer a path.
    preset["name"] = "renamed-by-site"
    monkeypatch.setattr(run_preset, "SCRIPT_DIR", integration)
    (runtime / "preset_env.json").write_text(json.dumps(run_preset.extract_preset_env(preset)["preset_env_json"]))
    expected = [n for n in required_cases(preset, integration) if n.startswith(CAPTURE_TEST + "[")]
    assert f"{CAPTURE_TEST}[{scheduler}-future-event]" in expected
    assert not any("paused" in n for n in expected)
    # --collect-only does not set up any guest, job or service fixture.
    env = dict(os.environ, PYTHONPATH=str(INTEGRATION), PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTEST_ADDOPTS="")
    collected = subprocess.run([sys.executable, "-m", "pytest", "--collect-only", "-q", *preset["tests"]["pytest_files"]],
                               cwd=integration, env=env, capture_output=True, text=True, check=True)
    nodes = [n for n in collected.stdout.splitlines() if n.startswith("test_cases/") and "::" in n]
    assert [n for n in nodes if n.startswith(CAPTURE_FILE + "::")] == expected
    assert sorted(nodes) == sorted(required_cases(preset, integration))


PROFILER_TYPES = {"PointCountCollector", "SpanWallCollector", "FileIOSampleCollector",
                  "JobFlamegraphCollector"}


@pytest.mark.parametrize("scheduler", ["condor", "slurm"])
def test_kernel_attribution_presets_wire_the_v1_relay(scheduler):
    """The profiler suites require the relay fixture; the preset must declare it."""
    preset = yaml.safe_load((INTEGRATION / f"presets/alm9-kernel-attribution-{scheduler}.yaml").read_text())
    core = yaml.safe_load((INTEGRATION / preset["joblens"]["core_config"]).read_text())
    streams = [writer for writer in core["writers_config"]["writers"]
               if writer["type"] == "StreamWriter"]
    assert len(streams) == 1, "relay fixture requires exactly one StreamWriter"
    [stream] = streams
    assert stream["config"] in core, f"{stream['config']} must be defined"
    profilers = [collector for collector in core["collectors_config"]["collectors"]
                 if collector["type"] in PROFILER_TYPES]
    assert profilers, "kernel-attribution preset must declare profiler collectors"
    for collector in profilers:
        outputs = core[collector["config"]]["outputs"]
        assert outputs["document"] == [stream["name"]], (
            f"{collector['name']} document channel must route to {stream['name']}")
    trigger = yaml.safe_load((INTEGRATION / preset["joblens"]["trigger_config"]).read_text())
    assert trigger["profile_stream"]["enabled"] is True, "Trigger relay must be enabled"


@pytest.mark.parametrize("damage", [None, "empty", "schema", "kind", "scope", "sequence", "time"])
def test_declared_record_contract_checks_positive_scoped_evidence(damage):
    case = CaptureCase("condor", "future-event", "fixture_event/v2", "event")
    receipt = {"begin_earliest_ns": "100", "stop_bound_ns": "200"}
    record = {"capture_id": "capture", "job_id": "42", "seq": "1", "kind": "event",
              "schema": "fixture_event/v2", "observed_begin_ns": "110", "observed_end_ns": "115"}
    if damage is None:
        validate_records([record], case, "capture", "42", receipt)
    else:
        modifications = {"empty": {}, "schema": {"schema": "job_cpu_flamegraph/v1"}, "kind": {"kind": "sample"},
                         "scope": {"job_id": "43"}, "sequence": {"seq": "2"}, "time": {"observed_end_ns": "201"}}
        rows = [] if damage == "empty" else [dict(record, **modifications[damage])]
        with pytest.raises(AssertionError):
            validate_records(rows, case, "capture", "42", receipt)
