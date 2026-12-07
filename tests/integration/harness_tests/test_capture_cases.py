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


def test_pilot_example_exposes_the_registered_record_shape_to_the_gate(tmp_path):
    guide = (INTEGRATION.parents[1] / "doc/point-capture-pilot.md").read_text()
    section = guide.split("## Adding a preset", 1)[1].split("\n## ", 1)[0]
    examples = dict(re.findall(r"^```(yaml|cpp)\n(.*?)^```$", section, re.M | re.S))
    assert {"cpp", "yaml"} <= examples.keys(), "show both the registration and the target Core config"

    # Read the name and ordered {schema, kind} from the C++ declaration.
    registration = re.search(r"\bPresetRegistration\s+\w+\s*\{([^;]+)\};", examples["cpp"])
    assert registration, "example must register its producer"
    name, schema, kind = re.findall(r'"([^"]+)"', registration[1])

    gate = yaml.safe_load((INTEGRATION / "presets/alm9-kernel-attribution.yaml").read_text())
    core = tmp_path / gate["joblens"]["core_config"]
    core.parent.mkdir(parents=True)
    core.write_text(examples["yaml"])
    assert capture_cases(gate, tmp_path) == [
        CaptureCase(scheduler, name, schema, kind) for scheduler in ("condor", "slurm")
    ]


def test_collects_exact_new_preset_without_editing_pytest_or_required_cases(tmp_path, monkeypatch):
    integration = tmp_path / "tests/integration"
    integration.mkdir(parents=True)
    shutil.copytree(INTEGRATION / "test_cases", integration / "test_cases", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(INTEGRATION / "presets", integration / "presets")
    name = "alm9-kernel-attribution"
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
    assert all(f"{CAPTURE_TEST}[{s}-future-event]" in expected for s in ("condor", "slurm"))
    assert not any("paused" in n for n in expected)
    # --collect-only does not set up any guest, job or service fixture.
    env = dict(os.environ, PYTHONPATH=str(INTEGRATION), PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTEST_ADDOPTS="")
    collected = subprocess.run([sys.executable, "-m", "pytest", "--collect-only", "-q", CAPTURE_FILE],
                               cwd=integration, env=env, capture_output=True, text=True, check=True)
    assert [n for n in collected.stdout.splitlines() if n.startswith(CAPTURE_FILE + "::")] == expected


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
