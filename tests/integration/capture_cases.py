"""Discover Agent capture gate cases from the Core configuration deployed by a VM preset."""

import re
from dataclasses import dataclass
from pathlib import Path

import yaml


CAPTURE_FILE = "test_cases/test_agent_profiler_captures.py"
CAPTURE_TEST = CAPTURE_FILE + "::test_agent_profiler_capture"
PRESET_NAME = re.compile(r"[a-z][a-z0-9-]{0,63}")


@dataclass(frozen=True)
class CaptureCase:
    scheduler: str
    preset: str
    schema: str
    kind: str

    @property
    def id(self):
        return f"{self.scheduler}-{self.preset}"


def capture_cases(preset: dict, integration: Path) -> list[CaptureCase]:
    expand = preset.get("tests", {}).get("capture_contracts", False)
    if type(expand) is not bool:
        raise ValueError("tests.capture_contracts must be a boolean")
    if not expand:
        return []
    relative = Path(preset["joblens"]["core_config"])
    path = (integration / relative).resolve()
    if relative.is_absolute() or not path.is_relative_to(integration.resolve()):
        raise ValueError("capture gate core_config must be inside the integration directory")
    config = yaml.safe_load(path.read_text(encoding="utf-8"))
    capture = config.get("point_capture", {})
    if capture.get("enabled") is not True or not isinstance(capture.get("presets"), dict):
        raise ValueError(f"{path}: capture gate requires enabled point_capture and presets")
    records = {}
    for name, entry in capture["presets"].items():
        if not isinstance(name, str) or not PRESET_NAME.fullmatch(name):
            raise ValueError(f"{path}: invalid capture preset name {name!r}")
        if not isinstance(entry, dict) or type(entry.get("enabled", True)) is not bool:
            raise ValueError(f"{path}: invalid configuration for capture preset {name!r}")
        if entry.get("enabled") is False:
            continue
        record = entry.get("record")
        if not isinstance(record, dict) or not all(isinstance(record.get(k), str) and record[k] for k in ("schema", "kind")):
            raise ValueError(f"{path}: capture preset {name!r} requires record.schema and record.kind")
        records[name] = record
    cases = [CaptureCase(scheduler, name, record["schema"], record["kind"])
             for key, scheduler in (("htcondor", "condor"), ("slurm", "slurm"))
             if preset["schedulers"].get(key, {}).get("enabled") is True
             for name, record in records.items()]
    if not cases:
        raise ValueError(f"{path}: capture gate requires an enabled scheduler and capture preset")
    return cases


def validate_records(rows, case, capture_id, job_id, receipt):
    """Validate only what every producer promises. Domain evidence is checked separately."""
    assert rows, f"capture preset {case.preset!r} produced no records (expected {case.schema}/{case.kind})"
    limit = int(receipt.get("stop_bound_ns") or receipt["deadline_ns"])
    for seq, row in enumerate(rows, 1):
        assert (row["capture_id"], row["job_id"], row["seq"]) == (capture_id, job_id, str(seq)), row
        assert (row["schema"], row["kind"]) == (case.schema, case.kind), (case, row)
        assert 0 < int(receipt["begin_earliest_ns"]) <= int(row["observed_begin_ns"]) <= int(row["observed_end_ns"]) <= limit, row
