"""Validate and select declarative gate checks; never execute catalog data."""

import re
from pathlib import Path, PurePosixPath

import yaml


SLOTS = {"pytest": "python_fast", "core_runner": "core_fast",
         "kernel_runner": "kernel", "vm_preset": "vm"}
ID = re.compile(r"^[a-z0-9]+(?:[.-][a-z0-9]+)*$")
RISK = re.compile(r"^[a-z][a-z0-9_-]*$")
PRESET = re.compile(r"^[a-z][a-z0-9_-]*$")


class UniqueLoader(yaml.SafeLoader):
    """YAML SafeLoader that rejects duplicate mapping keys."""


def _mapping(loader, node, deep=False):
    mapping = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if not isinstance(key, str) or key in mapping:
            raise ValueError(f"invalid or duplicate YAML key: {key!r}")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


UniqueLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping)


def _strings(value, field):
    if (not isinstance(value, list) or not value or
            any(not isinstance(item, str) or not item for item in value) or
            len(set(value)) != len(value)):
        raise ValueError(f"{field} must be a nonempty list of unique strings")
    return value


def _target(root, target, kind):
    if not isinstance(target, str) or not target or "\\" in target:
        raise ValueError("invalid target")
    if kind == "vm_preset":
        if not PRESET.fullmatch(target):
            raise ValueError("invalid preset name")
        relative = f"tests/integration/presets/{target}.yaml"
    else:
        relative = target
    path = PurePosixPath(relative)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in relative.split("/")):
        raise ValueError("target must be repository-relative")
    allowed_python = ("trigger/tests", "tests/integration/harness_tests", "tests/integration/test_cases")
    if kind == "pytest" and not any(relative == base or relative.startswith(base + "/") for base in allowed_python):
        raise ValueError("pytest target outside test roots")
    if kind in {"core_runner", "kernel_runner"} and not re.fullmatch(r"tests/integration/run_[a-z0-9_]+\.sh", relative):
        raise ValueError("runner target outside controlled directory")
    resolved = (root / path).resolve()
    if not resolved.is_relative_to(root.resolve()) or not resolved.exists():
        raise ValueError("target missing or escapes repository")
    actual = resolved.relative_to(root.resolve()).as_posix()
    if kind == "pytest" and not any(actual == base or actual.startswith(base + "/") for base in allowed_python):
        raise ValueError("resolved pytest target outside test roots")
    if kind in {"core_runner", "kernel_runner"} and not re.fullmatch(r"tests/integration/run_[a-z0-9_]+\.sh", actual):
        raise ValueError("resolved runner target outside controlled directory")
    if kind == "vm_preset" and not re.fullmatch(r"tests/integration/presets/[a-z][a-z0-9_-]*\.yaml", actual):
        raise ValueError("resolved preset target outside presets")
    if kind == "pytest":
        if not (resolved.is_dir() or (resolved.is_file() and resolved.name.startswith("test_") and resolved.suffix == ".py")):
            raise ValueError("pytest target must be a test directory or test file")
    elif not resolved.is_file():
        raise ValueError("target must be a file")


def load_catalog(path: Path, root: Path) -> dict:
    """Load a schema-v1 catalog after strict validation of every check."""
    try:
        data = yaml.load(path.read_text(encoding="utf-8"), Loader=UniqueLoader)
    except (OSError, yaml.YAMLError) as exc:
        raise ValueError(f"cannot load catalog: {exc}") from exc
    if not isinstance(data, dict) or set(data) != {"schema_version", "risk_paths", "checks"}:
        raise ValueError("invalid catalog fields")
    if type(data["schema_version"]) is not int or data["schema_version"] != 1:
        raise ValueError("unsupported schema_version")
    risks = data["risk_paths"]
    if not isinstance(risks, dict):
        raise ValueError("risk_paths must be a mapping")
    for name, patterns in risks.items():
        if not RISK.fullmatch(name) or name == "always":
            raise ValueError("invalid risk name")
        for pattern in _strings(patterns, f"risk_paths.{name}"):
            if pattern.startswith("/") or "\\" in pattern or any(p in {"", ".", ".."} for p in pattern.split("/")):
                raise ValueError("invalid risk path")
    checks = data["checks"]
    if not isinstance(checks, list) or not checks:
        raise ValueError("checks must be a nonempty list")
    seen = set()
    for check in checks:
        if not isinstance(check, dict):
            raise ValueError("check must be a mapping")
        required = {"id", "kind", "layer", "target", "when"}
        if not required <= check.keys() or check.keys() - required - {"suite", "needs_build", "capability", "required_test_mode"}:
            raise ValueError("invalid check fields")
        identifier, kind = check["id"], check["kind"]
        if not isinstance(identifier, str) or not ID.fullmatch(identifier) or identifier == "rpm.el9" or identifier in seen:
            raise ValueError("invalid or duplicate check id")
        seen.add(identifier)
        if not isinstance(kind, str) or kind not in SLOTS:
            raise ValueError("unknown kind")
        layers = _strings(check["layer"], "layer")
        if (set(layers) - {"function", "module", "vm"} or
                (kind == "vm_preset" and layers != ["vm"]) or
                (kind != "vm_preset" and "vm" in layers)):
            raise ValueError("invalid layer")
        conditions = _strings(check["when"], "when")
        if ("always" in conditions and conditions != ["always"]) or set(conditions) - (set(risks) | {"always"}):
            raise ValueError("invalid risk condition")
        if "suite" in check and (kind != "core_runner" or not isinstance(check["target"], str) or
                                 not isinstance(check["suite"], str) or
                                 not re.fullmatch(r"[a-z][a-z0-9_-]*", check["suite"])):
            raise ValueError("invalid suite")
        if kind == "kernel_runner":
            if check.get("capability") not in ("bpf", "user_netns") or type(check.get("needs_build", True)) is not bool:
                raise ValueError("invalid kernel capability or needs_build")
            if "required_test_mode" in check and (check["required_test_mode"] != "namespace-race" or
                                                   check["capability"] != "user_netns"):
                raise ValueError("invalid required kernel test mode")
        elif "capability" in check or "needs_build" in check or "required_test_mode" in check:
            raise ValueError("kernel-only fields")
        _target(root, check["target"], kind)
    return data


def select_checks(catalog: dict, risks: set[str]) -> list[dict]:
    """Select always checks and checks associated with any given risk."""
    if not risks <= set(catalog["risk_paths"]):
        raise ValueError("unknown risk")
    return [check for check in catalog["checks"] if check["when"] == ["always"] or risks.intersection(check["when"])]
