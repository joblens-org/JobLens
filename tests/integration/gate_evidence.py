"""Strict JUnit evidence and the opt-in pytest gate plugin."""

import re
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest


NODE_ID = re.compile(r"^test_cases/(test_[A-Za-z0-9_]+)\.py::(test_[A-Za-z0-9_]+(?:\[[^\[\]\r\n]+\])?)$")


def validate_required_cases(required: list[str]) -> None:
    """Reject empty, duplicate, non-local or non-function node IDs."""
    if not isinstance(required, list) or not required:
        raise ValueError("required_cases must be a nonempty list")
    if any(not isinstance(node, str) or not NODE_ID.fullmatch(node) for node in required):
        raise ValueError("required_cases must contain explicit test_cases/test_*.py::test_* node IDs")
    if len(set(required)) != len(required):
        raise ValueError("duplicate required case")


def required_cases(preset: dict, integration: Path) -> list[str]:
    """Expand capture cases independently of any pytest report or verdict."""
    from capture_cases import CAPTURE_TEST, capture_cases

    tests = preset.get("tests", {})
    required = tests.get("required_cases", [])
    if isinstance(required, list):
        required = [*required, *(f"{CAPTURE_TEST}[{case.id}]" for case in capture_cases(preset, integration))]
    validate_required_cases(required)
    return required


def _junit_cases(junit_path: Path) -> tuple[ET.Element, list[ET.Element]]:
    """Parse only testcase rows that belong directly to a legitimate suite."""
    try:
        root = ET.parse(junit_path).getroot()
    except (OSError, ET.ParseError) as exc:
        raise ValueError(f"cannot read JUnit: {exc}") from exc
    if root.tag not in {"testsuite", "testsuites"}:
        raise ValueError("invalid JUnit root")
    if root.tag == "testsuites":
        if any(child.tag != "testsuite" for child in root):
            raise ValueError("invalid testsuites structure")
        suites = list(root)
    else:
        suites = [root]
    if not suites:
        raise ValueError("no JUnit suites")
    cases = []
    for suite in suites:
        if any(node.tag in {"testsuite", "testsuites"} for node in suite.iter() if node is not suite):
            raise ValueError("nested suite")
        direct = suite.findall("testcase")
        if any(child.tag not in {"testcase", "properties", "system-out", "system-err"} for child in suite):
            raise ValueError("invalid suite child")
        if len(direct) != len(list(suite.iter("testcase"))):
            raise ValueError("testcase outside suite")
        for case in direct:
            if any(child.tag not in {"properties", "system-out", "system-err", "failure", "error", "skipped"}
                   for child in case):
                raise ValueError("invalid testcase child")
            results = [child.tag for child in case if child.tag in {"failure", "error", "skipped"}]
            if len(results) > 1:
                raise ValueError("inconsistent testcase outcomes")
        cases.extend(direct)
        if "tests" in suite.attrib:
            count = suite.attrib["tests"]
            if not count.isdecimal() or int(count) != len(direct):
                raise ValueError("inconsistent JUnit test count")
    if "tests" in root.attrib and root.tag == "testsuites":
        count = root.attrib["tests"]
        if not count.isdecimal() or int(count) != len(cases):
            raise ValueError("inconsistent total JUnit test count")
    for suite in suites:
        rows = suite.findall("testcase")
        for field, tag in (("failures", "failure"), ("errors", "error"), ("skipped", "skipped")):
            if field in suite.attrib:
                raw = suite.attrib[field]
                count = sum(1 for case in rows if case.find(tag) is not None)
                if not raw.isdecimal() or int(raw) != count:
                    raise ValueError(f"inconsistent JUnit {field} count")
    if root.tag == "testsuites":
        for field, tag in (("failures", "failure"), ("errors", "error"), ("skipped", "skipped")):
            if field in root.attrib:
                raw = root.attrib[field]
                count = sum(1 for case in cases if case.find(tag) is not None)
                if not raw.isdecimal() or int(raw) != count:
                    raise ValueError(f"inconsistent JUnit {field} count")
    return root, cases


def case_outcomes(junit_path: Path, required: list[str]) -> dict[str, str]:
    """Return passing required cases, or reject invalid and incomplete XML."""
    validate_required_cases(required)
    root, cases = _junit_cases(junit_path)
    suites = [root] if root.tag == "testsuite" else [root, *root]
    if any(node.tag in {"failure", "error", "skipped"} for node in root.iter()):
        raise ValueError("JUnit contains a skipped or failing result")
    for suite in suites:
        for field in ("errors", "failures", "skipped"):
            raw = suite.get(field, "0")
            if not raw.isdecimal() or int(raw) != 0:
                raise ValueError(f"JUnit reports {field}={raw}")
    expected = {}
    for node in required:
        match = NODE_ID.fullmatch(node)
        key = (match.group(1), match.group(2))
        if key in expected:
            raise ValueError("ambiguous required case")
        expected[key] = node
    found = {}
    for case in cases:
        classname = case.get("classname", "")
        name = case.get("name", "")
        key = (classname.rsplit(".", 1)[-1], name)
        if key not in expected:
            raise ValueError(f"unexpected JUnit case: {classname}::{name}")
        node = expected[key]
        if node in found:
            raise ValueError(f"duplicate JUnit case: {node}")
        if any(child.tag in {"skipped", "failure", "error"} for child in case):
            raise ValueError(f"non-passing JUnit case: {node}")
        found[node] = "passed"
    missing = set(required) - found.keys()
    if missing:
        raise ValueError(f"missing JUnit cases: {', '.join(sorted(missing))}")
    return found


def observed_case_outcomes(junit_path: Path, required: list[str]) -> dict[str, str]:
    """Best-effort per-case failure diagnostics; never used to decide PASS."""
    outcomes = {node: "not_observed" for node in required}
    try:
        root = ET.parse(junit_path).getroot()
        keys = {(NODE_ID.fullmatch(node).group(1), NODE_ID.fullmatch(node).group(2)): node
                for node in required}
        for case in root.iter("testcase"):
            key = (case.get("classname", "").rsplit(".", 1)[-1], case.get("name", ""))
            if key not in keys:
                continue
            node = keys[key]
            if outcomes[node] != "not_observed":
                outcomes[node] = "duplicate"
            else:
                statuses = [child.tag for child in case if child.tag in {"failure", "error", "skipped"}]
                outcomes[node] = statuses[0] if statuses else "passed"
    except (OSError, ET.ParseError, AttributeError):
        pass
    return outcomes


def require_passing_cases(junit_path: Path, required: list[str]) -> None:
    """Require one passing JUnit testcase for each exact required node ID."""
    case_outcomes(junit_path, required)


def require_executed_case(junit_path: Path) -> None:
    """Ordinary CI needs at least one pass; optional skips are permitted."""
    root, cases = _junit_cases(junit_path)
    for node in root.iter():
        if node.tag in {"failure", "error"}:
            raise ValueError("JUnit contains failure or error")
        if node.tag in {"testsuite", "testsuites"}:
            for field in ("errors", "failures"):
                raw = node.get(field, "0")
                if not raw.isdecimal() or int(raw):
                    raise ValueError(f"JUnit reports {field}={raw}")
    if not any(not any(child.tag == "skipped" for child in case) for case in cases):
        raise ValueError("no passing testcase")


@pytest.hookimpl(hookwrapper=True, tryfirst=True)
def pytest_runtest_makereport(item, call):
    """Fail XPASS even if a per-test marker overrides xfail_strict=true."""
    outcome = yield
    report = outcome.get_result()
    if report.when == "call" and report.passed and hasattr(report, "wasxfail"):
        report.outcome = "failed"
        report.longrepr = f"XPASS forbidden in gate: {report.nodeid}"
        del report.wasxfail
