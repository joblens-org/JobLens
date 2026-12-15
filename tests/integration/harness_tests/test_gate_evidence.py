"""The gate accepts only complete, unambiguous passing pytest evidence."""

import importlib
import os
import subprocess
import sys

import pytest


CASE = "test_cases/test_sample.py::test_work"


def check(path, required):
    try:
        evidence = importlib.import_module("gate_evidence")
    except ModuleNotFoundError:
        pytest.fail("gate_evidence implementation is missing")
    return evidence.require_passing_cases(path, required)


@pytest.mark.parametrize("body", ["<skipped/>", "<failure/>", "<error/>"])
def test_required_case_must_not_skip_or_fail(tmp_path, body):
    report = tmp_path / "junit.xml"
    report.write_text(f'<testsuite><testcase classname="test_cases.test_sample" name="test_work">{body}</testcase></testsuite>')
    with pytest.raises(ValueError):
        check(report, [CASE])


@pytest.mark.parametrize("xml,required", [
    ("", [CASE]),
    ("<broken", [CASE]),
    ("<testsuite/>", [CASE]),
    ('<testsuite><testcase classname="test_cases.test_sample" name="test_other"/></testsuite>', [CASE]),
    ('<testsuite><testcase classname="test_cases.test_sample" name="test_work"/><testcase classname="test_cases.test_sample" name="test_work"/></testsuite>', [CASE]),
    ('<testsuite><testcase classname="test_cases.test_sample" name="test_work"/></testsuite>', []),
    ('<testsuite><testcase classname="test_cases.test_sample" name="test_work"/></testsuite>', [CASE, CASE]),
    ('<testsuite errors="1"><testcase classname="test_cases.test_sample" name="test_work"/></testsuite>', [CASE]),
    ('<testsuite><testcase classname="test_cases.test_sample" name="test_work"/><testcase classname="test_cases.other" name="collection"><error/></testcase></testsuite>', [CASE]),
    ('<testsuite><testcase name="test_work"/></testsuite>', [CASE]),
    ('<testsuite><error/><testcase classname="test_cases.test_sample" name="test_work"/></testsuite>', [CASE]),
    ('<testsuite tests="0"><testcase classname="test_cases.test_sample" name="test_work"/></testsuite>', [CASE]),
    ('<testsuites><testsuite tests="0"/><testcase classname="test_cases.test_sample" name="test_work"/></testsuites>', [CASE]),
    ('<testsuite><properties><testcase classname="test_cases.test_sample" name="test_work"/></properties></testsuite>', [CASE]),
    ('<testsuites tests="2"><testsuite tests="1"><testcase classname="test_cases.test_sample" name="test_work"/></testsuite></testsuites>', [CASE]),
    ('<testsuites errors="1" tests="1"><testsuite errors="0" tests="1"><testcase classname="test_cases.test_sample" name="test_work"/></testsuite></testsuites>', [CASE]),
    ('<testsuites failures="1" tests="1"><testsuite failures="0" tests="1"><testcase classname="test_cases.test_sample" name="test_work"/></testsuite></testsuites>', [CASE]),
    ('<testsuites skipped="1" tests="1"><testsuite skipped="0" tests="1"><testcase classname="test_cases.test_sample" name="test_work"/></testsuite></testsuites>', [CASE]),
])
def test_invalid_incomplete_or_ambiguous_evidence_is_rejected(tmp_path, xml, required):
    report = tmp_path / "junit.xml"
    report.write_text(xml)
    with pytest.raises(ValueError):
        check(report, required)


def test_missing_report_is_rejected(tmp_path):
    with pytest.raises(ValueError):
        check(tmp_path / "missing.xml", [CASE])


@pytest.mark.parametrize("checker", ["case_outcomes", "require_executed_case"])
def test_unknown_testcase_child_is_not_execution_evidence(tmp_path, checker):
    import gate_evidence
    report = tmp_path / "junit.xml"
    report.write_text('<testsuite tests="1"><testcase classname="test_cases.test_sample" '
                      'name="test_work"><not-run/></testcase></testsuite>')
    with pytest.raises(ValueError):
        if checker == "case_outcomes":
            gate_evidence.case_outcomes(report, [CASE])
        else:
            gate_evidence.require_executed_case(report)


def test_real_pytest_report_matches_explicit_parameter_ids(tmp_path):
    cases = tmp_path / "test_cases"
    cases.mkdir()
    (cases / "test_sample.py").write_text(
        'import pytest\n@pytest.mark.parametrize("mode", ["condor", "slurm"])\n'
        'def test_work(mode):\n    assert mode in ("condor", "slurm")\n'
    )
    report = tmp_path / "junit.xml"
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q",
         "test_cases/test_sample.py::test_work[condor]", "test_cases/test_sample.py::test_work[slurm]",
         f"--junitxml={report}"], cwd=tmp_path, capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert check(report, [CASE + "[condor]", CASE + "[slurm]"]) is None


def test_real_non_strict_xpass_is_rejected_by_gate_pytest_hook(tmp_path):
    cases = tmp_path / "test_cases"
    cases.mkdir()
    (cases / "test_sample.py").write_text(
        'import pytest\n@pytest.mark.xfail(strict=False, reason="known")\n'
        'def test_work():\n    assert True\n'
    )
    report = tmp_path / "junit.xml"
    env = dict(os.environ, PYTHONPATH=str(__import__("pathlib").Path(__file__).resolve().parents[1]))
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-p", "gate_evidence", "-q",
         "-o", "xfail_strict=true", "test_cases/test_sample.py::test_work", f"--junitxml={report}"],
        cwd=tmp_path, env=env, capture_output=True, text=True,
    )
    assert result.returncode != 0, result.stdout + result.stderr
    assert report.exists(), result.stdout + result.stderr
    with pytest.raises(ValueError):
        check(report, [CASE])
