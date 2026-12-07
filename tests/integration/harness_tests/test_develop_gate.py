"""Black-box tests for merge-candidate planning and fail-closed aggregation."""

import hashlib
import json
import os
from pathlib import Path
import subprocess

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[3]
CLI = ROOT / "scripts/ci/develop_gate.py"


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True).strip()


def commit(repo, message):
    git(repo, "add", "-A")
    git(repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
        "commit", "--allow-empty", "-qm", message)
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    git(root, "init", "-q")
    for path in ("trigger/tests", "tests/integration/harness_tests"):
        (root / path).mkdir(parents=True)
    for name in ("run_core_test.sh", "run_kernel_test.sh", "run_cpack_test.sh"):
        (root / "tests/integration" / name).write_text("#!/bin/sh\nexit 0\n")
    for name in ("manual", "auto", "rules", "kernel"):
        path = root / "tests/integration/presets" / f"{name}.yaml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("name: fixture\n")
    checks = [
        {"id": "python.trigger", "kind": "pytest", "layer": ["function"], "target": "trigger/tests", "when": ["always"]},
        {"id": "core.unit", "kind": "core_runner", "layer": ["module"], "target": "tests/integration/run_core_test.sh", "when": ["always"]},
        {"id": "core.cpack", "kind": "core_runner", "layer": ["module"], "target": "tests/integration/run_cpack_test.sh", "when": ["cpack"]},
        {"id": "kernel.event", "kind": "kernel_runner", "layer": ["module"], "target": "tests/integration/run_kernel_test.sh", "capability": "bpf", "when": ["kernel"]},
    ]
    for name, when in (("manual", "always"), ("auto", "always"), ("rules", "rules"),
                       ("kernel", "kernel")):
        checks.append({"id": f"vm.{name}", "kind": "vm_preset", "layer": ["vm"], "target": name, "when": [when]})
    catalog = {"schema_version": 1, "risk_paths": {
        "rules": ["config/**", "src/rule_engine/**"],
        "kernel": ["config/**", "src/ebpf/**", "CMakeLists.txt"],
        "base_checks": ["src/core/job_store.cpp"],
        "cpack": ["CMakeLists.txt"]}, "checks": checks}
    path = root / "tests/gate/catalog.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump(catalog))
    (root / "README.md").write_text("initial\n")
    base = commit(root, "base")
    return root, base


def cli(repo, *args):
    return subprocess.run([os.environ.get("PYTHON", "python3"), str(CLI), *map(str, args)],
                          cwd=repo, capture_output=True, text=True)


def candidate(repo, path=None, *, delete=False):
    root, _ = repo
    if path:
        file = root / path
        if delete:
            file.unlink()
        else:
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text("changed\n")
    return commit(root, "candidate")


def classify(repo, sha):
    root, base = repo
    result = cli(root, "classify", "--base", base, "--candidate", sha)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def ids(plan):
    return {row["id"] for row in plan["required_checks"]}


@pytest.mark.parametrize("path,expected", [
    ("README.md", set()),
    ("doc/configuration.md", set()),
    ("trigger/api/routes.py", {"python.trigger", "core.unit", "rpm.el9", "vm.manual", "vm.auto"}),
    ("src/ebpf/probe.bpf.c", {"python.trigger", "core.unit", "rpm.el9", "vm.manual", "vm.auto", "kernel.event", "vm.kernel"}),
    ("src/core/job_store.cpp", {"python.trigger", "core.unit", "rpm.el9", "vm.manual", "vm.auto"}),
    ("config/config.example.yaml", {"python.trigger", "core.unit", "rpm.el9", "vm.manual", "vm.auto", "vm.rules", "vm.kernel", "kernel.event"}),
    ("CMakeLists.txt", {"python.trigger", "core.unit", "rpm.el9", "vm.manual", "vm.auto", "vm.kernel", "kernel.event", "core.cpack"}),
    ("unrecognized.bin", {"python.trigger", "core.unit", "rpm.el9", "vm.manual", "vm.auto", "vm.rules", "vm.kernel", "kernel.event", "core.cpack"}),
    (".github/workflows/gate.yml", {"python.trigger", "core.unit", "rpm.el9", "vm.manual", "vm.auto", "vm.rules", "vm.kernel", "kernel.event", "core.cpack"}),
])
def test_git_candidate_classification(repo, path, expected):
    sha = candidate(repo, path)
    plan = classify(repo, sha)
    assert plan["candidate_sha"] == sha
    assert plan["docs_only"] is (not expected)
    assert ids(plan) == expected


def test_empty_diff_is_not_docs_only(repo):
    plan = classify(repo, candidate(repo))
    assert not plan["docs_only"]
    assert {"rpm.el9", "vm.manual", "core.unit"} <= ids(plan)


def test_rename_out_of_docs_is_not_docs_only(repo):
    root, _ = repo
    (root / "src").mkdir()
    (root / "README.md").rename(root / "src/moved.txt")
    assert not classify(repo, commit(root, "rename"))["docs_only"]


def test_deleted_docs_remain_docs_only(repo):
    assert classify(repo, candidate(repo, "README.md", delete=True))["docs_only"]


def test_wrong_first_parent_or_invalid_candidate_rejected(repo):
    root, base = repo
    first = candidate(repo, "README.md")
    second = candidate(repo, "README.md")
    assert cli(root, "classify", "--base", base, "--candidate", second).returncode != 0
    assert cli(root, "classify", "--base", base, "--candidate", "0" * 40).returncode != 0
    assert first != second


def test_dirty_candidate_checkout_cannot_be_classified(repo):
    root, base = repo
    sha = candidate(repo, "trigger/api/routes.py")
    (root / "trigger/api/routes.py").write_text("uncommitted source change\n")
    result = cli(root, "classify", "--base", base, "--candidate", sha)
    assert result.returncode != 0
    assert "not clean" in result.stderr


def test_gate_catalog_change_is_unconditionally_full_scope(repo):
    root, _ = repo
    path = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(path.read_text())
    data["risk_paths"]["rules"].append("tests/gate/**")
    path.write_text(yaml.safe_dump(data))
    plan = classify(repo, commit(root, "catalog change"))
    assert {"vm.rules", "vm.kernel", "core.cpack", "kernel.event"} <= ids(plan)


@pytest.mark.parametrize("path", [
    "scripts/install-deps.sh", "scripts/install-integration-deps.sh",
    "tests/integration/Vagrantfile", "tests/integration/Vagrantfile.template",
    "tests/integration/provisioning/slurm/common.sh",
    "tests/integration/provisioning/joblens/deploy.sh",
])
def test_shared_build_vm_and_provisioning_paths_force_all_checks_even_with_risk_match(repo, path):
    root, _ = repo
    catalog = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(catalog.read_text())
    data["risk_paths"]["base_checks"].append(path)
    catalog.write_text(yaml.safe_dump(data))
    base = commit(root, "declare narrow risk")
    sha = candidate((root, base), path)
    selected = ids(classify((root, base), sha))
    assert selected == {row["id"] for row in data["checks"]} | {"rpm.el9"}


def test_actual_repository_risk_paths_cover_cmake_preset_watcher_and_fsmetadata():
    sys_path = str(ROOT / "scripts/ci")
    import sys
    sys.path.insert(0, sys_path)
    try:
        from develop_gate import matches
        data = yaml.safe_load((ROOT / "tests/gate/catalog.yaml").read_text())
        def hits(path):
            return {risk for risk, patterns in data["risk_paths"].items() if any(matches(p, path) for p in patterns)}
        assert "cpack" in hits("CMakePresets.json")
        assert hits("src/core/job_store.cpp") == {"base_checks"}
        assert {"rules", "kernel"} <= hits("src/job_watcher/condor_job_watcher.cpp")
        assert "kernel" in hits("src/collector/fs_metadata_collector.cpp")
    finally:
        sys.path.remove(sys_path)


def test_risk_scoped_catalog_extensions_do_not_require_hardcoded_ids(repo):
    root, base = repo
    catalog_file = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(catalog_file.read_text())
    data["checks"].append({"id": "vm.extra-rule", "kind": "vm_preset", "layer": ["vm"],
                           "target": "rules", "when": ["rules"]})
    data["checks"].append({"id": "kernel.extra", "kind": "kernel_runner", "layer": ["module"],
                           "target": "tests/integration/run_kernel_test.sh", "capability": "user_netns", "when": ["kernel"]})
    catalog_file.write_text(yaml.safe_dump(data))
    new_base = commit(root, "extend catalog")
    sha = candidate((root, new_base), "src/rule_engine/new.cpp")
    selected = ids(classify((root, new_base), sha))
    assert "vm.extra-rule" in selected
    assert "kernel.extra" not in selected
    sha2 = candidate((root, sha), "config/config.example.yaml")
    selected = ids(classify((root, sha), sha2))
    assert {"vm.extra-rule", "kernel.extra"} <= selected


def test_required_kernel_test_mode_is_carried_through_the_plan(repo):
    root, _ = repo
    path = root / "tests/gate/catalog.yaml"
    data = yaml.safe_load(path.read_text())
    for row in data["checks"]:
        if row["id"] == "kernel.event":
            row.update(capability="user_netns", required_test_mode="namespace-race")
    path.write_text(yaml.safe_dump(data))
    base = commit(root, "declare mode")
    sha = candidate((root, base), "src/ebpf/probe.bpf.c")
    plan = classify((root, base), sha)
    row = next(item for item in plan["required_checks"] if item["id"] == "kernel.event")
    assert row["required_test_mode"] == "namespace-race"


def test_docs_only_verify_accepts_no_artifacts_but_rejects_extra_evidence(repo, tmp_path):
    sha = candidate(repo, "README.md")
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(classify(repo, sha)))
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    needs = {"scope": {"result": "success"}}
    needs.update({slot: {"result": "skipped"} for slot in ("python_fast", "core_fast", "rpm_el9", "kernel", "vm")})
    assert verify(repo[0], plan, evidence, needs).returncode == 0
    (evidence / "foreign.json").write_text('{"check_id":"vm.manual"}')
    assert verify(repo[0], plan, evidence, needs).returncode != 0


@pytest.fixture(scope="session")
def rpm_file(tmp_path_factory):
    top = tmp_path_factory.mktemp("rpm-fixture")
    for name in ("BUILD", "BUILDROOT", "RPMS", "SOURCES", "SPECS", "SRPMS"):
        (top / name).mkdir()
    spec = top / "SPECS/fixture.spec"
    spec.write_text("""Name: joblens\nVersion: 1.0\nRelease: 1\nSummary: fixture\nLicense: MIT\nBuildArch: noarch\n%description\nfixture\n%install\nmkdir -p %{buildroot}/usr/share/joblens %{buildroot}/usr/lib/joblens/bpf_obj %{buildroot}/usr/bin\necho fixture > %{buildroot}/usr/share/joblens/test\necho object > %{buildroot}/usr/lib/joblens/bpf_obj/needed.bpf.o\nprintf '#!/bin/sh\\necho build-%%s\\n' '%{build_id}' > %{buildroot}/usr/bin/JobLens\nchmod +x %{buildroot}/usr/bin/JobLens\n%files\n/usr/share/joblens/test\n/usr/lib/joblens/bpf_obj/needed.bpf.o\n/usr/bin/JobLens\n""")
    subprocess.run(["rpmbuild", "--define", f"_topdir {top}", "--define", "build_id fixture", "-bb", str(spec)],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return next((top / "RPMS").rglob("*.rpm"))


def passing_run(repo, tmp_path, rpm_file):
    root, base = repo
    sha = candidate(repo, "trigger/api/routes.py")
    plan = classify(repo, sha)
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(json.dumps(plan, sort_keys=True) + "\n")
    digest = hashlib.sha256(plan_file.read_bytes()).hexdigest()
    rpm_hash = hashlib.sha256(rpm_file.read_bytes()).hexdigest()
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    package = evidence / "candidate"
    package.mkdir()
    import shutil
    shutil.copyfile(rpm_file, package / rpm_file.name)
    nevra = subprocess.check_output(["rpm", "-qp", "--qf", "%{NAME}-%{EPOCHNUM}:%{VERSION}-%{RELEASE}.%{ARCH}", str(rpm_file)], text=True)
    (package / "manifest.json").write_text(json.dumps({"schema_version": 1, "candidate_sha": sha,
        "rpm_sha256": rpm_hash, "rpm_nevra": nevra, "rpm_filename": rpm_file.name,
        "plan_sha256": digest}))
    for row in plan["required_checks"]:
        record = {"schema_version": 1, "check_id": row["id"], "candidate_sha": sha,
                  "plan_sha256": digest, "result": "PASS"}
        if row["slot"] in {"rpm_el9", "vm"}:
            record["rpm_sha256"] = rpm_hash
        (evidence / (row["id"] + ".json")).write_text(json.dumps(record))
    needs = {"scope": {"result": "success"}}
    slots = {row["slot"] for row in plan["required_checks"]}
    for slot in ("python_fast", "core_fast", "rpm_el9", "kernel", "vm"):
        needs[slot] = {"result": "success" if slot in slots else "skipped"}
    return plan_file, evidence, needs


def verify(root, plan, evidence, needs):
    return cli(root, "verify", "--plan", plan, "--evidence-dir", evidence, "--needs", json.dumps(needs))


def test_passing_plan_and_actual_rpm_are_accepted(repo, tmp_path, rpm_file):
    plan, evidence, needs = passing_run(repo, tmp_path, rpm_file)
    result = verify(repo[0], plan, evidence, needs)
    assert result.returncode == 0, result.stderr


def test_artifact_manifest_is_created_only_after_checking_bpf_inventory(repo, tmp_path, rpm_file):
    root, _ = repo
    source = root / "src/ebpf"
    source.mkdir(parents=True)
    (source / "needed.bpf.c").write_text("fixture")
    sha = candidate(repo, "trigger/api/routes.py")
    top = rpm_file.parents[2]
    subprocess.run(["rpmbuild", "--define", f"_topdir {top}", "--define", f"build_id {sha}", "-bb",
                    str(top / "SPECS/fixture.spec")], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(classify(repo, sha)))
    package = tmp_path / "candidate"
    package.mkdir()
    import shutil
    shutil.copyfile(rpm_file, package / rpm_file.name)
    result = cli(root, "artifact", "--plan", plan, "--package-dir", package, "--evidence-dir", tmp_path)
    assert result.returncode == 0, result.stderr
    # The producer uses EL9's Python 3.9: exercise the same artifact command
    # under that interpreter when it is already present locally.
    if Path("/usr/bin/python3.9").exists():
        py39 = subprocess.run(["/usr/bin/python3.9", str(CLI), "artifact", "--plan", str(plan),
                               "--package-dir", str(package), "--evidence-dir", str(tmp_path)], cwd=root,
                              capture_output=True, text=True, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))
        assert py39.returncode == 0, py39.stderr
    assert (package / "manifest.json").is_file()
    assert (tmp_path / "rpm.el9.json").is_file()
    identity_dir = tmp_path / "wrong-identity"
    identity_dir.mkdir()
    subprocess.run(["rpmbuild", "--define", f"_topdir {top}", "--define", f"build_id {'0' * 40}", "-bb",
                    str(top / "SPECS/fixture.spec")], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    shutil.copyfile(rpm_file, identity_dir / rpm_file.name)
    result = cli(root, "artifact", "--plan", plan, "--package-dir", identity_dir, "--evidence-dir", identity_dir)
    assert result.returncode != 0 and "identity" in result.stderr
    other = tmp_path / "missing"
    other.mkdir()
    shutil.copyfile(rpm_file, other / rpm_file.name)
    (source / "missing.bpf.c").write_text("fixture")
    new_sha = commit(root, "additional bpf source")
    plan.write_text(json.dumps(classify((root, sha), new_sha)))
    subprocess.run(["rpmbuild", "--define", f"_topdir {top}", "--define", f"build_id {new_sha}", "-bb",
                    str(top / "SPECS/fixture.spec")], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    shutil.copyfile(rpm_file, other / rpm_file.name)
    result = cli(root, "artifact", "--plan", plan, "--package-dir", other, "--evidence-dir", other)
    assert result.returncode != 0
    assert "inventory" in result.stderr
    assert not (other / "manifest.json").exists()
    assert not (other / "rpm.el9.json").exists()


def test_artifact_supports_el9_bpf_multidot_stems(repo, tmp_path, rpm_file):
    root, _ = repo
    source = root / "src/ebpf"
    source.mkdir(parents=True)
    (source / "needed.debug.bpf.c").write_text("fixture")
    sha = candidate(repo, "trigger/api/routes.py")
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(classify(repo, sha)))
    top = rpm_file.parents[2]
    spec = top / "SPECS/fixture.spec"
    # CMake NAME_WE strips the longest extension, yielding needed.bpf.o.
    subprocess.run(["rpmbuild", "--define", f"_topdir {top}", "--define", f"build_id {sha}", "-bb", str(spec)],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    package = tmp_path / "package"
    package.mkdir()
    import shutil
    shutil.copyfile(rpm_file, package / rpm_file.name)
    result = cli(root, "artifact", "--plan", plan, "--package-dir", package, "--evidence-dir", tmp_path)
    assert result.returncode == 0, result.stderr


def test_artifact_accepts_readonly_checkout_using_external_git_common_dir(repo, tmp_path, rpm_file):
    root, _ = repo
    source = root / "src/ebpf"
    source.mkdir(parents=True)
    (source / "needed.bpf.c").write_text("fixture")
    sha = candidate(repo, "trigger/api/routes.py")
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps(classify(repo, sha)))
    top = rpm_file.parents[2]
    subprocess.run(["rpmbuild", "--define", f"_topdir {top}", "--define", f"build_id {sha}", "-bb",
                    str(top / "SPECS/fixture.spec")], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    # A GitHub checkout uses a .git directory; another checkout may point to
    # external git metadata. Both need that metadata mounted explicitly.
    external = tmp_path / "git-external"
    (root / ".git").rename(external)
    (root / ".git").write_text(f"gitdir: {external}\n")
    package = tmp_path / "package"
    package.mkdir()
    import shutil
    shutil.copyfile(rpm_file, package / rpm_file.name)
    result = cli(root, "artifact", "--plan", plan, "--package-dir", package, "--evidence-dir", tmp_path)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("damage", [None, "missing-case", "missing-capture", "bad-nevra", "cleanup", "skip"])
def test_vm_record_requires_exact_reports_and_matching_installed_package(repo, tmp_path, rpm_file, damage):
    plan, evidence, _ = passing_run(repo, tmp_path, rpm_file)
    data = json.loads(plan.read_text())
    preset = repo[0] / "tests/integration/presets/manual.yaml"
    case = "test_cases/test_example.py::test_works"
    # A new capture can arrive without changing the VM preset. Even a verdict
    # and JUnit that agree with each other must account for that Core config.
    preset.write_text(yaml.safe_dump({"tests": {"required_cases": [case], "capture_contracts": True},
                                      "schedulers": {"htcondor": {"enabled": True}},
                                      "joblens": {"core_config": "presets/core.yaml"}}))
    (preset.parent / "core.yaml").write_text(yaml.safe_dump({"point_capture": {"enabled": True, "presets": {
        "future": {"params": {}, "record": {"schema": "future/v1", "kind": "event"}}}}}))
    capture_case = "test_cases/test_agent_profiler_captures.py::test_agent_profiler_capture[condor-future]"
    # The preset is part of the candidate: record its contents in that
    # fixture candidate, then regenerate the plan and RPM manifest SHA.
    sha = commit(repo[0], "preset")
    # This separate candidate must have the original base as first parent.
    # Rebuild a fresh plan using its actual first parent.
    data = json.loads(cli(repo[0], "classify", "--base", data["candidate_sha"], "--candidate", sha).stdout)
    # Catalog/preset changes conservatively select all checks, including VM.
    plan.write_text(json.dumps(data))
    manifest_path = evidence / "candidate/manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["candidate_sha"] = sha
    manifest["plan_sha256"] = hashlib.sha256(plan.read_bytes()).hexdigest()
    manifest_path.write_text(json.dumps(manifest))
    report = tmp_path / "reports/manual"
    report.mkdir(parents=True)
    verdict = {"preset": "manual", "candidate_sha": sha, "rpm_sha256": manifest["rpm_sha256"],
               "installed_nevra": manifest["rpm_nevra"], "worker_kernel": "5.14.0", "result": "PASS",
               "required_cases": [case, capture_case], "cleanup_failed": False}
    if damage == "missing-case":
        verdict["required_cases"] = []
    elif damage == "missing-capture":
        verdict["required_cases"] = [case]
    elif damage == "bad-nevra":
        verdict["installed_nevra"] = "joblens-0:wrong"
    elif damage == "cleanup":
        verdict["cleanup_failed"] = True
    (report / "verdict.json").write_text(json.dumps(verdict))
    (report / "pytest.log").write_text("one test\n")
    skipped = "<skipped/>" if damage == "skip" else ""
    rows = [f'<testcase classname="test_cases.test_example" name="test_works">{skipped}</testcase>']
    if damage != "missing-capture":
        rows.append('<testcase classname="test_cases.test_agent_profiler_captures" name="test_agent_profiler_capture[condor-future]"/>')
    (report / "junit.xml").write_text(f'<testsuite tests="{len(rows)}">{"".join(rows)}</testsuite>')
    output = tmp_path / "vm-record.json"
    result = cli(repo[0], "vm-record", "--plan", plan, "--package-dir", evidence / "candidate",
                 "--report-dir", report.parent, "--check-id", "vm.manual", "--output", output)
    assert (result.returncode == 0) is (damage is None), result.stderr
    assert output.exists() is (damage is None)


@pytest.mark.parametrize("damage", ["missing", "duplicate", "unexpected", "sha", "plan", "rpm", "manifest", "manifest-plan", "failed", "schema", "cancelled", "skipped", "base"])
def test_incomplete_or_mismatched_evidence_is_never_accepted(repo, tmp_path, rpm_file, damage):
    plan, evidence, needs = passing_run(repo, tmp_path, rpm_file)
    record_file = evidence / "vm.manual.json"
    record = json.loads(record_file.read_text())
    if damage == "missing":
        record_file.unlink()
    elif damage == "duplicate":
        sub = evidence / "duplicate"
        sub.mkdir()
        (sub / record_file.name).write_text(record_file.read_text())
    elif damage == "unexpected":
        (evidence / "extra.json").write_text(json.dumps(dict(record, check_id="vm.unexpected")))
    elif damage in {"sha", "plan", "rpm", "failed", "schema"}:
        field, value = {"sha": ("candidate_sha", "0" * 40), "plan": ("plan_sha256", "0" * 64),
                        "rpm": ("rpm_sha256", "0" * 64), "failed": ("result", "FAIL"),
                        "schema": ("schema_version", True)}[damage]
        record[field] = value
        record_file.write_text(json.dumps(record))
    elif damage == "manifest":
        (evidence / "candidate" / rpm_file.name).write_bytes(b"tampered")
    elif damage == "manifest-plan":
        manifest = evidence / "candidate/manifest.json"
        value = json.loads(manifest.read_text())
        value["plan_sha256"] = "0" * 64
        manifest.write_text(json.dumps(value))
    elif damage in {"cancelled", "skipped"}:
        needs["vm"]["result"] = damage
    elif damage == "base":
        data = json.loads(plan.read_text())
        data["base_sha"] = "0" * 40
        plan.write_text(json.dumps(data))
    assert verify(repo[0], plan, evidence, needs).returncode != 0
