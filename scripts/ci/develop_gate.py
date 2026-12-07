#!/usr/bin/env python3
"""Plan the develop gate from the merge commit and verify its evidence."""

import argparse
import fnmatch
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

from gate_catalog import ID, SLOTS, load_catalog, select_checks


SLOT_NAMES = frozenset(SLOTS.values()) | {"rpm_el9"}
BASE_SLOTS = {"python_fast", "core_fast", "rpm_el9", "vm"}
RPM_ROW = {"id": "rpm.el9", "slot": "rpm_el9", "target": "unified-el9"}
SHA = re.compile(r"[0-9a-f]{40}\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_pairs)


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], stderr=subprocess.PIPE)


def matches(pattern, path):
    """Match path segments; ** matches zero or more complete segments."""
    pieces, names = pattern.split("/"), path.split("/")

    def match(i, j):
        if i == len(pieces):
            return j == len(names)
        if pieces[i] == "**":
            return match(i + 1, j) or (j < len(names) and match(i, j + 1))
        return j < len(names) and fnmatch.fnmatchcase(names[j], pieces[i]) and match(i + 1, j + 1)

    return match(0, 0)


def docs_path(path):
    return path in {"README.md", "CHANGELOG.md", "LICENSE"} or path.startswith(("doc/", "docs/"))


def require_checkout(root, candidate):
    if not isinstance(candidate, str) or not SHA.fullmatch(candidate):
        raise ValueError("invalid candidate SHA")
    if git(root, "rev-parse", "--verify", "HEAD^{commit}").decode().strip() != candidate:
        raise ValueError("candidate does not match checkout")
    if git(root, "status", "--porcelain=v1", "--untracked-files=all"):
        raise ValueError("candidate checkout is not clean")


def classify(root, base, candidate):
    if not isinstance(base, str) or not isinstance(candidate, str) or not SHA.fullmatch(base) or not SHA.fullmatch(candidate):
        raise ValueError("base and candidate must be full lowercase commit SHAs")
    for sha in (base, candidate):
        if git(root, "rev-parse", "--verify", f"{sha}^{{commit}}").decode().strip() != sha:
            raise ValueError("invalid commit")
    parent = git(root, "rev-parse", "--verify", f"{candidate}^1").decode().strip()
    if parent != base:
        raise ValueError("candidate first parent does not match base")
    raw = git(root, "diff", "--no-renames", "--name-only", "-z", base, candidate, "--")
    paths = [part.decode("utf-8", "strict") for part in raw.split(b"\0") if part]
    catalog = load_catalog(root / "tests/gate/catalog.yaml", root)
    docs = bool(paths) and all(docs_path(path) for path in paths)
    if docs:
        selected = []
    else:
        risks = set()
        take_all = not paths
        for path in paths:
            if docs_path(path):
                continue
            hits = {name for name, patterns in catalog["risk_paths"].items()
                    if any(matches(pattern, path) for pattern in patterns)}
            # A single independently reviewed low-risk path; unmatched paths
            # default to all checks, never to the baseline.
            if (path.startswith((".github/", "tests/gate/", "scripts/ci/", "tests/integration/harness_tests/",
                                 "tests/integration/provisioning/"))
                    or path in {"tests/integration/run_preset.py", "tests/integration/gate_evidence.py",
                                "tests/integration/gate_core_test.py", "tests/integration/gate_core_test.sh",
                                "tests/integration/run_gate_core.sh", "tests/integration/Vagrantfile",
                                "tests/integration/Vagrantfile.template", "scripts/install-deps.sh",
                                "scripts/install-integration-deps.sh"}
                    or (not hits and path != "trigger/api/routes.py")):
                take_all = True
            risks.update(hits)
        if take_all:
            risks = set(catalog["risk_paths"])
        checks = select_checks(catalog, risks)
        selected = [{"id": row["id"], "slot": SLOTS[row["kind"]], "target": row["target"],
                     **{key: row[key] for key in ("suite", "capability", "needs_build", "required_test_mode") if key in row}}
                    for row in checks]
        selected.append(dict(RPM_ROW))
    return {"schema_version": 1, "base_sha": base, "candidate_sha": candidate,
            "docs_only": docs, "required_checks": selected}


def rpm_manifest(directory, candidate, plan_sha=None):
    """Validate the manifest against the only ordinary RPM and its real bytes."""
    if not directory.is_dir() or directory.is_symlink():
        raise ValueError("candidate artifact missing")
    manifest = load_json(directory / "manifest.json")
    if (not isinstance(manifest, dict) or set(manifest) !=
            {"schema_version", "candidate_sha", "rpm_sha256", "rpm_nevra", "rpm_filename", "plan_sha256"} or
            type(manifest["schema_version"]) is not int or manifest["schema_version"] != 1 or
            manifest["candidate_sha"] != candidate or not isinstance(manifest["rpm_sha256"], str) or
            not DIGEST.fullmatch(manifest["rpm_sha256"]) or not isinstance(manifest["plan_sha256"], str) or
            not DIGEST.fullmatch(manifest["plan_sha256"]) or
            (plan_sha is not None and manifest["plan_sha256"] != plan_sha)):
        raise ValueError("invalid candidate manifest")
    filename = manifest["rpm_filename"]
    if not isinstance(filename, str) or not re.fullmatch(r"joblens-[0-9][A-Za-z0-9_.+~-]*\.rpm", filename):
        raise ValueError("invalid candidate RPM filename")
    files = list(directory.glob("*.rpm"))
    rpm = directory / filename
    if len(files) != 1 or files[0] != rpm or rpm.is_symlink() or not rpm.is_file():
        raise ValueError("expected one regular candidate RPM")
    digest = hashlib.sha256(rpm.read_bytes()).hexdigest()
    nevra = subprocess.check_output(["rpm", "-qp", "--qf", "%{NAME}-%{EPOCHNUM}:%{VERSION}-%{RELEASE}.%{ARCH}",
                                     str(rpm)], stderr=subprocess.PIPE, text=True).strip()
    if digest != manifest["rpm_sha256"] or nevra != manifest["rpm_nevra"]:
        raise ValueError("RPM digest or NEVRA mismatch")
    return digest


def create_artifact(root, plan_file, directory, evidence_dir):
    raw = plan_file.read_bytes()
    plan = json.loads(raw, object_pairs_hook=unique_pairs)
    if (not isinstance(plan, dict) or type(plan.get("schema_version")) is not int or
            plan["schema_version"] != 1 or type(plan.get("docs_only")) is not bool):
        raise ValueError("invalid plan schema")
    if plan != classify(root, plan.get("base_sha", ""), plan.get("candidate_sha", "")):
        raise ValueError("invalid plan")
    if RPM_ROW not in plan["required_checks"]:
        raise ValueError("RPM not selected")
    require_checkout(root, plan["candidate_sha"])
    candidates = list(directory.glob("*.rpm"))
    if len(candidates) != 1 or candidates[0].is_symlink() or not candidates[0].is_file():
        raise ValueError("expected one candidate RPM")
    rpm = candidates[0]
    sources = sorted((root / "src/ebpf").glob("*.bpf.c"))
    if not sources:
        raise ValueError("no BPF sources")
    files = subprocess.check_output(["rpm", "-qpl", str(rpm)], text=True).splitlines()
    expected = {source.name.split(".", 1)[0] + ".bpf.o" for source in sources}
    if len(expected) != len(sources):
        raise ValueError("BPF sources collide under CMake NAME_WE")
    actual = [Path(name).name for name in files if "/bpf_obj/" in name and name.endswith(".bpf.o")]
    if len(actual) != len(expected) or set(actual) != expected:
        raise ValueError("RPM BPF object inventory differs from sources")
    # The build script records the full merge SHA as JOBLENS_BUILD_ID. Inspect
    # the executable inside the actual RPM rather than trusting a sidecar.
    import tempfile
    with tempfile.TemporaryDirectory(prefix="jlg-rpm-") as temporary:
        with open(Path(temporary) / "payload.cpio", "wb") as out:
            subprocess.run(["rpm2cpio", str(rpm.resolve())], stdout=out, check=True)
        with open(Path(temporary) / "payload.cpio", "rb") as source:
            subprocess.run(["cpio", "-id", "--quiet", "./usr/bin/JobLens"], cwd=temporary,
                           stdin=source, check=True)
        executable = Path(temporary) / "usr/bin/JobLens"
        identity = subprocess.check_output([str(executable), "--version"], stderr=subprocess.STDOUT, text=True,
                                           timeout=15)
        if "build-" + plan["candidate_sha"] not in identity:
            raise ValueError("RPM executable has wrong build identity")
    nevra = subprocess.check_output(["rpm", "-qp", "--qf", "%{NAME}-%{EPOCHNUM}:%{VERSION}-%{RELEASE}.%{ARCH}",
                                     str(rpm)], text=True).strip()
    digest = hashlib.sha256(rpm.read_bytes()).hexdigest()
    manifest = {"schema_version": 1, "candidate_sha": plan["candidate_sha"], "rpm_sha256": digest,
                "plan_sha256": hashlib.sha256(raw).hexdigest(),
                "rpm_nevra": nevra, "rpm_filename": rpm.name}
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    rpm_manifest(directory, plan["candidate_sha"])
    evidence = {"schema_version": 1, "check_id": "rpm.el9", "candidate_sha": plan["candidate_sha"],
                "plan_sha256": hashlib.sha256(raw).hexdigest(), "rpm_sha256": digest, "result": "PASS"}
    (evidence_dir / "rpm.el9.json").write_text(json.dumps(evidence, indent=2) + "\n")


def verify(root, plan_file, needs, evidence_dir):
    raw = plan_file.read_bytes()
    plan = json.loads(raw, object_pairs_hook=unique_pairs)
    if not isinstance(plan, dict) or type(plan.get("schema_version")) is not int or plan["schema_version"] != 1:
        raise ValueError("invalid plan schema")
    require_checkout(root, plan.get("candidate_sha", ""))
    # Recompute the plan, including the merge parent and the selected catalog
    # rows. A well-formed but narrowed or stale plan is not authoritative.
    if plan != classify(root, plan.get("base_sha", ""), plan.get("candidate_sha", "")):
        raise ValueError("plan does not match candidate and catalog")
    rows = plan["required_checks"]
    expected = {row["id"]: row["slot"] for row in rows}
    if len(expected) != len(rows) or not set(expected.values()) <= SLOT_NAMES:
        raise ValueError("duplicate checks or invalid slots")
    if type(plan["docs_only"]) is not bool or plan["docs_only"] != (not expected):
        raise ValueError("contradictory scope")
    required_slots = set(expected.values())
    if expected and (not BASE_SLOTS <= required_slots or expected.get("rpm.el9") != "rpm_el9"):
        raise ValueError("missing baseline checks")
    if not isinstance(needs, dict) or needs.get("scope", {}).get("result") != "success":
        raise ValueError("scope did not pass")
    for slot in SLOT_NAMES:
        expected_result = "success" if slot in required_slots else "skipped"
        actual_result = needs.get(slot, {}).get("result", "missing")
        if actual_result == expected_result:
            continue
        if slot in required_slots:
            raise ValueError(
                f"required slot {slot} did not pass (result: {actual_result})")
        raise ValueError(
            f"not-required slot {slot} did not skip cleanly (result: {actual_result})")
    if not evidence_dir.is_dir() or evidence_dir.is_symlink():
        raise ValueError("evidence directory missing")
    candidate_dir = evidence_dir / "candidate"
    rpm_sha = rpm_manifest(candidate_dir, plan["candidate_sha"], hashlib.sha256(raw).hexdigest()) if expected else None
    if not expected and any(evidence_dir.iterdir()):
        raise ValueError("unexpected evidence in docs-only run")
    # Every JSON outside the candidate is a check record. Reject symlinked
    # files and directories instead of allowing recursive traversal to hide one.
    for child in evidence_dir.rglob("*"):
        if child.is_symlink():
            raise ValueError("symlink in evidence")
    plan_sha = hashlib.sha256(raw).hexdigest()
    seen = set()
    for path in evidence_dir.rglob("*.json"):
        if path.is_relative_to(candidate_dir):
            continue
        if path.is_symlink() or not path.is_file():
            raise ValueError("invalid evidence file")
        record = load_json(path)
        if not isinstance(record, dict):
            raise ValueError("invalid evidence")
        identifier = record.get("check_id")
        if not isinstance(identifier, str) or not ID.fullmatch(identifier) or identifier not in expected or identifier in seen:
            raise ValueError("unexpected or duplicate evidence")
        if (type(record.get("schema_version")) is not int or record["schema_version"] != 1 or
                record.get("result") != "PASS" or record.get("candidate_sha") != plan["candidate_sha"] or
                record.get("plan_sha256") != plan_sha):
            raise ValueError(f"invalid evidence: {identifier}")
        if expected[identifier] in {"rpm_el9", "vm"} and record.get("rpm_sha256") != rpm_sha:
            raise ValueError(f"RPM mismatch: {identifier}")
        seen.add(identifier)
    if seen != set(expected):
        raise ValueError(f"missing evidence: {sorted(set(expected) - seen)}")


def vm_record(root, plan_file, package_dir, report_root, identifier, output):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests/integration"))
    from gate_evidence import require_passing_cases, required_cases

    raw = plan_file.read_bytes()
    plan = json.loads(raw, object_pairs_hook=unique_pairs)
    if plan != classify(root, plan.get("base_sha", ""), plan.get("candidate_sha", "")):
        raise ValueError("invalid plan")
    if git(root, "rev-parse", "--verify", "HEAD^{commit}").decode().strip() != plan["candidate_sha"]:
        raise ValueError("VM checkout does not match candidate")
    rows = [row for row in plan["required_checks"] if row["slot"] == "vm" and row["id"] == identifier]
    if len(rows) != 1:
        raise ValueError("VM check not selected")
    preset = rows[0]["target"]
    digest = rpm_manifest(package_dir, plan["candidate_sha"], hashlib.sha256(raw).hexdigest())
    manifest = load_json(package_dir / "manifest.json")
    report = report_root / preset
    verdict = load_json(report / "verdict.json")
    if (verdict.get("result") != "PASS" or verdict.get("preset") != preset or
            verdict.get("candidate_sha") != plan["candidate_sha"] or verdict.get("rpm_sha256") != digest or
            verdict.get("installed_nevra") != manifest["rpm_nevra"] or
            not isinstance(verdict.get("worker_kernel"), str) or not verdict["worker_kernel"] or
            verdict.get("cleanup_failed") is not False or not (report / "pytest.log").is_file()):
        raise ValueError("VM report provenance or cleanup failed")
    from gate_catalog import UniqueLoader
    import yaml
    data = yaml.load((root / "tests/integration/presets" / (preset + ".yaml")).read_text(), Loader=UniqueLoader)
    required = required_cases(data, root / "tests/integration")
    if verdict.get("required_cases") != required:
        raise ValueError("VM required case list mismatch")
    require_passing_cases(report / "junit.xml", required)
    record = {"schema_version": 1, "check_id": identifier, "candidate_sha": plan["candidate_sha"],
              "plan_sha256": hashlib.sha256(raw).hexdigest(), "rpm_sha256": digest, "result": "PASS"}
    output.write_text(json.dumps(record, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    scope = sub.add_parser("classify")
    scope.add_argument("--base", required=True)
    scope.add_argument("--candidate", required=True)
    check = sub.add_parser("verify")
    check.add_argument("--plan", type=Path, required=True)
    check.add_argument("--needs", required=True)
    check.add_argument("--evidence-dir", type=Path, required=True)
    artifact = sub.add_parser("artifact")
    artifact.add_argument("--plan", type=Path, required=True)
    artifact.add_argument("--package-dir", type=Path, required=True)
    artifact.add_argument("--evidence-dir", type=Path, required=True)
    vm = sub.add_parser("vm-record")
    vm.add_argument("--plan", type=Path, required=True)
    vm.add_argument("--package-dir", type=Path, required=True)
    vm.add_argument("--report-dir", type=Path, required=True)
    vm.add_argument("--check-id", required=True)
    vm.add_argument("--output", type=Path, required=True)
    vm_resolve = sub.add_parser("vm-resolve")
    vm_resolve.add_argument("--plan", type=Path, required=True)
    vm_resolve.add_argument("--check-id", required=True)
    outputs = sub.add_parser("outputs")
    outputs.add_argument("--plan", type=Path, required=True)
    args = parser.parse_args()
    root = Path.cwd()
    if args.command == "classify":
        require_checkout(root, args.candidate)
        print(json.dumps(classify(root, args.base, args.candidate), indent=2))
    elif args.command == "verify":
        verify(root, args.plan, json.loads(args.needs, object_pairs_hook=unique_pairs), args.evidence_dir)
        print("develop gate: PASS")
    elif args.command == "artifact":
        create_artifact(root, args.plan, args.package_dir, args.evidence_dir)
    elif args.command == "vm-record":
        vm_record(root, args.plan, args.package_dir, args.report_dir, args.check_id, args.output)
    elif args.command == "vm-resolve":
        plan = load_json(args.plan)
        if plan != classify(root, plan.get("base_sha", ""), plan.get("candidate_sha", "")):
            raise ValueError("invalid plan")
        rows = [row for row in plan["required_checks"] if row["slot"] == "vm" and row["id"] == args.check_id]
        if len(rows) != 1:
            raise ValueError("VM check not selected")
        print(rows[0]["target"])
    else:
        plan = load_json(args.plan)
        if plan != classify(root, plan.get("base_sha", ""), plan.get("candidate_sha", "")):
            raise ValueError("invalid plan")
        for slot in sorted(SLOT_NAMES):
            print(f"{slot}={'true' if any(row['slot'] == slot for row in plan['required_checks']) else 'false'}")
        print("profiles=" + json.dumps([row["id"] for row in plan["required_checks"] if row["slot"] == "vm"], separators=(",", ":")))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, TypeError, OSError, subprocess.SubprocessError) as exc:
        print(f"develop gate: {exc}", file=sys.stderr)
        sys.exit(1)
