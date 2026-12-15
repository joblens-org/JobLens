"""The fixed gate must select every M4 real-environment entry by risk."""

import importlib.util
import fnmatch
import os
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def test_rule_and_kernel_risks_select_distinct_real_environment_checks():
    spec = importlib.util.spec_from_file_location("m4_catalog", ROOT / "scripts/ci/gate_catalog.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    catalog = module.load_catalog(ROOT / "tests/gate/catalog.yaml", ROOT)
    rules = {row["id"]: row for row in module.select_checks(catalog, {"rules"})}
    kernel = {row["id"]: row for row in module.select_checks(catalog, {"kernel"})}
    assert rules["vm.rules"]["target"] == "alm9-rule-engine"
    for scheduler in ("condor", "slurm"):
        assert kernel[f"vm.kernel-attribution-{scheduler}"]["target"] == f"alm9-kernel-attribution-{scheduler}"
    assert kernel["kernel.events"]["capability"] == "bpf"
    assert kernel["kernel.batch-lookup"]["capability"] == "bpf"
    assert kernel["kernel.batch-lookup"]["needs_build"] is False
    assert kernel["kernel.netns"]["capability"] == "user_netns"
    targets = {row["target"] for row in catalog["checks"] if row["kind"] == "pytest"}
    assert "tests/integration/harness_tests" in targets


def test_attribution_source_and_deployment_changes_select_kernel_risk():
    spec = importlib.util.spec_from_file_location("m4_catalog_paths", ROOT / "scripts/ci/gate_catalog.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    catalog = module.load_catalog(ROOT / "tests/gate/catalog.yaml", ROOT)
    paths = ["src/collector/new_capture_example.cpp",
             "tests/integration/presets/alm9-kernel-attribution-condor.yaml",
             "tests/integration/presets/alm9-kernel-attribution-slurm.yaml", "include/collector/capture_preset.hpp",
             "src/core/job_registry.cpp", "src/job_watcher/condor_adapter.cpp",
             "include/job_watcher/slurm_job_watcher.hpp", "src/common/ebpf_common.cpp",
             "include/common/ebpf_common.hpp", "include/core/collector_type.h",
             "scripts/rpm/joblens.spec", "scripts/cmake/Packaging.cmake",
             "scripts/build-unified-rpm.sh", "config/joblens.service"]
    for path in paths:
        risks = {risk for risk, patterns in catalog["risk_paths"].items()
                 if any(fnmatch.fnmatchcase(path, pattern) for pattern in patterns)}
        checks = {row["id"] for row in module.select_checks(catalog, risks)}
        assert {"kernel.events", "kernel.batch-lookup", "kernel.netns",
                "vm.kernel-attribution-condor", "vm.kernel-attribution-slurm"} <= checks, path


def test_writer_hot_path_runs_file_modes_executable(tmp_path):
    """A successful old pair of writer tests must not hide an omitted mode suite."""
    bindir = tmp_path / "bin"
    bindir.mkdir()
    build = tmp_path / "build"
    build.mkdir()
    calls = tmp_path / "calls"
    scripts = {
        "ninja": '#!/bin/bash\nprintf "%s\\n" "c++ -DFIXTURE -o CMakeFiles/JobLens.dir/src/main.cpp.o" '
                 '"fixture-link CMakeFiles/JobLens.dir/src/main.cpp.o -o JobLens -Wl,--as-needed"\n',
        "c++": '#!/bin/bash\nexit 0\n',
        "fixture-link": '#!/bin/bash\nwhile (($#)); do if [[ "$1" == -o ]]; then shift; '
                        'name=$(basename "$1"); printf "#!/bin/bash\\nprintf \'%s\\\\n\' >> \'%s\'\\n" '
                        '"$name" "$CALLS" > "$1"; chmod +x "$1"; exit 0; fi; shift; done\n',
    }
    for name, content in scripts.items():
        path = bindir / name
        path.write_text(content)
        path.chmod(0o755)
    env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}", CXX="c++", SKIP_BUILD="1", CALLS=str(calls))
    result = subprocess.run(["bash", str(ROOT / "tests/integration/run_writer_hot_path_tests.sh"), str(build)],
                            env=env, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stdout + result.stderr
    assert calls.read_text().splitlines() == ["writer_buffer_test", "writer_batch_test", "file_writer_modes_test"]
