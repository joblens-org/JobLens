#!/usr/bin/env bash
# Core-only CPack RPM: build, unpack, then inspect the actual extracted files.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd -P)
source "$root/tests/integration/gate_core_test.sh"
build=${1:?expected prebuilt CMake directory}
work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/joblens-cpack.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
cpack --config "$build/CPackConfig.cmake" -G RPM -B "$work/packages"
mapfile -t packages < <(find "$work/packages" -maxdepth 1 -type f -name '*.rpm')
[[ ${#packages[@]} -eq 1 ]]
mkdir "$work/unpacked"
(
    cd "$work/unpacked"
    rpm2cpio "${packages[0]}" | cpio -idm --quiet
)
mapfile -t services < <(find "$work/unpacked" -type f -name joblens.service)
mapfile -t objects < <(find "$work/unpacked" -type d -path '*/joblens/bpf_obj')
mapfile -t sources < <(find "$root/src/ebpf" -maxdepth 1 -type f -name '*.bpf.c' | sort)
[[ ${#services[@]} -eq 1 && ${#objects[@]} -eq 1 && ${#sources[@]} -gt 0 ]]
cc -std=c99 -Wall -Werror "$root/tests/integration/cpack_gate_check.c" -o "$work/cpack-check"
gate_run_test 60 "$work/cpack-check" "$work/unpacked/usr/bin/JobLens" "${services[0]}" "${objects[0]}" "${sources[@]}"
