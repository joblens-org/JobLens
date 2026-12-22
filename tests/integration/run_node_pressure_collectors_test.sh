#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
source "$root/tests/integration/gate_core_test.sh"
build=${1:-"$root/build"}
build=$(cd "$build" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if [[ ${SKIP_BUILD:-0} != 1 ]]; then
    CMAKE_BUILD_PARALLEL_LEVEL=1 cmake --build "$build"
fi

joblens_test_defines=$(ninja -C "$build" -t commands JobLens 2>/dev/null \
    | grep 'src/main.cpp.o' | sed -n '1{s/ -o .*//;p;}' \
    | tr ' ' '\n' | grep -E '^-D[A-Za-z0-9_]+(=[A-Za-z0-9_.:+-]+)?$' \
    | tr '\n' ' ' || true)

${CXX:-c++} -std=c++17 -O0 -g $joblens_test_defines \
    -I"$build/include" -I"$root/include" -I/usr/include/libnl3 \
    -c "$root/tests/integration/node_pressure_collectors_test.cpp" -o "$work/test.o"

link=$(ninja -C "$build" -t commands JobLens | grep ' -o JobLens ' | head -n1)
[[ -n "$link" ]] || { echo 'Ninja JobLens link command not found' >&2; exit 1; }
command=${link/CMakeFiles\/JobLens.dir\/src\/main.cpp.o/"$work\/test.o"}
command=${command/ -o JobLens / -o "$work\/test" }
(cd "$build"; bash -c "$command")
gate_run_test 30 "$work/test"
