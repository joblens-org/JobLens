#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
source "$root/tests/integration/gate_core_test.sh"
build=${1:-"$root/build"}
build=$(cd "$build" && pwd)
if [[ ${SKIP_BUILD:-0} != 1 ]]; then
    CMAKE_BUILD_PARALLEL_LEVEL=1 cmake --build "$build"
fi
work=$(mktemp -d)
link=$(ninja -C "$build" -t commands JobLens | tail -1)
c++ -std=c++17 -O0 -g -I"$build/include" -I"$root/include" -I/usr/include/libnl3 \
    -c "$root/tests/integration/job_summary_collectors_test.cpp" -o "$work/test.o"
link=${link/CMakeFiles\/JobLens.dir\/src\/main.cpp.o/"$work\/test.o"}
link=${link/ -o JobLens / -o "$work\/test" }
(cd "$build"; bash -c "$link")
gate_run_test 30 "$work/test"
