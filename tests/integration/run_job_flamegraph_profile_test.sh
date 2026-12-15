#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
source "$root/tests/integration/gate_core_test.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
"${CXX:-c++}" -std=c++17 -Wall -Wextra -Werror -I"$root/include" -I"$root/include/thirdparty" \
    "$root/tests/integration/job_flamegraph_profile_test.cpp" \
    "$root/src/collector/job_flamegraph_profile.cpp" -o "$work/test"
gate_run_test 15 "$work/test"
