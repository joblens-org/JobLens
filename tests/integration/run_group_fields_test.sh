#!/usr/bin/env bash
# group_fields_test：组字段（sub_attr.groups）解析/序列化兼容/视图/探测回归。
# 用法：bash tests/integration/run_group_fields_test.sh [build_dir]
# SKIP_BUILD=1 跳过本 runner 自身的 cmake --build（头文件改动后仍需重建对象）。
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
source "$root/tests/integration/gate_core_test.sh"
build=${1:-"$root/build"}
build=$(cd "$build" && pwd)
joblens_test_defines=$(ninja -C "$build" -t commands JobLens 2>/dev/null \
    | grep 'src/main.cpp.o' | sed -n '1{s/ -o .*//;p;}' \
    | tr ' ' '\n' | grep -E '^-D[A-Za-z0-9_]+(=[A-Za-z0-9_.:+-]+)?$' | tr '\n' ' ')
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if [[ ${SKIP_BUILD:-0} != 1 ]]; then cmake --build "$build" -j 2; fi

link=""
while IFS= read -r command; do
    if [[ "$command" == *" -o JobLens "* ]]; then link=$command; fi
done < <(ninja -C "$build" -t commands JobLens)
if [[ -z "$link" ]]; then
    printf '%s\n' 'Could not find the Ninja JobLens link command' >&2
    exit 1
fi

test=group_fields_test
${CXX:-c++} -std=c++17 -O0 -g $joblens_test_defines \
    -I"$build/include" -I"$root/include" -I/usr/include/libnl3 \
    -c "$root/tests/integration/$test.cpp" -o "$work/$test.o"
command=${link/CMakeFiles\/JobLens.dir\/src\/main.cpp.o/\"$work\/$test.o\"}
command=${command/ -o JobLens / -o \"$work\/$test\" }
(cd "$build"; bash -c "$command")
gate_run_test 60 "$work/$test" "$work"
