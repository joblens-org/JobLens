#!/usr/bin/env bash
# Real probe checks. The private mount namespace holds synthetic attribution
# pins; it is not the daemon's bpffs and must never replace its mounted pins.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
source "$root/tests/integration/gate_core_test.sh"
build=$(cd "${1:-$root/build}" && pwd)
if [[ ${SKIP_BUILD:-0} != 1 ]]; then
    cmake --build "$build" -j 2
fi

out=${PROFILE_KERNEL_BUILD_ONLY:-}
if [[ -z "$out" ]]; then
    if [[ $(id -u) -ne 0 ]]; then
        echo 'NOT RUN profile kernel: mount namespace and BPF require root on an isolated test host' >&2
        exit 77
    fi
    out=$(mktemp -d)
    trap 'rm -rf "$out"' EXIT
else
    mkdir -p "$out"
    out=$(cd "$out" && pwd)
fi

link="" defs=""
while IFS= read -r command; do
    if [[ "$command" == *" -o JobLens "* ]]; then link=$command; fi
    if [[ "$command" == *" -c "*"/src/main.cpp"* ]]; then
        defs=$(printf '%s\n' "$command" | tr ' ' '\n' | grep -E '^-D[A-Za-z0-9_]+(=[A-Za-z0-9_.:+-]+)?$' | tr '\n' ' ')
    fi
done < <(ninja -C "$build" -t commands JobLens)
[[ -n "$link" && -n "$defs" ]] || { echo 'Cannot discover production build flags' >&2; exit 1; }
compile_case() {
    local source=$1 name=$2 command
    shift 2
    ${CXX:-c++} -std=c++17 -g -O0 $defs -I"$build/include" -I"$root/include" -I/usr/include/libnl3 "$@" \
        -c "$root/tests/integration/$source.cpp" -o "$out/$name.o"
    command=${link/CMakeFiles\/JobLens.dir\/src\/main.cpp.o/\"$out\/$name.o\"}
    command=${command/ -o JobLens / -o \"$out\/$name\" }
    (cd "$build"; bash -c "$command")
}
compile_case profile_kernel_test profile_kernel_test
compile_case profile_io_test profile_io_kernel_test -DPROFILE_IO_KERNEL_TEST
cat > "$out/profile.yaml" <<'YAML'
writers_config:
  buffer_capacity: 256
  writers: [{name: capture, type: ProfileSink, config: sink_cfg}]
sink_cfg: {}
collectors_config:
  enable_collector_perf: false
profile_test:
  outputs: {document: [capture], text: [capture]}
YAML
[[ -z ${PROFILE_KERNEL_BUILD_ONLY:-} ]] || exit 0
export JOBLENS_BPF_OBJ_DIR="$build/bpf_obj"
# Enter the namespace before recording the test process. Gate mode only
# accepts the real test ELF in the runner's private scope, not `unshare`.
unshare --mount --propagation private bash -euc '
    mount -t bpf bpf /sys/fs/bpf
    mkdir /sys/fs/bpf/joblens
    root=$1
    source "$root/tests/integration/gate_core_test.sh"
    gate_run_test 120 "$2" "$3"
' bash "$root" "$out/profile_kernel_test" "$out/profile.yaml"

gate_run_test 60 "$out/profile_io_kernel_test" --kernel "$build/bpf_obj/profile_file_io.bpf.o"
gate_run_test 60 "$out/profile_io_kernel_test" --kernel "$build/bpf_obj/profile_file_io.bpf.o" --object
gate_run_test 60 "$out/profile_io_kernel_test" --kernel "$build/bpf_obj/profile_file_io.bpf.o" --object --stack
