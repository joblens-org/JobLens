#!/usr/bin/env bash
# Execute the fixed M4 kernel probes on the disposable GitHub runner.
set -euo pipefail

root=$(cd "$1" && pwd -P)
output=$2
mkdir -- "$output"
cd "$root"
status=0
docker run --rm -i --privileged -v "$root:/workspace" -w /workspace almalinux:9 bash -s > "$output/kernel.log" 2>&1 <<'CONTAINER' || status=$?
set -euo pipefail
bash scripts/install-deps.sh
dnf install -y strace util-linux shadow-utils
build=$(mktemp -d /var/tmp/jl-kernel-build.XXXXXXXX)
test -r /sys/kernel/btf/vmlinux
uname -rs
printf 'BTF bytes=%s\n' "$(stat -c %s /sys/kernel/btf/vmlinux)"
cmake --preset rpm-system-deps -B "$build"
cmake --build "$build" --parallel 2
event=0
SKIP_BUILD=1 bash tests/integration/run_event_bpf_test.sh "$build" || event=$?
printf 'KERNEL_EVENT_EXIT=%s\n' "$event"
batch=0
bash tests/integration/run_batch_lookup_test.sh || batch=$?
printf 'KERNEL_BATCH_EXIT=%s\n' "$batch"
chmod 0755 "$build"
useradd -m test-netns
net=0
runuser -u test-netns -- env SKIP_BUILD=1 JOBLENS_REQUIRE_NETNS=1 JOBLENS_SYSCALL_TRACE=0 \
    bash tests/integration/run_net_usage_test.sh "$build" || net=$?
printf 'KERNEL_NETNS_EXIT=%s\n' "$net"
(( event == 0 && batch == 0 && net == 0 ))
CONTAINER
tail -n 80 "$output/kernel.log"
grep -Eq '^KERNEL_EVENT_EXIT=[0-9]+$' "$output/kernel.log" || exit 1
grep -Eq '^KERNEL_BATCH_EXIT=[0-9]+$' "$output/kernel.log" || exit 1
grep -Eq '^KERNEL_NETNS_EXIT=[0-9]+$' "$output/kernel.log" || exit 1
exit "$status"
