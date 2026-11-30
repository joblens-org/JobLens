#!/usr/bin/env bash
# Run the M4 fixtures inside the disposable GitHub job's native EL9 KVM guest.
set -euo pipefail

root=$(cd "$1" && pwd -P)
output=$2
mkdir -- "$output"
lab=$(mktemp -d "${RUNNER_TEMP:?}/jl-kernel-vm.XXXXXXXX")
export VAGRANT_DEFAULT_PROVIDER=libvirt VAGRANT_DOTFILE_PATH="$lab/state"
export JOBLENS_NODES=worker WORKER_BOX=almalinux/9 WORKER_CPUS=2 WORKER_MEMORY=4096 WORKER_DISK=24
export WORKER_IP=192.168.56.20
cp -- "$root/tests/integration/Vagrantfile.template" "$lab/Vagrantfile"
mkdir -- "$lab/source"
git -C "$root" archive HEAD | tar -xf - -C "$lab/source"
cd "$lab"
exec > "$output/kernel.log" 2>&1

check_domains() {
    local domains
    domains=$(timeout 15s virsh -c qemu:///system list --all --name)
    [[ -z ${domains//[[:space:]]/} ]]
}
test -c /dev/kvm
check_domains
echo 'KERNEL_VM_DOMAINS_BEFORE=0'

cleanup() {
    local status=$? cleanup_status=0
    trap - EXIT
    timeout --kill-after=10s 140s vagrant destroy -f >/dev/null 2>&1 || cleanup_status=1
    check_domains || cleanup_status=1
    if (( cleanup_status == 0 )); then
        echo 'KERNEL_VM_DOMAINS_AFTER=0'
    else
        echo 'KERNEL_VM_CLEANUP_FAILED'
        status=1
    fi
    exit "$status"
}
trap cleanup EXIT
timeout --kill-after=10s 640s vagrant up worker --provider=libvirt --no-provision
domains=$(timeout 15s virsh -c qemu:///system list --name)
[[ -n $domains && $domains != *$'\n'* ]]
xml=$(timeout 15s virsh -c qemu:///system dumpxml "$domains")
[[ $xml == "<domain type='kvm'"* ]]
echo 'KERNEL_ACTIVE_KVM_GUESTS=1'

vagrant ssh worker -c 'bash -s' <<'GUEST'
set -euo pipefail
cd /vagrant/source
sudo -n bash scripts/install-deps.sh
sudo -n dnf install -y strace util-linux
build=$(mktemp -d /var/tmp/jl-kernel-build.XXXXXXXX)
test -r /sys/kernel/btf/vmlinux
sudo -n test -r /sys/kernel/tracing/events/syscalls/sys_enter_getpid/id
unshare --user --map-root-user --net true
uname -rs
printf 'BTF bytes=%s\n' "$(stat -c %s /sys/kernel/btf/vmlinux)"
printf 'KERNEL_NETNS_USER_UID=%s\n' "$(id -u)"
test "$(id -u)" -ne 0
cmake --preset rpm-system-deps -B "$build"
cmake --build "$build" --parallel 2

run() {
    local name=$1 rc=0
    shift
    "$@" || rc=$?
    printf 'KERNEL_%s_EXIT=%s\n' "$name" "$rc"
    (( rc == 0 ))
}

failed=0
run EVENT sudo -n env SKIP_BUILD=1 bash tests/integration/run_event_bpf_test.sh "$build" || failed=1
run BATCH sudo -n bash tests/integration/run_batch_lookup_test.sh || failed=1
run NETNS env SKIP_BUILD=1 JOBLENS_REQUIRE_NETNS=1 JOBLENS_SYSCALL_TRACE=0 \
    bash tests/integration/run_net_usage_test.sh "$build" || failed=1
exit "$failed"
GUEST
grep -Eq '^KERNEL_EVENT_EXIT=[0-9]+$' "$output/kernel.log"
grep -Eq '^KERNEL_BATCH_EXIT=[0-9]+$' "$output/kernel.log"
grep -Eq '^KERNEL_NETNS_EXIT=[0-9]+$' "$output/kernel.log"
