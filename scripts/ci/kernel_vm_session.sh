#!/usr/bin/env bash
# Called only after the outer wrapper checks /dev/kvm; testable with fake VM tools.
kernel_vm_session() {
    local root=$1 plan=$2 evidence=$3 lab=$4 domains xml rc
    domains=$(timeout 15s virsh -c qemu:///system list --all --name)
    [[ -z ${domains//[[:space:]]/} ]]
    cleanup() {
        rc=$?
        trap - EXIT
        timeout --kill-after=10s 140s vagrant destroy -f || rc=1
        domains=$(timeout 15s virsh -c qemu:///system list --all --name) || rc=1
        [[ -z ${domains//[[:space:]]/} ]] || rc=1
        exit "$rc"
    }
    trap cleanup EXIT
    timeout --kill-after=10s 640s vagrant up worker --provider=libvirt --no-provision
    domains=$(timeout 15s virsh -c qemu:///system list --name)
    [[ -n "$domains" && "$domains" != *$'\n'* ]]
    xml=$(timeout 15s virsh -c qemu:///system dumpxml "$domains")
    [[ "$xml" == "<domain type='kvm'"* ]]
    echo 'KERNEL_ACTIVE_KVM_GUESTS=1'
    timeout --kill-after=15s 7200s vagrant ssh worker -c 'bash -s' <<'GUEST'
set -euo pipefail
cd /vagrant/source
sudo -n bash scripts/install-deps.sh
sudo -n bash -c 'source /vagrant/source/tests/integration/provisioning/dnf_retry.sh && dnf_install_retry strace util-linux python3-pyyaml'
test -r /sys/kernel/btf/vmlinux
test "$(id -u)" -ne 0
uname -rs
builder_btf=$(cat /vagrant/packaged/build-btf.sha256)
guest_btf=$(sha256sum /sys/kernel/btf/vmlinux | cut -d ' ' -f1)
echo "KERNEL_CROSS_BUILD=$(cat /vagrant/packaged/build-kernel) BTF=$builder_btf GUEST_BTF=$guest_btf"
[[ $builder_btf =~ ^[0-9a-f]{64}$ && $builder_btf != "$guest_btf" ]] || {
    echo "Expected distinct build and runtime kernel BTF" >&2
    exit 1
}
python3 scripts/ci/kernel_guest.py /vagrant/source /vagrant/selected.json /tmp/joblens-gate-kernel-results.json
GUEST
    # libvirt's default rsync is host-to-guest only: retrieve while VM exists.
    python3 "$root/scripts/ci/kernel_results.py" collect --plan "$plan" --output "$lab/results.json"
    timeout --kill-after=10s 140s vagrant destroy -f
    domains=$(timeout 15s virsh -c qemu:///system list --all --name)
    [[ -z ${domains//[[:space:]]/} ]]
    echo 'KERNEL_VM_DOMAINS_AFTER=0'
    trap - EXIT
    python3 "$root/scripts/ci/kernel_results.py" publish --plan "$plan" --results "$lab/results.json" --evidence-dir "$evidence"
}
