#!/usr/bin/env bash
# Dedicated disposable EL9 KVM guest; no shared host BPF pins are touched.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd -P)
plan=${1:?plan required}
evidence=${2:?evidence directory required}
cd "$root"
PYTHONDONTWRITEBYTECODE=1 python3 "$root/scripts/ci/develop_gate.py" outputs --plan "$plan" >/dev/null
[[ -z $(git -C "$root" status --porcelain=v1 --untracked-files=all) ]]
candidate=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["candidate_sha"])' "$plan")
[[ $(git -C "$root" rev-parse HEAD) == "$candidate" ]]
lab=$(mktemp -d "${RUNNER_TEMP:?}/jlg-kernel.XXXXXXXX")
chmod 755 "$lab"
export VAGRANT_DEFAULT_PROVIDER=libvirt VAGRANT_DOTFILE_PATH="$lab/state"
export JOBLENS_NODES=worker WORKER_BOX=almalinux/9 WORKER_CPUS=2 WORKER_MEMORY=4096 WORKER_DISK=24
export WORKER_IP=192.168.56.20
mkdir "$lab/source" "$lab/output"
chmod 777 "$lab/output"
tar -C "$root" --exclude='./.git' --exclude='./build*' --exclude='./.venv' --exclude='./.cache' -cf - . | tar -xf - -C "$lab/source"
cp "$root/tests/integration/Vagrantfile.template" "$lab/Vagrantfile"
python3 - "$plan" "$lab/selected.json" <<'PY'
import json, sys
plan = json.load(open(sys.argv[1]))
ids = [row['id'] for row in plan['required_checks'] if row['slot'] == 'kernel']
if not ids or len(ids) != len(set(ids)):
    raise SystemExit('empty or duplicate kernel selection')
json.dump(ids, open(sys.argv[2], 'w'))
PY
cd "$lab"
test -c /dev/kvm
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
sudo -n dnf install -y strace util-linux python3-pyyaml
test -r /sys/kernel/btf/vmlinux
test "$(id -u)" -ne 0
uname -rs
python3 scripts/ci/kernel_guest.py /vagrant/source /vagrant/selected.json /vagrant/output/results.json
GUEST
# Cleanup is part of the test and must succeed before a PASS record is written.
timeout --kill-after=10s 140s vagrant destroy -f
domains=$(timeout 15s virsh -c qemu:///system list --all --name)
[[ -z ${domains//[[:space:]]/} ]]
echo 'KERNEL_VM_DOMAINS_AFTER=0'
trap - EXIT
python3 - "$plan" "$lab/output/results.json" "$evidence" <<'PY'
import hashlib, json, pathlib, sys
raw = pathlib.Path(sys.argv[1]).read_bytes()
plan = json.loads(raw)
expected = {row['id'] for row in plan['required_checks'] if row['slot'] == 'kernel'}
results = json.load(open(sys.argv[2]))
if set(results) != expected or any(type(code) is not int or code != 0 for code in results.values()):
    raise SystemExit('kernel results incomplete or failed')
for identifier in expected:
    record = {'schema_version': 1, 'check_id': identifier, 'candidate_sha': plan['candidate_sha'],
              'plan_sha256': hashlib.sha256(raw).hexdigest(), 'result': 'PASS'}
    pathlib.Path(sys.argv[3], identifier + '.json').write_text(json.dumps(record) + '\n')
PY
