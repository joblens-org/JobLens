#!/usr/bin/env bash
# Dedicated disposable EL9 KVM guest; no shared host BPF pins are touched.
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd -P)
plan=${1:?plan required}
evidence=${2:?evidence directory required}
packages=${3:?candidate RPM directory required}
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
mkdir "$lab/source"
# The RPM was built against the hosted runner's kernel, not this KVM guest.
# Validate its identity before extracting just the distributed BPF objects.
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=scripts/ci python3 - "$plan" "$packages" "$candidate" <<'PY'
import hashlib, sys
from pathlib import Path
from develop_gate import rpm_manifest
print('KERNEL_RPM_SHA256=' + rpm_manifest(Path(sys.argv[2]), sys.argv[3],
                                         hashlib.sha256(Path(sys.argv[1]).read_bytes()).hexdigest()))
PY
mkdir "$lab/packaged"
cp "$packages/build-kernel" "$packages/build-btf.sha256" "$lab/packaged/"
rpm2cpio "$packages"/*.rpm | (cd "$lab/packaged" && cpio -idm --no-absolute-filenames './usr/lib64/joblens/bpf_obj/*.bpf.o')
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
source "$root/scripts/ci/kernel_vm_session.sh"
kernel_vm_session "$root" "$plan" "$evidence" "$lab"
